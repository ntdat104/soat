package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const ddlOrders = `
create table if not exists orders (
  id uuid primary key default gen_random_uuid(),
  user_email text not null, sku text not null, qty int not null check (qty > 0),
  amount numeric(14,2) not null, status text not null,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now());
create table if not exists order_history (
  id bigserial primary key, order_id uuid not null references orders(id), status text not null, at timestamptz not null default now());`

const ddlInventory = `
create table if not exists products (
  sku text primary key, name text not null, price numeric(14,2) not null, stock int not null);
create table if not exists reservations (
  order_id uuid primary key, sku text not null, qty int not null, released boolean not null default false);`

const ddlPayments = `
create table if not exists payments (
  id uuid primary key default gen_random_uuid(), order_id uuid not null unique,
  amount numeric(14,2) not null, status text not null, created_at timestamptz not null default now());`

func (a *app) seed(ctx context.Context) error {
	_, err := a.inventory.Exec(ctx, `insert into products values
		('SKU-BOOK','Sách kiểm thử',120000,100000), ('SKU-LAPTOP','Laptop',32000000,100000) on conflict (sku) do nothing`)
	return err
}

func token() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// ---- identity ----

func (a *app) identityAPI() http.Handler {
	m := http.NewServeMux()
	health(m, "identity", func(ctx context.Context) error { return a.cache.Ping(ctx).Err() })
	m.HandleFunc("POST /v1/login", func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Email, Password string }
		if !decode(w, r, &in) {
			return
		}
		if !strings.Contains(in.Email, "@") {
			bad(w, 422, "VALIDATION", "dữ liệu không hợp lệ", map[string]string{"email": "email không hợp lệ"})
			return
		}
		if in.Password != "demo-pass" {
			bad(w, 401, "BAD_CREDENTIALS", "sai email hoặc mật khẩu", nil)
			return
		}
		t := token()
		ttl := 30 * time.Minute
		if a.bug == "no-ttl" {
			ttl = 0
		}
		if err := a.cache.Set(r.Context(), "session:"+t, in.Email, ttl).Err(); err != nil {
			boom(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"token": t, "expires_in": 1800})
	})
	return m
}

func (a *app) user(w http.ResponseWriter, r *http.Request) (string, bool) {
	t, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if ok {
		if e, err := a.cache.Get(r.Context(), "session:"+t).Result(); err == nil {
			return e, true
		}
	}
	bad(w, 401, "UNAUTHENTICATED", "token thiếu hoặc hết hạn", nil)
	return "", false
}

// ---- order ----

type order struct {
	ID        string      `json:"id"`
	Email     string      `json:"user_email"`
	SKU       string      `json:"sku"`
	Qty       int         `json:"qty"`
	Amount    json.Number `json:"amount"`
	Status    string      `json:"status"`
	CreatedAt time.Time   `json:"created_at"`
}

var reKey = regexp.MustCompile(`^[A-Za-z0-9-]{8,64}$`)
var reUUID = regexp.MustCompile(`^[0-9a-f-]{36}$`)

func (a *app) loadOrder(ctx context.Context, id string) (o order, err error) {
	var amt string
	err = a.orders.QueryRow(ctx, `select id::text, user_email, sku, qty, amount::text, status, created_at from orders where id=$1`, id).
		Scan(&o.ID, &o.Email, &o.SKU, &o.Qty, &amt, &o.Status, &o.CreatedAt)
	o.Amount = json.Number(amt)
	return
}

func (a *app) orderAPI() http.Handler {
	m := http.NewServeMux()
	health(m, "order", a.orders.Ping)
	m.HandleFunc("POST /v1/orders", a.createOrder)
	m.HandleFunc("GET /v1/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		email, ok := a.user(w, r)
		if !ok {
			return
		}
		id := r.PathValue("id")
		if !reUUID.MatchString(id) {
			bad(w, 400, "BAD_ID", "id không hợp lệ", nil)
			return
		}
		key := "order:" + id
		if b, err := a.cache.Get(r.Context(), key).Bytes(); err == nil {
			var o order
			if json.Unmarshal(b, &o) == nil && o.Email == email {
				w.Header().Set("X-Cache", "HIT")
				writeJSON(w, 200, o)
				return
			}
		}
		o, err := a.loadOrder(r.Context(), id)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && o.Email != email {
			bad(w, 404, "NOT_FOUND", "không có đơn hàng", nil) // never reveal someone else's order
			return
		}
		if err != nil {
			boom(w, err)
			return
		}
		if o.Status != "PENDING" { // caching a state that is about to change invites stale reads
			b, _ := json.Marshal(o)
			a.cache.Set(r.Context(), key, b, 5*time.Minute)
		}
		w.Header().Set("X-Cache", "MISS")
		writeJSON(w, 200, o)
	})
	return m
}

func (a *app) createOrder(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	email, ok := a.user(w, r)
	if !ok {
		return
	}
	var in struct {
		SKU string `json:"sku"`
		Qty *int   `json:"qty"`
	}
	if !decode(w, r, &in) {
		return
	}
	f := map[string]string{}
	if in.SKU == "" {
		f["sku"] = "bắt buộc"
	}
	switch {
	case in.Qty == nil:
		f["qty"] = "bắt buộc"
	case *in.Qty < 1 || *in.Qty > 100:
		f["qty"] = "phải từ 1 đến 100"
	}
	idem := r.Header.Get("Idempotency-Key")
	if idem != "" && !reKey.MatchString(idem) {
		f["idempotency_key"] = "8 đến 64 ký tự chữ, số, gạch ngang"
	}
	if len(f) > 0 {
		bad(w, 422, "VALIDATION", "dữ liệu không hợp lệ", f)
		return
	}
	idemKey := "idem:" + email + ":" + idem
	if idem != "" {
		won, err := a.cache.SetNX(ctx, idemKey, "pending", time.Minute).Result()
		if err != nil {
			boom(w, err)
			return
		}
		if !won {
			for range 40 { // the first request may still be in flight
				if id, _ := a.cache.Get(ctx, idemKey).Result(); id != "pending" && id != "" {
					o, err := a.loadOrder(ctx, id)
					if err != nil {
						boom(w, err)
						return
					}
					w.Header().Set("Idempotent-Replay", "true")
					writeJSON(w, 200, o)
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
			bad(w, 409, "IN_PROGRESS", "yêu cầu trùng đang xử lý", nil)
			return
		}
	}
	release := func() {
		if idem != "" {
			a.cache.Del(ctx, idemKey)
		}
	}
	var id string
	if err := a.orders.QueryRow(ctx, `select gen_random_uuid()::text`).Scan(&id); err != nil {
		release()
		boom(w, err)
		return
	}
	// Synchronous call to the inventory service.
	body, _ := json.Marshal(map[string]any{"order_id": id, "sku": in.SKU, "qty": *in.Qty})
	req, _ := http.NewRequestWithContext(ctx, "POST", a.inventoryURL+"/v1/reservations", bytes.NewReader(body))
	req.Header.Set("Traceparent", r.Header.Get("Traceparent"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		release()
		bad(w, 503, "INVENTORY_UNAVAILABLE", "kho tạm thời không phản hồi", nil)
		return
	}
	defer resp.Body.Close()
	var res struct {
		Price json.Number `json:"price"`
		Error *apiErr     `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&res)
	if resp.StatusCode != 201 {
		release()
		if res.Error == nil {
			res.Error = &apiErr{Code: "INVENTORY_ERROR", Message: "kho trả lỗi"}
		}
		writeJSON(w, resp.StatusCode, map[string]any{"error": res.Error})
		return
	}
	_, err = a.orders.Exec(ctx, `with o as (insert into orders(id,user_email,sku,qty,amount,status) values($1,$2,$3,$4,$5::numeric*$4::int,'PENDING') returning id)
		insert into order_history(order_id,status) select $1,'PENDING'`, id, email, in.SKU, *in.Qty, res.Price.String())
	if err != nil {
		release()
		boom(w, err)
		return
	}
	o, err := a.loadOrder(ctx, id)
	if err != nil {
		boom(w, err)
		return
	}
	ev := func() error {
		return a.publish(ctx, topicOrders, id, "order.created", map[string]any{"order_id": id, "sku": o.SKU, "qty": o.Qty, "amount": o.Amount})
	}
	if err := ev(); err != nil {
		boom(w, err)
		return
	}
	if a.bug == "duplicate-event" {
		_ = ev()
	}
	if idem != "" {
		a.cache.Set(ctx, idemKey, id, 24*time.Hour)
	}
	w.Header().Set("Location", "/v1/orders/"+id)
	writeJSON(w, 201, o)
}

func (a *app) onPayment(ctx context.Context, v map[string]any) error {
	id := fmt.Sprint(v["order_id"])
	if !reUUID.MatchString(id) {
		return nil
	}
	st := "PAID"
	if v["type"] == "payment.failed" {
		st = "CANCELLED"
	}
	tag, err := a.orders.Exec(ctx, `with u as (update orders set status=$2, updated_at=now() where id=$1 and status='PENDING' returning id)
		insert into order_history(order_id,status) select id,$2 from u`, id, st)
	if err != nil {
		return err
	}
	a.cache.Del(ctx, "order:"+id)
	if tag.RowsAffected() > 0 && st == "CANCELLED" && a.bug != "lost-refund" {
		req, _ := http.NewRequestWithContext(ctx, "DELETE", a.inventoryURL+"/v1/reservations/"+id, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
	}
	return nil
}

// ---- inventory ----

func (a *app) syncStock(ctx context.Context, sku string) {
	var n int
	var price string
	if a.inventory.QueryRow(ctx, `select stock, price::text from products where sku=$1`, sku).Scan(&n, &price) == nil {
		a.stock.HSet(ctx, "stock:{"+sku+"}", "available", n, "price", price)
	}
}

func (a *app) inventoryAPI() http.Handler {
	m := http.NewServeMux()
	health(m, "inventory", a.inventory.Ping)
	m.HandleFunc("PUT /v1/products/{sku}", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Name  string      `json:"name"`
			Price json.Number `json:"price"`
			Stock int         `json:"stock"`
		}
		if !decode(w, r, &in) {
			return
		}
		if p, err := in.Price.Float64(); err != nil || p <= 0 || in.Stock < 0 || in.Name == "" {
			bad(w, 422, "VALIDATION", "dữ liệu không hợp lệ", map[string]string{"product": "tên bắt buộc, giá > 0, tồn >= 0"})
			return
		}
		sku := r.PathValue("sku")
		if _, err := a.inventory.Exec(r.Context(), `insert into products values($1,$2,$3::numeric,$4)
			on conflict (sku) do update set name=$2, price=$3::numeric, stock=$4`, sku, in.Name, in.Price.String(), in.Stock); err != nil {
			boom(w, err)
			return
		}
		a.syncStock(r.Context(), sku)
		writeJSON(w, 200, map[string]any{"sku": sku, "name": in.Name, "price": in.Price, "stock": in.Stock})
	})
	m.HandleFunc("GET /v1/products/{sku}", func(w http.ResponseWriter, r *http.Request) {
		if a.bug == "slow-price" {
			time.Sleep(900 * time.Millisecond)
		}
		sku := r.PathValue("sku")
		h, err := a.stock.HGetAll(r.Context(), "stock:{"+sku+"}").Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			boom(w, err)
			return
		}
		if len(h) == 0 {
			a.syncStock(r.Context(), sku)
			if h, _ = a.stock.HGetAll(r.Context(), "stock:{"+sku+"}").Result(); len(h) == 0 {
				bad(w, 404, "NOT_FOUND", "không có sản phẩm", nil)
				return
			}
		}
		writeJSON(w, 200, map[string]any{"sku": sku, "price": json.Number(h["price"]), "available": json.Number(h["available"])})
	})
	m.HandleFunc("DELETE /v1/products/{sku}", func(w http.ResponseWriter, r *http.Request) {
		sku := r.PathValue("sku")
		_, err := a.inventory.Exec(r.Context(), `delete from products where sku=$1`, sku)
		if err != nil {
			boom(w, err)
			return
		}
		a.stock.Del(r.Context(), "stock:{"+sku+"}")
		w.WriteHeader(204)
	})
	m.HandleFunc("POST /v1/reservations", a.reserve)
	m.HandleFunc("DELETE /v1/reservations/{id}", func(w http.ResponseWriter, r *http.Request) {
		var sku string
		err := a.inventory.QueryRow(r.Context(), `with x as (update reservations set released=true where order_id=$1 and not released returning sku, qty)
			update products p set stock=p.stock+x.qty from x where p.sku=x.sku returning p.sku`, r.PathValue("id")).Scan(&sku)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			boom(w, err)
			return
		}
		a.syncStock(r.Context(), sku)
		w.WriteHeader(204)
	})
	return m
}

func (a *app) reserve(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var in struct {
		OrderID string `json:"order_id"`
		SKU     string `json:"sku"`
		Qty     int    `json:"qty"`
	}
	if !decode(w, r, &in) {
		return
	}
	if !reUUID.MatchString(in.OrderID) || in.Qty < 1 {
		bad(w, 422, "VALIDATION", "dữ liệu không hợp lệ", nil)
		return
	}
	var price string
	var err error
	if a.bug == "oversell" { // read, think, write: the classic race
		var stock int
		err = a.inventory.QueryRow(ctx, `select stock, price::text from products where sku=$1`, in.SKU).Scan(&stock, &price)
		if err == nil && stock < in.Qty {
			err = pgx.ErrNoRows
		}
		if err == nil {
			time.Sleep(30 * time.Millisecond)
			_, err = a.inventory.Exec(ctx, `update products set stock=stock-$2 where sku=$1`, in.SKU, in.Qty)
		}
	} else {
		err = a.inventory.QueryRow(ctx, `update products set stock=stock-$2 where sku=$1 and stock>=$2 returning price::text`, in.SKU, in.Qty).Scan(&price)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		var known bool
		_ = a.inventory.QueryRow(ctx, `select exists(select 1 from products where sku=$1)`, in.SKU).Scan(&known)
		if !known {
			bad(w, 404, "UNKNOWN_SKU", "không có sản phẩm", nil)
			return
		}
		bad(w, 409, "OUT_OF_STOCK", "không đủ hàng", nil)
		return
	}
	if err == nil {
		_, err = a.inventory.Exec(ctx, `insert into reservations(order_id,sku,qty) values($1,$2,$3)`, in.OrderID, in.SKU, in.Qty)
	}
	if err != nil {
		boom(w, err)
		return
	}
	a.syncStock(ctx, in.SKU)
	writeJSON(w, 201, map[string]any{"order_id": in.OrderID, "price": json.Number(price)})
}

// ---- payment ----

func (a *app) paymentAPI() http.Handler {
	m := http.NewServeMux()
	health(m, "payment", a.payments.Ping)
	m.HandleFunc("GET /v1/payments", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("order_id")
		if !reUUID.MatchString(id) {
			bad(w, 400, "BAD_ID", "order_id không hợp lệ", nil)
			return
		}
		var pid, amt, st string
		err := a.payments.QueryRow(r.Context(), `select id::text, amount::text, status from payments where order_id=$1`, id).Scan(&pid, &amt, &st)
		if errors.Is(err, pgx.ErrNoRows) {
			bad(w, 404, "NOT_FOUND", "chưa có thanh toán", nil)
			return
		}
		if err != nil {
			boom(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"id": pid, "order_id": id, "amount": json.Number(amt), "status": st})
	})
	return m
}

func (a *app) onOrder(ctx context.Context, v map[string]any) error {
	id := fmt.Sprint(v["order_id"])
	amt, ok := v["amount"].(float64)
	if v["type"] != "order.created" || !ok || !reUUID.MatchString(id) {
		return nil
	}
	st, typ := "COMPLETED", "payment.completed"
	if amt > declineOver {
		st, typ = "DECLINED", "payment.failed"
	}
	tag, err := a.payments.Exec(ctx, `insert into payments(order_id,amount,status) values($1,$2::numeric,$3) on conflict (order_id) do nothing`,
		id, fmt.Sprintf("%.2f", amt), st)
	if err != nil || tag.RowsAffected() == 0 { // redelivered event: already handled
		return err
	}
	return a.publish(ctx, topicPayments, id, typ, map[string]any{"order_id": id, "amount": amt, "status": st})
}
