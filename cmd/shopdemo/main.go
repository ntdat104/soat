// Command shopdemo is the sample system under test: four services, three
// PostgreSQL databases, Redis standalone, Redis Cluster and Kafka.
//
//	identity  :8081  login, sessions in Redis standalone
//	order     :8082  orders DB, idempotency + cache in Redis, publishes shop.orders
//	inventory :8083  inventory DB, stock view in Redis Cluster
//	payment   :8084  payments DB, consumes shop.orders, publishes shop.payments
//
// SHOP_BUG injects a known defect so you can watch the suite catch it:
// oversell, duplicate-event, no-ttl, lost-refund, slow-price.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	topicOrders   = "shop.orders"
	topicPayments = "shop.payments"
	declineOver   = 50_000_000 // payments above this are declined
)

type app struct {
	orders, inventory, payments *pgxpool.Pool
	cache                       *redis.Client
	stock                       *redis.ClusterClient
	kafka                       *kgo.Client
	brokers                     []string
	bug                         string
	inventoryURL                string
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	log.SetFlags(log.Ltime)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal("shopdemo: ", err)
	}
}

func run(ctx context.Context) error {
	a := &app{bug: os.Getenv("SHOP_BUG"), inventoryURL: env("INVENTORY_URL", "http://127.0.0.1:8083")}
	brokers := env("KAFKA_BROKERS", "embedded")
	if brokers == "embedded" {
		// In-memory broker speaking the real Kafka protocol; handy on a laptop.
		c, err := kfake.NewCluster(kfake.Ports(9092), kfake.NumBrokers(1))
		if err != nil {
			return fmt.Errorf("kafka nhúng: %w", err)
		}
		defer c.Close()
		brokers = strings.Join(c.ListenAddrs(), ",")
		log.Print("kafka nhúng tại ", brokers)
	}
	a.brokers = strings.Split(brokers, ",")

	admin := env("PG_ADMIN_DSN", "postgres://soat:soat_local@127.0.0.1:5432/postgres")
	for _, d := range []struct {
		name string
		pool **pgxpool.Pool
		ddl  string
	}{{"orders", &a.orders, ddlOrders}, {"inventory", &a.inventory, ddlInventory}, {"payments", &a.payments, ddlPayments}} {
		p, err := openDB(ctx, admin, "shop_"+d.name, d.ddl)
		if err != nil {
			return fmt.Errorf("postgres %s: %w", d.name, err)
		}
		defer p.Close()
		*d.pool = p
	}
	a.cache = redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "127.0.0.1:6379")})
	a.stock = redis.NewClusterClient(&redis.ClusterOptions{Addrs: strings.Split(env("REDIS_CLUSTER_ADDRS", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"), ",")})
	defer a.cache.Close()
	defer a.stock.Close()
	if err := retry(ctx, "redis", func() error { return a.cache.Ping(ctx).Err() }); err != nil {
		return err
	}
	if err := retry(ctx, "redis cluster", func() error { return a.stock.Set(ctx, "shop:boot", 1, time.Minute).Err() }); err != nil {
		return err
	}
	k, err := kgo.NewClient(kgo.SeedBrokers(a.brokers...))
	if err != nil {
		return err
	}
	defer k.Close()
	a.kafka = k
	adm := kadm.NewClient(k)
	if err := retry(ctx, "kafka", func() error {
		r, err := adm.CreateTopics(ctx, 3, 1, nil, topicOrders, topicPayments)
		if err != nil {
			return err
		}
		for _, t := range r {
			if t.Err != nil && !strings.Contains(t.Err.Error(), "TOPIC_ALREADY_EXISTS") {
				return t.Err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := a.seed(ctx); err != nil {
		return err
	}
	go a.consume(ctx, "payment-service", topicOrders, a.onOrder)
	go a.consume(ctx, "order-service", topicPayments, a.onPayment)

	host := env("BIND", "127.0.0.1")
	errc := make(chan error, 4)
	for port, h := range map[string]http.Handler{"8081": a.identityAPI(), "8082": a.orderAPI(), "8083": a.inventoryAPI(), "8084": a.paymentAPI()} {
		s := &http.Server{Addr: net.JoinHostPort(host, port), Handler: h, ReadHeaderTimeout: 5 * time.Second}
		go func() { errc <- s.ListenAndServe() }()
		defer s.Close()
	}
	log.Printf("shopdemo sẵn sàng (lỗi cài cắm: %q)", a.bug)
	select {
	case <-ctx.Done():
		return nil
	case err := <-errc:
		return err
	}
}

func retry(ctx context.Context, what string, fn func() error) error {
	var err error
	for range 60 {
		if err = fn(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("%s: %w", what, err)
}

func openDB(ctx context.Context, admin, name, ddl string) (*pgxpool.Pool, error) {
	err := retry(ctx, name, func() error {
		c, err := pgx.Connect(ctx, admin)
		if err != nil {
			return err
		}
		defer c.Close(ctx)
		_, err = c.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize())
		if err != nil && !strings.Contains(err.Error(), "42P04") { // already exists
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	pc, err := pgxpool.ParseConfig(admin)
	if err != nil {
		return nil, err
	}
	pc.ConnConfig.Database = name
	pc.MaxConns = 15
	p, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, err
	}
	_, err = p.Exec(ctx, ddl)
	return p, err
}

// ---- helpers shared by the services ----

type apiErr struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Fields  map[string]string `json:"fields,omitempty"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func bad(w http.ResponseWriter, code int, c, msg string, fields map[string]string) {
	writeJSON(w, code, map[string]any{"error": apiErr{c, msg, fields}})
}

func boom(w http.ResponseWriter, err error) {
	log.Print("500: ", err)
	bad(w, 500, "INTERNAL", "lỗi hệ thống", nil)
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		bad(w, 400, "BAD_JSON", err.Error(), nil)
		return false
	}
	return true
}

func health(m *http.ServeMux, name string, check func(context.Context) error) {
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := check(r.Context()); err != nil {
			writeJSON(w, 503, map[string]string{"service": name, "status": "down"})
			return
		}
		writeJSON(w, 200, map[string]string{"service": name, "status": "ok"})
	})
}

func (a *app) publish(ctx context.Context, topic, key, typ string, v map[string]any) error {
	v["type"] = typ
	v["occurred_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return a.kafka.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: b,
		Headers: []kgo.RecordHeader{{Key: "event-type", Value: []byte(typ)}}}).FirstErr()
}

func (a *app) consume(ctx context.Context, group, topic string, fn func(context.Context, map[string]any) error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(a.brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		log.Print(group, ": ", err)
		return
	}
	defer cl.Close()
	for ctx.Err() == nil {
		fs := cl.PollFetches(ctx)
		fs.EachRecord(func(r *kgo.Record) {
			var v map[string]any
			if err := json.Unmarshal(r.Value, &v); err != nil {
				log.Printf("%s: bỏ qua message hỏng ở offset %d", group, r.Offset)
				return
			}
			for try := range 3 {
				if err := fn(ctx, v); err == nil {
					return
				} else if try == 2 {
					log.Printf("%s: %v", group, err)
				}
				time.Sleep(200 * time.Millisecond)
			}
		})
		if err := cl.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Print(group, " commit: ", err)
		}
	}
}
