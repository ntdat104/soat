package driver

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"soat/internal/config"
	"soat/internal/vars"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Postgres struct {
	pool *pgxpool.Pool
	cfg  config.Postgres
}

func newPostgres(ctx context.Context, p config.Postgres) (*Postgres, error) {
	pc, err := pgxpool.ParseConfig(p.DSN)
	if err != nil {
		return nil, fmt.Errorf("dsn không hợp lệ") // the parse error can echo the password
	}
	pc.MaxConns = 8
	if p.MaxConns > 0 {
		pc.MaxConns = p.MaxConns
	}
	pc.ConnConfig.RuntimeParams["application_name"] = "soat"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, err
	}
	return &Postgres{pool, p}, nil
}

// Query runs in a READ ONLY transaction: the server itself rejects writes.
func (p *Postgres) Query(ctx context.Context, sql string, args []any) (Doc, error) {
	t := time.Now()
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	rows, err := tx.Query(ctx, sql, pgArgs(args)...)
	if err != nil {
		return nil, err
	}
	out, err := scan(rows)
	if err != nil {
		return nil, err
	}
	return Doc{"rows": out, "count": len(out), "duration_ms": ms(time.Since(t))}, nil
}

// Exec runs a write statement; RETURNING rows are available as rows.
func (p *Postgres) Exec(ctx context.Context, sql string, args []any) (Doc, error) {
	if !p.cfg.AllowWrite {
		return nil, fmt.Errorf("kết nối này không bật allow_write")
	}
	t := time.Now()
	rows, err := p.pool.Query(ctx, sql, pgArgs(args)...)
	if err != nil {
		return nil, err
	}
	out, err := scan(rows)
	if err != nil {
		return nil, err
	}
	return Doc{"rows": out, "count": len(out), "affected": rows.CommandTag().RowsAffected(), "duration_ms": ms(time.Since(t))}, nil
}

func scan(rows pgx.Rows) ([]any, error) {
	defer rows.Close()
	out := []any{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		m := Doc{}
		for i, f := range rows.FieldDescriptions() {
			v := vals[i]
			if t, ok := v.(time.Time); ok && f.DataTypeOID == pgtype.DateOID {
				v = t.Format(time.DateOnly)
			}
			if m[f.Name], err = pgValue(v); err != nil {
				return nil, fmt.Errorf("cột %s: %w", f.Name, err)
			}
		}
		if out = append(out, m); len(out) > 10000 {
			return nil, fmt.Errorf("truy vấn trả về hơn 10000 dòng, hãy thêm LIMIT hoặc điều kiện")
		}
	}
	return out, rows.Err()
}

func pgValue(v any) (any, error) {
	switch t := v.(type) {
	case nil, string, bool, int16, int32, int64:
		return v, nil
	case [16]byte:
		return fmt.Sprintf("%x-%x-%x-%x-%x", t[0:4], t[4:6], t[6:8], t[8:10], t[10:]), nil
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano), nil
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			var err error
			if out[i], err = pgValue(e); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return vars.DecodeJSON(b)
}

// pgArgs sends numbers as text so PostgreSQL applies the parameter's own type:
// a captured number works for int, numeric and text columns alike.
func pgArgs(in []any) []any {
	out := make([]any, len(in))
	for i, a := range in {
		switch t := a.(type) {
		case nil, bool, string, map[string]any:
			out[i] = t
		case []any:
			l := make([]string, len(t))
			for j, e := range t {
				l[j] = vars.ToString(e)
			}
			out[i] = l
		default:
			out[i] = vars.ToString(t)
		}
	}
	return out
}

func (p *Postgres) probe(ctx context.Context) ([][2]any, string, error) {
	var ver, db, size string
	var active, maxc int
	err := p.pool.QueryRow(ctx, `select current_setting('server_version'), current_database(),
		pg_size_pretty(pg_database_size(current_database())),
		(select count(*) from pg_stat_activity where datname = current_database()),
		current_setting('max_connections')::int`).Scan(&ver, &db, &size, &active, &maxc)
	if err != nil {
		return nil, "", err
	}
	d := [][2]any{{"Phiên bản", ver}, {"Database", db}, {"Dung lượng", size}, {"Kết nối", fmt.Sprintf("%d/%d", active, maxc)}}
	if active*10 >= maxc*9 {
		return d, "sắp hết kết nối", nil
	}
	return d, "", nil
}
