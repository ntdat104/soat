// Package driver talks to the systems under test. Every driver returns a plain
// JSON-like document, so one assertion language covers HTTP, SQL, Redis and Kafka.
package driver

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"soat/internal/config"
)

// Doc is the result document of a step.
type Doc = map[string]any

// Clients owns every connection for one environment. Connections are opened
// lazily, so a dead dependency only fails the scenarios that need it.
type Clients struct {
	HTTP  map[string]*HTTP
	PG    map[string]*Postgres
	Redis map[string]*Redis
	Kafka map[string]*Kafka
}

func Open(ctx context.Context, cfg *config.Config) (*Clients, error) {
	c := &Clients{HTTP: map[string]*HTTP{}, PG: map[string]*Postgres{}, Redis: map[string]*Redis{}, Kafka: map[string]*Kafka{}}
	var errs []error
	for n, s := range cfg.Services {
		c.HTTP[n] = newHTTP(s)
	}
	for n, p := range cfg.Postgres {
		d, err := newPostgres(ctx, p)
		if err != nil {
			errs = append(errs, fmt.Errorf("postgres.%s: %w", n, err))
			continue
		}
		c.PG[n] = d
	}
	for n, r := range cfg.Redis {
		c.Redis[n] = newRedis(r)
	}
	for n, k := range cfg.Kafka {
		d, err := newKafka(k)
		if err != nil {
			errs = append(errs, fmt.Errorf("kafka.%s: %w", n, err))
			continue
		}
		c.Kafka[n] = d
	}
	if err := errors.Join(errs...); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Clients) Close() {
	for _, p := range c.PG {
		p.pool.Close()
	}
	for _, r := range c.Redis {
		_ = r.c.Close()
	}
	for _, k := range c.Kafka {
		k.cl.Close()
	}
}

// Health is the state of one component at one moment.
type Health struct {
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Name      string    `json:"name"`
	State     string    `json:"state"` // up | degraded | down
	LatencyMS float64   `json:"latency_ms"`
	Detail    [][2]any  `json:"detail"`
	Error     string    `json:"error,omitempty"`
	At        time.Time `json:"at"`
}

type prober interface {
	probe(ctx context.Context) (detail [][2]any, degraded string, err error)
}

// Probe checks every component concurrently.
func (c *Clients) Probe(ctx context.Context) []Health {
	type job struct {
		kind, name string
		p          prober
	}
	var jobs []job
	for n, p := range c.HTTP {
		jobs = append(jobs, job{"service", n, p})
	}
	for n, p := range c.PG {
		jobs = append(jobs, job{"postgres", n, p})
	}
	for n, p := range c.Redis {
		jobs = append(jobs, job{"redis", n, p})
	}
	for n, p := range c.Kafka {
		jobs = append(jobs, job{"kafka", n, p})
	}
	out := make([]Health, len(jobs))
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Go(func() {
			cx, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			t := time.Now()
			d, deg, err := j.p.probe(cx)
			h := Health{ID: j.kind + ":" + j.name, Kind: j.kind, Name: j.name, State: "up", LatencyMS: ms(time.Since(t)), Detail: d, At: time.Now()}
			if deg != "" {
				h.State, h.Error = "degraded", deg
			}
			if err != nil {
				h.State, h.Error = "down", strings.ReplaceAll(err.Error(), "\n", " ")
			}
			out[i] = h
		})
	}
	wg.Wait()
	rank := map[string]int{"service": 0, "postgres": 1, "redis": 2, "kafka": 3}
	sort.Slice(out, func(i, j int) bool {
		if a, b := rank[out[i].Kind], rank[out[j].Kind]; a != b {
			return a < b
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
