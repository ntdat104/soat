package engine_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"soat/internal/config"
	"soat/internal/driver"
	"soat/internal/engine"
	"soat/internal/report"
	"soat/internal/spec"

	"github.com/twmb/franz-go/pkg/kfake"
)

// run executes scenario YAML against a tiny HTTP service and an in-memory
// broker that speaks the Kafka protocol.
func run(t *testing.T, h http.HandlerFunc, yaml ...string) *report.Run {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	k, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "ev"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	d := t.TempDir()
	for i, y := range yaml {
		if err := os.WriteFile(filepath.Join(d, fmt.Sprint(i, ".yaml")), []byte(y), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg := &config.Config{Name: "t", Paths: config.Paths{Scenarios: d, Flows: filepath.Join(d, "x")}, Run: config.Run{Workers: 4, MaxEvidence: 1 << 16},
		Services: map[string]config.Service{"s": {BaseURL: srv.URL}, "chet": {BaseURL: "http://127.0.0.1:1"}},
		Kafka:    map[string]config.Kafka{"k": {Brokers: k.ListenAddrs(), AllowWrite: true}}}
	su, err := spec.Load(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := driver.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	r, exec, err := engine.New(cfg, su, cl, nil).Prepare(engine.Options{})
	if err != nil {
		t.Fatal(err)
	}
	exec(context.Background())
	return r
}

func ok(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"ok":true}`)) }

func want(t *testing.T, s *report.Scenario, status, msg string) {
	t.Helper()
	if s.Status != status || !strings.Contains(s.Message, msg) {
		t.Fatalf("%s: nhận %s %q, cần %s có %q", s.ID, s.Status, s.Message, status, msg)
	}
}

func TestFailureSkipsRestButStillTearsDown(t *testing.T) {
	var cleaned atomic.Int32
	r := run(t, func(w http.ResponseWriter, q *http.Request) {
		if q.Method == "DELETE" {
			cleaned.Add(1)
		}
		ok(w, q)
	}, `
id: a
steps:
  - { http: { service: s, path: / }, expect: { body.ok: false } }
  - { http: { service: s, path: / } }
teardown:
  - { http: { service: s, path: / }, expect: { status: 500 } }
  - { http: { service: s, method: DELETE, path: / } }`)
	s := r.Scenarios[0]
	want(t, s, report.Failed, "body.ok")
	if s.Steps[1].Status != report.Skipped || cleaned.Load() != 1 {
		t.Fatalf("bước sau: %s, dọn dẹp %d lần", s.Steps[1].Status, cleaned.Load())
	}
}

func TestUnassertedServerErrorFails(t *testing.T) {
	r := run(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, "id: a\nsteps: [{http: {service: s, path: /}}]")
	want(t, r.Scenarios[0], report.Failed, "status")
}

func TestDeadDependencyIsErrorNotFailure(t *testing.T) {
	r := run(t, ok, "id: a\nsteps: [{http: {service: chet, path: /}}]")
	want(t, r.Scenarios[0], report.Error, "refused")
	if r.Status != report.Error {
		t.Fatal(r.Status)
	}
}

func TestRetryMarksFlakyAndQuarantineDoesNotGate(t *testing.T) {
	var n atomic.Int32
	r := run(t, func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(503)
		}
	}, "id: a\nretries: 1\nsteps: [{http: {service: s, path: /}}]",
		"id: b\nquarantine: đang sửa\nsteps: [{set: {x: 1}, expect: {x: 2}}]")
	if s := r.Scenarios[0]; s.Status != report.Passed || !s.Flaky || len(s.Prior) != 1 {
		t.Fatalf("%+v", s)
	}
	want(t, r.Scenarios[1], report.Failed, "")
	if r.Status != report.Passed {
		t.Fatal(r.Status)
	}
}

func TestPolling(t *testing.T) {
	var n atomic.Int32
	h := func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintf(w, `{"n":%d}`, n.Add(1)) }
	r := run(t, h, `{id: a, steps: [{http: {service: s, path: /}, expect: {body.n: {gte: 3}}, eventually: {timeout: 3s, interval: 10ms}}]}`)
	want(t, r.Scenarios[0], report.Passed, "")
	n.Store(0)
	r = run(t, h, `{id: a, steps: [{http: {service: s, path: /}, expect: {body.n: {lt: 3}}, consistently: {timeout: 1s, interval: 10ms}}]}`)
	want(t, r.Scenarios[0], report.Failed, "body.n")
}

func TestKafkaSeesEarlierMessagesAndDuplicates(t *testing.T) {
	const produce = `  - { %s kafka: { conn: k, topic: ev, produce: { key: a, value: { id: "{{ .uid }}" } } } }
  - { sleep: 50ms }
  - kafka: { conn: k, topic: ev, consume: { match: { value.id: "{{ .uid }}" }, exact: 1, within: 3s, settle: 300ms } }
`
	r := run(t, ok, "id: mot\nsteps:\n"+fmt.Sprintf(produce, ""), "id: hai\nsteps:\n"+fmt.Sprintf(produce, "repeat: { times: 2 },"),
		"id: khong\nsteps: [{kafka: {conn: k, topic: chua-co, consume: {exact: 0, within: 300ms}}}]",
		"id: thieu\nsteps: [{kafka: {conn: k, topic: ev, consume: {match: {key: khong-co}, within: 300ms}}}]")
	want(t, r.Scenarios[0], report.Passed, "")
	want(t, r.Scenarios[1], report.Failed, "nhận 2")
	want(t, r.Scenarios[2], report.Passed, "")
	want(t, r.Scenarios[3], report.Failed, "count")
}

func TestLocksPreventOverlap(t *testing.T) {
	var now, peak atomic.Int32
	h := func(http.ResponseWriter, *http.Request) {
		if v := now.Add(1); v > peak.Load() {
			peak.Store(v)
		}
		time.Sleep(30 * time.Millisecond)
		now.Add(-1)
	}
	var ys []string
	for i := range 4 {
		ys = append(ys, fmt.Sprintf("id: s%d\nlocks: [x]\nsteps: [{http: {service: s, path: /}}]", i))
	}
	if run(t, h, ys...); peak.Load() != 1 {
		t.Fatalf("chạy chồng nhau: %d", peak.Load())
	}
}
