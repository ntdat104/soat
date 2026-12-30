// Package server serves the dashboard and its API.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"soat/internal/config"
	"soat/internal/driver"
	"soat/internal/engine"
	"soat/internal/report"
	"soat/internal/spec"
	"soat/internal/store"
	"soat/web"
)

type Server struct {
	cfg     *config.Config
	clients *driver.Clients
	funcs   map[string]engine.Func
	store   *store.Store
	token   string
	local   bool // bound to loopback

	mu     sync.Mutex
	active *report.Run
	cancel context.CancelFunc
	health []component
	subs   map[chan []byte]bool
	ctx    context.Context
	wg     sync.WaitGroup
}

type component struct {
	driver.Health
	History []point `json:"history"`
}

type point struct {
	At    time.Time `json:"at"`
	MS    float64   `json:"ms"`
	State string    `json:"state"`
}

const historyLen = 60

func New(cfg *config.Config, cl *driver.Clients, funcs map[string]engine.Func, st *store.Store, token string) *Server {
	return &Server{cfg: cfg, clients: cl, funcs: funcs, store: st, token: token, subs: map[chan []byte]bool{}}
}

// Serve blocks until ctx ends.
func (s *Server) Serve(ctx context.Context, addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	s.local = host == "localhost" || ip != nil && ip.IsLoopback()
	if !s.local && s.token == "" {
		return fmt.Errorf("địa chỉ %s mở ra ngoài máy này: hãy đặt SOAT_TOKEN để bảo vệ dashboard", addr)
	}
	s.ctx = ctx
	go s.monitor(ctx)
	srv := &http.Server{Addr: addr, Handler: s.guard(s.routes()), ReadHeaderTimeout: 5 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	go func() {
		<-ctx.Done()
		c, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = srv.Shutdown(c)
	}()
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	s.wg.Wait() // let the active run finish its teardown
	return nil
}

func (s *Server) routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(web.Index)
	})
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	m.HandleFunc("POST /api/login", s.login)
	m.HandleFunc("GET /api/overview", s.overview)
	m.HandleFunc("GET /api/scenarios", s.scenarios)
	m.HandleFunc("GET /api/scenarios/{id}/source", s.source)
	m.HandleFunc("POST /api/runs", s.start)
	m.HandleFunc("POST /api/runs/{id}/cancel", s.stop)
	m.HandleFunc("GET /api/runs/{id}", s.run)
	m.HandleFunc("GET /api/runs/{id}/scenario", s.runScenario)
	m.HandleFunc("GET /api/runs/{id}/junit.xml", s.junit)
	m.HandleFunc("GET /api/runs/{id}/report.html", s.html)
	m.HandleFunc("GET /api/events", s.events)
	return m
}

func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		if s.local { // stop DNS rebinding
			host := r.Host
			if x, _, err := net.SplitHostPort(host); err == nil {
				host = x
			}
			if ip := net.ParseIP(strings.Trim(host, "[]")); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
				fail(w, 403, "host không hợp lệ")
				return
			}
		}
		// A custom header cannot be sent cross-site without a CORS preflight.
		if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Header.Get("X-Soat") == "" {
			fail(w, 403, "thiếu header X-Soat")
			return
		}
		if strings.HasPrefix(r.URL.Path, "/api/") && r.URL.Path != "/api/login" && !s.authorized(r) {
			fail(w, 401, "cần mã truy cập")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) match(t string) bool {
	return subtle.ConstantTimeCompare([]byte(t), []byte(s.token)) == 1
}

func (s *Server) authorized(r *http.Request) bool {
	if s.token == "" || s.match(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")) {
		return true
	}
	c, err := r.Cookie("soat")
	return err == nil && s.match(c.Value)
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var in struct{ Token string }
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in)
	if s.token == "" || !s.match(in.Token) {
		time.Sleep(300 * time.Millisecond)
		fail(w, 401, "mã truy cập không đúng")
		return
	}
	http.SetCookie(w, &http.Cookie{Name: "soat", Value: in.Token, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil})
	reply(w, map[string]bool{"ok": true})
}

func reply(w http.ResponseWriter, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	raw(w, b)
}

func raw(w http.ResponseWriter, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func fail(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func (s *Server) monitor(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		hs := s.clients.Probe(ctx)
		if ctx.Err() != nil {
			return
		}
		s.mu.Lock()
		old := map[string][]point{}
		for _, c := range s.health {
			old[c.ID] = c.History
		}
		next := make([]component, len(hs))
		for i, h := range hs {
			p := append(append([]point{}, old[h.ID]...), point{h.At, h.LatencyMS, h.State})
			if len(p) > historyLen {
				p = p[len(p)-historyLen:]
			}
			next[i] = component{h, p}
		}
		s.health = next
		s.mu.Unlock()
		s.publish("health", next)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) publish(kind string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	msg := fmt.Appendf(nil, "event: %s\ndata: %s\n\n", kind, b)
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.subs {
		select {
		case c <- msg:
		default: // a slow browser misses an event; it refetches on the next one
		}
	}
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	f, ok := w.(http.Flusher)
	if !ok {
		fail(w, 500, "không hỗ trợ streaming")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	c := make(chan []byte, 256)
	s.mu.Lock()
	s.subs[c] = true
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.subs, c); s.mu.Unlock() }()
	_, _ = w.Write([]byte("retry: 2000\n\n"))
	f.Flush()
	beat := time.NewTicker(15 * time.Second)
	defer beat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case m := <-c:
			_, _ = w.Write(m)
		case <-beat.C:
			_, _ = w.Write([]byte(": beat\n\n"))
		}
		f.Flush()
	}
}

// runInfo is what lists need.
type runInfo struct {
	ID         string         `json:"id"`
	Status     string         `json:"status"`
	Trigger    string         `json:"trigger"`
	Commit     string         `json:"commit,omitempty"`
	Filter     string         `json:"filter,omitempty"`
	StartedAt  time.Time      `json:"started_at"`
	DurationMS float64        `json:"duration_ms"`
	Totals     map[string]int `json:"totals"`
}

type cell struct {
	Run    string  `json:"run"`
	Status string  `json:"status"`
	Flaky  bool    `json:"flaky,omitempty"`
	MS     float64 `json:"ms"`
}

func (s *Server) overview(w http.ResponseWriter, _ *http.Request) {
	runs := s.store.Recent(40)
	infos := make([]runInfo, len(runs))
	history := map[string][]cell{}
	for i, r := range runs {
		infos[i] = runInfo{r.ID, r.Status, r.Trigger, r.Commit, r.Filter, r.StartedAt, r.DurationMS, r.Totals}
		for _, x := range r.Scenarios {
			if len(history[x.Key]) < 20 {
				history[x.Key] = append(history[x.Key], cell{r.ID, x.Status, x.Flaky, x.DurationMS})
			}
		}
	}
	s.mu.Lock()
	health := s.health
	id := ""
	if s.active != nil {
		id = s.active.ID
	}
	s.mu.Unlock()
	if health == nil {
		health = []component{}
	}
	reply(w, map[string]any{"env": s.cfg.Name, "health": health, "runs": infos, "history": history, "active": id})
}

func (s *Server) scenarios(w http.ResponseWriter, _ *http.Request) {
	su, err := spec.Load(s.cfg, s.hasFunc)
	out := []map[string]any{}
	for _, x := range su.Scenarios {
		cases := []string{}
		for _, c := range x.Cases {
			cases = append(cases, c.Name)
		}
		n := 0
		for _, st := range [][]spec.Step{x.Setup, x.Steps, x.Teardown} {
			spec.Walk(st, func(*spec.Step) { n++ })
		}
		out = append(out, map[string]any{"id": x.ID, "name": x.Name, "description": x.Description, "tags": x.Tags, "owner": x.Owner,
			"severity": x.Severity, "quarantine": x.Quarantine, "cases": cases, "steps": n, "components": su.Components(x), "file": x.File})
	}
	msg := []string{}
	if err != nil {
		msg = strings.Split(err.Error(), "\n")
	}
	reply(w, map[string]any{"scenarios": out, "errors": msg})
}

func (s *Server) hasFunc(n string) bool { return s.funcs[n] != nil }

func (s *Server) source(w http.ResponseWriter, r *http.Request) {
	su, _ := spec.Load(s.cfg, s.hasFunc)
	for _, x := range su.Scenarios { // the path comes from the suite, never from the URL
		if x.ID == r.PathValue("id") {
			b, err := os.ReadFile(x.File)
			if err != nil {
				fail(w, 500, err.Error())
				return
			}
			reply(w, map[string]string{"file": x.File, "yaml": string(b)})
			return
		}
	}
	fail(w, 404, "không có kịch bản này")
}

func (s *Server) start(w http.ResponseWriter, r *http.Request) {
	var sel spec.Selection
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&sel); err != nil {
		fail(w, 400, "body không hợp lệ")
		return
	}
	su, err := spec.Load(s.cfg, s.hasFunc) // pick up edited files without a restart
	if err != nil {
		fail(w, 422, err.Error())
		return
	}
	e := engine.New(s.cfg, su, s.clients, s.funcs)
	e.OnEvent = func(ev engine.Event) { s.publish("run", ev) }
	run, exec, err := e.Prepare(engine.Options{Selection: sel, Trigger: "dashboard"})
	if err != nil {
		fail(w, 422, err.Error())
		return
	}
	s.mu.Lock()
	if s.active != nil {
		s.mu.Unlock()
		fail(w, 409, "đang có một lượt chạy, hãy đợi hoặc dừng nó trước")
		return
	}
	ctx, cancel := context.WithCancel(s.ctx)
	s.active, s.cancel = run, cancel
	s.wg.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.wg.Done()
		defer cancel()
		exec(ctx)
		if err := s.store.Save(run); err != nil {
			slog.Error("không lưu được kết quả", "err", err)
		}
		s.mu.Lock()
		s.active, s.cancel = nil, nil
		s.mu.Unlock()
		s.publish("run", engine.Event{Type: "run", RunID: run.ID, Status: run.Status})
	}()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(202)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": run.ID})
}

func (s *Server) stop(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil || s.active.ID != r.PathValue("id") {
		fail(w, 404, "lượt chạy này đã kết thúc")
		return
	}
	s.cancel()
	reply(w, map[string]bool{"ok": true})
}

func (s *Server) find(id string) *report.Run {
	s.mu.Lock()
	a := s.active
	s.mu.Unlock()
	if a != nil && a.ID == id {
		return a
	}
	return s.store.Load(id)
}

func (s *Server) run(w http.ResponseWriter, r *http.Request) {
	x := s.find(r.PathValue("id"))
	if x == nil {
		fail(w, 404, "không tìm thấy lượt chạy")
		return
	}
	b, err := x.JSON(true)
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	raw(w, b)
}

func (s *Server) runScenario(w http.ResponseWriter, r *http.Request) {
	x := s.find(r.PathValue("id"))
	if x == nil {
		fail(w, 404, "không tìm thấy lượt chạy")
		return
	}
	b, err := x.ScenarioJSON(r.URL.Query().Get("key"))
	if err != nil || b == nil {
		fail(w, 404, "không tìm thấy kịch bản trong lượt chạy")
		return
	}
	raw(w, b)
}

func (s *Server) junit(w http.ResponseWriter, r *http.Request) {
	x := s.store.Load(r.PathValue("id"))
	if x == nil {
		fail(w, 404, "không tìm thấy lượt chạy")
		return
	}
	b, err := report.JUnit(x)
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Content-Disposition", `attachment; filename="junit-`+x.ID+`.xml"`)
	_, _ = w.Write(b)
}

func (s *Server) html(w http.ResponseWriter, r *http.Request) {
	x := s.store.Load(r.PathValue("id"))
	if x == nil {
		fail(w, 404, "không tìm thấy lượt chạy")
		return
	}
	b, err := x.JSON(false) // re-encoded, so "<" is escaped even if the file was edited
	if err == nil {
		b, err = web.Static(b)
	}
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="soat-`+x.ID+`.html"`)
	_, _ = w.Write(b)
}
