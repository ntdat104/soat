// Package engine executes scenarios.
package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"soat/internal/assert"
	"soat/internal/config"
	"soat/internal/driver"
	"soat/internal/redact"
	"soat/internal/report"
	"soat/internal/spec"
	"soat/internal/vars"
)

// Func is a Go step, called from YAML with `call: name`.
type Func func(ctx context.Context, c *driver.Clients, args map[string]any) (driver.Doc, error)

type Event struct {
	Type   string `json:"type"` // run | scenario | step
	RunID  string `json:"run_id"`
	Key    string `json:"key,omitempty"`
	Status string `json:"status,omitempty"`
}

type Engine struct {
	Cfg     *config.Config
	Suite   *spec.Suite
	Clients *driver.Clients
	Funcs   map[string]Func
	OnEvent func(Event)

	eval     *assert.Evaluator
	redactor *redact.Redactor
}

func New(cfg *config.Config, suite *spec.Suite, cl *driver.Clients, funcs map[string]Func) *Engine {
	return &Engine{Cfg: cfg, Suite: suite, Clients: cl, Funcs: funcs,
		eval:     &assert.Evaluator{SchemaDir: cfg.Paths.Schemas},
		redactor: redact.New(cfg.Redact.Keys, cfg.Secrets())}
}

type Options struct {
	Selection spec.Selection
	Trigger   string
	FailFast  bool
	Workers   int
}

type job struct {
	s    *spec.Scenario
	vars map[string]any
	res  *report.Scenario
}

// Prepare expands the selection into a pending run.
func (e *Engine) Prepare(o Options) (*report.Run, func(context.Context), error) {
	picked := e.Suite.Select(o.Selection)
	if len(picked) == 0 {
		return nil, nil, fmt.Errorf("không có kịch bản nào khớp bộ lọc")
	}
	run := &report.Run{
		ID: time.Now().Format("20060102-150405") + "-" + vars.RandString(4), Env: e.Cfg.Name, Status: report.Running,
		Trigger: o.Trigger, Commit: gitCommit(), Filter: describe(o.Selection), StartedAt: time.Now(),
	}
	var jobs []job
	for _, s := range picked {
		cases := s.Cases
		if len(cases) == 0 {
			cases = []spec.Case{{}}
		}
		for _, c := range cases {
			key := s.ID
			if c.Name != "" {
				key += "[" + c.Name + "]"
			}
			r := &report.Scenario{Key: key, ID: s.ID, Name: s.Name, Case: c.Name, Description: s.Description, File: s.File, Tags: s.Tags,
				Owner: s.Owner, Severity: s.Severity, Quarantine: s.Quarantine, Components: e.Suite.Components(s), Status: report.Pending}
			run.Scenarios = append(run.Scenarios, r)
			jobs = append(jobs, job{s, c.Vars, r})
		}
	}
	run.Tally()
	return run, func(ctx context.Context) { e.execute(ctx, run, jobs, o) }, nil
}

func describe(q spec.Selection) string {
	var p []string
	if len(q.IDs) > 0 {
		p = append(p, "id: "+strings.Join(q.IDs, ", "))
	}
	if len(q.Tags) > 0 {
		p = append(p, "tag: "+strings.Join(q.Tags, ", "))
	}
	if len(q.Exclude) > 0 {
		p = append(p, "trừ: "+strings.Join(q.Exclude, ", "))
	}
	return strings.Join(p, "; ")
}

func gitCommit() string {
	b, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func (e *Engine) emit(ev Event) {
	if e.OnEvent != nil {
		e.OnEvent(ev)
	}
}

func (e *Engine) execute(ctx context.Context, run *report.Run, jobs []job, o Options) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := o.Workers
	if workers <= 0 {
		workers = e.Cfg.Run.Workers
	}
	slots := make(chan struct{}, workers)
	locks := map[string]chan struct{}{}
	for _, j := range jobs {
		for _, l := range j.s.Locks {
			if locks[l] == nil {
				locks[l] = make(chan struct{}, 1)
			}
		}
	}
	e.emit(Event{Type: "run", RunID: run.ID, Status: report.Running})
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Go(func() {
			// Locks are taken in sorted order and before a worker slot, so
			// waiting scenarios neither deadlock nor hold a slot idle.
			names := slices.Clone(j.s.Locks)
			sort.Strings(names)
			var held []chan struct{}
			acquire := func(c chan struct{}) bool {
				select {
				case c <- struct{}{}:
					held = append(held, c)
					return true
				case <-ctx.Done():
					return false
				}
			}
			defer func() {
				for _, c := range held {
					<-c
				}
			}()
			ok := true
			for _, n := range slices.Compact(names) {
				ok = ok && acquire(locks[n])
			}
			if ok = ok && acquire(slots); !ok || ctx.Err() != nil {
				run.Update(func() {
					j.res.Status, j.res.Message = report.Skipped, "lượt chạy đã dừng trước khi tới kịch bản này"
					run.Tally()
				})
				e.emit(Event{"scenario", run.ID, j.res.Key, report.Skipped})
				return
			}
			e.scenario(ctx, run, j)
			if o.FailFast && j.s.Quarantine == "" && report.Bad(j.res.Status) {
				cancel()
			}
		})
	}
	wg.Wait()
	run.Update(func() {
		run.DurationMS = since(run.StartedAt)
		run.Tally()
		run.Status = run.Verdict()
	})
}

func since(t time.Time) float64 { return float64(time.Since(t).Microseconds()) / 1000 }

func (e *Engine) scenario(ctx context.Context, run *report.Run, j job) {
	retries := e.Cfg.Run.Retries
	if j.s.Retries != nil {
		retries = *j.s.Retries
	}
	for n := 1; ; n++ {
		run.Update(func() {
			j.res.Status, j.res.Attempt, j.res.Steps, j.res.Message = report.Running, n, nil, ""
			j.res.StartedAt = time.Now()
			run.Tally()
		})
		e.emit(Event{"scenario", run.ID, j.res.Key, report.Running})
		x := e.newExec(run, j)
		status, msg := x.run(ctx)
		retry := report.Bad(status) && n <= retries && ctx.Err() == nil
		run.Update(func() {
			j.res.DurationMS = since(j.res.StartedAt)
			if retry {
				j.res.Prior = append(j.res.Prior, msg)
				return
			}
			j.res.Status, j.res.Message = status, msg
			j.res.Flaky = n > 1 && status == report.Passed
			run.DurationMS = since(run.StartedAt)
			run.Tally()
		})
		if !retry {
			e.emit(Event{"scenario", run.ID, j.res.Key, status})
			return
		}
	}
}

// attempt is one try at one scenario.
type attempt struct {
	e       *Engine
	run_    *report.Run
	j       job
	base    map[string]any // visible to flows as well
	scope   *vars.Scope
	mask    *redact.Session
	trace   string
	started time.Time
	offsets map[string]offsetSnap
}

type offsetSnap struct {
	o   driver.Offsets
	err error
}

func (e *Engine) newExec(run *report.Run, j job) *attempt {
	base := map[string]any{"runId": run.ID, "scenarioId": j.s.ID, "caseName": j.res.Case, "uid": vars.RandString(8), "env": e.Cfg.Name}
	for k, v := range e.Cfg.Vars {
		base[k] = v
	}
	x := &attempt{e: e, run_: run, j: j, base: base, mask: e.redactor.Session(), trace: strings.ReplaceAll(vars.UUID(), "-", ""),
		started: time.Now(), offsets: map[string]offsetSnap{}}
	run.Update(func() { j.res.TraceID = x.trace })
	return x
}

func (x *attempt) run(ctx context.Context) (status, msg string) {
	limit := x.j.s.Timeout.Or(x.e.Cfg.Run.ScenarioTimeout.Or(2 * time.Minute))
	cx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	// vars may refer to built-ins, case vars may refer to vars.
	x.scope = vars.NewScope(x.base)
	for _, layer := range []map[string]any{x.j.s.Vars, x.j.vars} {
		r, err := x.scope.Render(layer)
		if err != nil {
			return report.Error, "vars: " + err.Error()
		}
		if m, ok := r.(map[string]any); ok {
			for k, v := range m {
				x.scope.Set(k, v)
			}
		}
	}
	x.snapshotTopics(cx)

	r := x.steps(cx, "setup", 0, x.j.s.Setup, x.scope)
	if r.status == report.Passed {
		r = x.steps(cx, "steps", 0, x.j.s.Steps, x.scope)
	} else {
		x.skip("steps", 0, x.j.s.Steps)
	}
	if r.status != report.Passed && cx.Err() == context.DeadlineExceeded && ctx.Err() == nil {
		r = result{report.Error, fmt.Sprintf("kịch bản quá thời gian %s; %s", limit, r.msg)}
	}
	// Teardown always runs, even after cancellation.
	td, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer stop()
	t := x.steps(td, "teardown", 0, x.j.s.Teardown, x.scope)
	if r.status == report.Passed && t.status != report.Passed {
		r = result{report.Error, "teardown: " + t.msg}
	}
	return r.status, r.msg
}

func (x *attempt) snapshotTopics(ctx context.Context) {
	for _, ct := range x.e.Suite.Topics(x.j.s) {
		topic, err := x.scope.String(ct[1])
		if err != nil {
			continue // reported by the step itself
		}
		k := ct[0] + "|" + topic
		if _, ok := x.offsets[k]; ok {
			continue
		}
		cx, cancel := context.WithTimeout(ctx, 10*time.Second)
		o, err := x.e.Clients.Kafka[ct[0]].EndOffsets(cx, topic)
		cancel()
		x.offsets[k] = offsetSnap{o, err}
	}
}

// evidence masks and size-limits a document before it is stored.
func (x *attempt) evidence(v any) any {
	if v == nil {
		return nil
	}
	m := x.mask.Value(v)
	b, err := json.Marshal(m)
	if err != nil {
		return fmt.Sprint(m)
	}
	if lim := x.e.Cfg.Run.MaxEvidence; len(b) > lim {
		return map[string]any{"_cắt_bớt": fmt.Sprintf("chỉ giữ %d trong %d byte", lim, len(b)), "xem_trước": strings.ToValidUTF8(string(b[:lim]), "")}
	}
	return m
}
