package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"soat/internal/assert"
	"soat/internal/driver"
	"soat/internal/report"
	"soat/internal/spec"
	"soat/internal/vars"
)

type result struct{ status, msg string }

var pass = result{status: report.Passed}

func worse(a, b result) result {
	if a.status == report.Passed || (a.status == report.Error && b.status == report.Failed) {
		return b
	}
	return a
}

func title(s *spec.Step) string {
	switch {
	case s.Name != "":
		return s.Name
	case s.HTTP != nil:
		return s.HTTP.Method + " " + s.HTTP.Path
	case s.Use != "":
		return "Flow " + s.Use
	case s.Call != "":
		return "Hàm Go " + s.Call
	case s.ID != "":
		return s.ID
	case s.Kafka != nil:
		return "Kafka " + s.Kafka.Topic
	}
	return s.Kind()
}

func (x *attempt) open(phase string, depth int, s *spec.Step, status string) *report.Step {
	r := &report.Step{Depth: depth, Phase: phase, ID: s.ID, Name: title(s), Kind: s.Kind(), Component: s.Component(), Status: status, StartMS: since(x.started)}
	x.run_.Update(func() {
		r.Index = len(x.j.res.Steps)
		x.j.res.Steps = append(x.j.res.Steps, r)
	})
	x.e.emit(Event{"step", x.run_.ID, x.j.res.Key, status})
	return r
}

func (x *attempt) skip(phase string, depth int, steps []spec.Step) {
	for i := range steps {
		x.open(phase, depth, &steps[i], report.Skipped)
	}
}

func (x *attempt) steps(ctx context.Context, phase string, depth int, steps []spec.Step, scope *vars.Scope) result {
	out := pass
	for i := range steps {
		s := &steps[i]
		r := x.step(ctx, phase, depth, s, scope)
		if r.status == report.Passed {
			continue
		}
		out = worse(out, r)
		// Teardown keeps going: one failed cleanup must not leak the rest.
		if !s.Continue && phase != "teardown" {
			x.skip(phase, depth, steps[i+1:])
			break
		}
	}
	return out
}

func (x *attempt) step(ctx context.Context, phase string, depth int, s *spec.Step, scope *vars.Scope) result {
	if s.If != "" {
		v, err := scope.Render(s.If)
		if err == nil && !truthy(v) {
			x.open(phase, depth, s, report.Skipped)
			return pass
		}
		if err != nil {
			r := x.open(phase, depth, s, report.Error)
			x.run_.Update(func() { r.Error = "if: " + err.Error() })
			return result{report.Error, title(s) + ": " + err.Error()}
		}
	}
	rec := x.open(phase, depth, s, report.Running)
	if n, err := scope.String(rec.Name); err == nil {
		x.run_.Update(func() { rec.Name = x.mask.String(n) })
	}
	t := time.Now()
	var res result
	switch {
	case s.Parallel != nil:
		res = x.parallel(ctx, phase, depth, s, scope)
	case s.Use != "":
		res = x.flow(ctx, phase, depth, s, scope, rec)
	default:
		res = x.leaf(ctx, s, scope, rec)
	}
	x.run_.Update(func() { rec.Status, rec.DurationMS = res.status, since(t) })
	x.e.emit(Event{"step", x.run_.ID, x.j.res.Key, res.status})
	return res
}

func truthy(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case bool:
		return t
	}
	s := strings.TrimSpace(vars.ToString(v))
	return s != "" && s != "false" && s != "0"
}

func (x *attempt) parallel(ctx context.Context, phase string, depth int, s *spec.Step, scope *vars.Scope) result {
	res := make([]result, len(s.Parallel))
	var wg sync.WaitGroup
	for i := range s.Parallel {
		wg.Go(func() { res[i] = x.step(ctx, phase, depth+1, &s.Parallel[i], scope) })
	}
	wg.Wait()
	out := pass
	for i, r := range res {
		if r.status != report.Passed && !s.Parallel[i].Continue {
			out = worse(out, r)
		}
	}
	return out
}

// flow runs in its own scope: it sees its parameters and the built-ins only,
// and hands values back solely through the caller's capture block.
func (x *attempt) flow(ctx context.Context, phase string, depth int, s *spec.Step, scope *vars.Scope, rec *report.Step) result {
	f := x.e.Suite.Flows[s.Use]
	fail := func(err error) result {
		x.run_.Update(func() { rec.Error = err.Error() })
		return result{report.Error, title(s) + ": " + err.Error()}
	}
	with, err := scope.Render(s.With)
	if err != nil {
		return fail(err)
	}
	inner := vars.NewScope(x.base)
	for k, v := range f.Params {
		if v, err = inner.Render(v); err != nil {
			return fail(err)
		}
		inner.Set(k, v)
	}
	if m, ok := with.(map[string]any); ok {
		for k, v := range m {
			inner.Set(k, v)
		}
	}
	r := x.steps(ctx, phase, depth+1, f.Steps, inner)
	if r.status != report.Passed {
		return r
	}
	out, err := x.capture(s, inner.Snapshot(), scope)
	x.run_.Update(func() { rec.Captured = out })
	if err != nil {
		return fail(err)
	}
	return pass
}

func (x *attempt) capture(s *spec.Step, doc any, scope *vars.Scope) (map[string]any, error) {
	if len(s.Capture) == 0 {
		return nil, nil
	}
	got := map[string]any{}
	var errs []error
	for name, path := range s.Capture {
		v, ok := vars.Lookup(doc, path)
		if !ok {
			errs = append(errs, fmt.Errorf("capture %s: không tìm thấy %q", name, path))
			continue
		}
		scope.Set(name, v)
		got[name] = v
	}
	x.mask.Learn(got)
	m, _ := x.mask.Value(got).(map[string]any)
	return m, errors.Join(errs...)
}

// shot is a single execution of a leaf action.
type shot struct {
	req    driver.Doc
	doc    driver.Doc
	checks []assert.Outcome
	err    error
}

func (s shot) ok() bool {
	if s.err != nil {
		return false
	}
	for _, c := range s.checks {
		if !c.OK {
			return false
		}
	}
	return true
}

func (x *attempt) leaf(ctx context.Context, s *spec.Step, scope *vars.Scope, rec *report.Step) result {
	limit := s.Timeout.Or(x.e.Cfg.Run.StepTimeout.Or(30 * time.Second))
	poll := s.Eventually
	if s.Consistently != nil {
		poll = s.Consistently
	}
	var window, interval time.Duration
	if poll != nil {
		def := 10 * time.Second
		if s.Consistently != nil {
			def = 2 * time.Second
		}
		window, interval = poll.Timeout.Or(def), poll.Interval.Or(200*time.Millisecond)
		limit = max(limit, window+5*time.Second)
	}
	if s.Kafka != nil && s.Kafka.Consume != nil {
		limit = max(limit, s.Kafka.Consume.Within.Or(10*time.Second)+10*time.Second)
	}
	if s.Sleep != "" {
		if d, err := time.ParseDuration(s.Sleep); err == nil {
			limit = max(limit, d+time.Second)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	var sh shot
	polls := 0
	if poll == nil {
		sh = x.fire(ctx, s, scope)
	} else {
		end := time.Now().Add(window)
		for {
			polls++
			cx, stop := context.WithTimeout(ctx, max(time.Until(end), time.Second))
			sh = x.fire(cx, s, scope)
			stop()
			if s.Eventually != nil && sh.ok() || s.Consistently != nil && !sh.ok() || time.Now().Add(interval).After(end) || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(interval):
			}
		}
	}

	x.mask.Learn(map[string]any(sh.req))
	x.mask.Learn(map[string]any(sh.doc))
	var captured map[string]any
	var capErr error
	if sh.ok() {
		captured, capErr = x.capture(s, map[string]any(sh.doc), scope)
	}

	res := pass
	switch {
	case sh.err != nil:
		res = result{report.Error, x.mask.String(sh.err.Error())}
	case !sh.ok():
		var m []string
		for _, c := range sh.checks {
			if !c.OK && !slices.Contains(m, c.Message) {
				m = append(m, c.Message)
			}
		}
		res = result{report.Failed, x.mask.String(strings.Join(m, "; "))}
		if s.Eventually != nil {
			res.msg += fmt.Sprintf(" (sau %s, %d lần thử)", window, polls)
		}
	case capErr != nil:
		res = result{report.Failed, capErr.Error()}
	}
	checks := make([]assert.Outcome, len(sh.checks))
	for i, c := range sh.checks {
		seg := strings.Split(c.Path, ".")
		last := seg[len(seg)-1]
		wrap := func(v any) any { // mask scalars whose path names a secret
			m, _ := x.mask.Value(map[string]any{last: v}).(map[string]any)
			return m[last]
		}
		if c.Op != "len" && c.Op != "type" && c.Op != "exists" {
			c.Want = wrap(c.Want)
		}
		if c.Op != "exists" {
			c.Got = x.evidenceSmall(wrap(c.Got))
		}
		c.Message = x.mask.String(c.Message)
		checks[i] = c
	}
	req, resp := x.evidence(anyDoc(sh.req)), x.evidence(anyDoc(sh.doc))
	curl := ""
	if s.HTTP != nil && s.Repeat == nil && sh.req != nil {
		if m, ok := x.mask.Value(map[string]any(sh.req)).(map[string]any); ok {
			curl = driver.Curl(m)
		}
	}
	x.run_.Update(func() {
		rec.Polls, rec.Checks, rec.Captured, rec.Request, rec.Response, rec.Curl = polls, checks, captured, req, resp, curl
		if res.status != report.Passed {
			rec.Error = res.msg
		}
	})
	if res.status != report.Passed {
		res.msg = rec.Name + ": " + res.msg
	}
	return res
}

func anyDoc(d driver.Doc) any {
	if d == nil {
		return nil
	}
	return map[string]any(d)
}

func (x *attempt) evidenceSmall(v any) any {
	if s, ok := v.(string); ok {
		if r := []rune(s); len(r) > 500 {
			return string(r[:500]) + "…"
		}
		return s
	}
	return x.evidence(v)
}

func (x *attempt) fire(ctx context.Context, s *spec.Step, scope *vars.Scope) shot {
	if s.Repeat != nil {
		return x.repeat(ctx, s, scope)
	}
	sh := x.act(ctx, s, scope)
	if sh.err == nil {
		sh.checks, sh.err = x.check(s, scope, sh.doc, sh.checks)
	}
	return sh
}

func (x *attempt) check(s *spec.Step, scope *vars.Scope, doc driver.Doc, checks []assert.Outcome) ([]assert.Outcome, error) {
	statusChecked := s.HTTP == nil || s.Repeat != nil
	for _, c := range s.Expect {
		c, err := renderCheck(c, scope)
		if err != nil {
			return checks, err
		}
		statusChecked = statusChecked || c.Path == "status"
		checks = append(checks, x.e.eval.Eval(map[string]any(doc), c))
	}
	if !statusChecked { // an unasserted 500 must never pass silently
		checks = append(checks, x.e.eval.Eval(map[string]any(doc), assert.Check{Path: "status", Op: "lt", Want: 400}))
	}
	return checks, nil
}

func renderCheck(c assert.Check, scope *vars.Scope) (assert.Check, error) {
	p, err := scope.String(c.Path)
	if err != nil {
		return c, err
	}
	w, err := scope.Render(c.Want)
	if err != nil {
		return c, fmt.Errorf("expect %s: %w", c.Path, err)
	}
	return assert.Check{Path: p, Op: c.Op, Want: w}, nil
}

func (x *attempt) repeat(ctx context.Context, s *spec.Step, scope *vars.Scope) shot {
	n, conc := s.Repeat.Times, s.Repeat.Concurrency
	if conc <= 0 {
		conc = 1
	}
	shots := make([]shot, n)
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	for i := range n {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			shots[i] = x.act(ctx, s, scope.With(map[string]any{"index": i}))
		})
	}
	wg.Wait()
	results, statuses, errs := []any{}, driver.Doc{}, 0
	var firstErr error
	for _, h := range shots {
		if h.err != nil {
			errs++
			if firstErr == nil {
				firstErr = h.err
			}
			results = append(results, driver.Doc{"error": h.err.Error()})
			continue
		}
		results = append(results, map[string]any(h.doc))
		if c, ok := h.doc["status"]; ok {
			k := fmt.Sprint(c)
			v, _ := statuses[k].(int)
			statuses[k] = v + 1
		}
	}
	out := shot{req: shots[0].req, doc: driver.Doc{"results": results, "statuses": statuses, "times": n, "errors": errs}}
	if errs == n {
		out.err = firstErr
		return out
	}
	out.checks, out.err = x.check(s, scope, out.doc, nil)
	return out
}

// act performs the action once, without the step's own expectations.
func (x *attempt) act(ctx context.Context, s *spec.Step, scope *vars.Scope) (sh shot) {
	cl := x.e.Clients
	switch s.Kind() {
	case "http":
		h := s.HTTP
		r := driver.HTTPRequest{Method: h.Method, HasJSON: h.JSON != nil, NoFollow: h.NoFollow}
		if r.Path, sh.err = scope.String(h.Path); sh.err != nil {
			return
		}
		if r.Body, sh.err = scope.String(h.Body); sh.err != nil {
			return
		}
		for _, f := range []struct {
			in  map[string]any
			out *map[string]any
		}{{h.Query, &r.Query}, {h.Headers, &r.Headers}, {h.Form, &r.Form}} {
			if f.in == nil {
				continue
			}
			var v any
			if v, sh.err = scope.Render(f.in); sh.err != nil {
				return
			}
			*f.out = v.(map[string]any)
		}
		if r.JSON, sh.err = scope.Render(h.JSON); sh.err != nil {
			return
		}
		hd := map[string]any{"X-Request-Id": "soat-" + vars.UUID(), "Traceparent": "00-" + x.trace + "-" + vars.UUID()[:8] + vars.UUID()[:8] + "-01"}
		for k, v := range r.Headers {
			hd[k] = v
		}
		r.Headers = hd
		sh.req, sh.doc, sh.err = cl.HTTP[h.Service].Do(ctx, r)
	case "postgres":
		p := s.Postgres
		var a any
		if a, sh.err = scope.Render(p.Args); sh.err != nil {
			return
		}
		args, _ := a.([]any)
		sh.req = driver.Doc{"sql": strings.TrimSpace(p.Query + p.Exec), "args": args}
		if p.Exec != "" {
			sh.doc, sh.err = cl.PG[p.Conn].Exec(ctx, p.Exec, args)
		} else {
			sh.doc, sh.err = cl.PG[p.Conn].Query(ctx, p.Query, args)
		}
	case "redis":
		if s.Redis.Key != "" {
			var k string
			if k, sh.err = scope.String(s.Redis.Key); sh.err != nil {
				return
			}
			sh.req = driver.Doc{"key": k}
			sh.doc, sh.err = cl.Redis[s.Redis.Conn].Get(ctx, k)
			return
		}
		var a any
		if a, sh.err = scope.Render(s.Redis.Cmd); sh.err != nil {
			return
		}
		sh.req = driver.Doc{"cmd": a}
		sh.doc, sh.err = cl.Redis[s.Redis.Conn].Do(ctx, a.([]any))
	case "kafka":
		return x.kafka(ctx, s.Kafka, scope)
	case "set":
		var v any
		if v, sh.err = scope.Render(s.Set); sh.err != nil {
			return
		}
		sh.doc = v.(map[string]any)
		for k, e := range sh.doc {
			scope.Set(k, e)
		}
	case "sleep":
		d, err := scope.String(s.Sleep)
		if err != nil {
			return shot{err: err}
		}
		t, err := time.ParseDuration(d)
		if err != nil {
			return shot{err: err}
		}
		select {
		case <-time.After(t):
		case <-ctx.Done():
			sh.err = ctx.Err()
		}
		sh.doc = driver.Doc{}
	case "call":
		var v any
		if v, sh.err = scope.Render(s.With); sh.err != nil {
			return
		}
		args, _ := v.(map[string]any)
		sh.req = driver.Doc{"function": s.Call, "with": args}
		func() {
			defer func() {
				if p := recover(); p != nil {
					sh.err = fmt.Errorf("hàm Go %s panic: %v", s.Call, p)
				}
			}()
			sh.doc, sh.err = x.e.Funcs[s.Call](ctx, cl, args)
		}()
	default:
		sh.err = fmt.Errorf("không hỗ trợ bước %q", s.Kind())
	}
	return
}

func (x *attempt) kafka(ctx context.Context, k *spec.Kafka, scope *vars.Scope) (sh shot) {
	cl := x.e.Clients.Kafka[k.Conn]
	topic, err := scope.String(k.Topic)
	if err != nil {
		return shot{err: err}
	}
	if p := k.Produce; p != nil {
		key, err := scope.String(p.Key)
		if err != nil {
			return shot{err: err}
		}
		h, err := scope.Render(p.Headers)
		if err != nil {
			return shot{err: err}
		}
		v, err := scope.Render(p.Value)
		if err != nil {
			return shot{err: err}
		}
		hd, _ := h.(map[string]any)
		sh.req = driver.Doc{"topic": topic, "key": key, "headers": hd, "value": v}
		sh.doc, sh.err = cl.Produce(ctx, topic, key, hd, v)
		return sh
	}
	c := k.Consume
	snap, ok := x.offsets[k.Conn+"|"+topic]
	if !ok {
		return shot{err: fmt.Errorf("topic %q chỉ biết được giữa chừng nên không chụp được offset lúc bắt đầu; hãy đặt tên topic trong vars của kịch bản", topic)}
	}
	if snap.err != nil {
		return shot{err: fmt.Errorf("không đọc được offset đầu kịch bản: %w", snap.err)}
	}
	match := make([]assert.Check, len(c.Match))
	desc := driver.Doc{}
	for i, m := range c.Match {
		if match[i], err = renderCheck(m, scope); err != nil {
			return shot{err: err}
		}
		desc[match[i].Path+" "+match[i].Op] = match[i].Want
	}
	o := driver.ConsumeOpts{From: snap.o, Min: max(c.Min, 1), Exact: c.Exact, Within: c.Within.Or(10 * time.Second), Settle: c.Settle.Or(700 * time.Millisecond),
		Match: func(d driver.Doc) bool {
			for _, m := range match {
				if !x.e.eval.Eval(map[string]any(d), m).OK {
					return false
				}
			}
			return true
		}}
	from := driver.Doc{}
	for p, off := range snap.o {
		from[fmt.Sprint(p)] = off
	}
	sh.req = driver.Doc{"topic": topic, "match": desc, "from_offsets": from, "within": o.Within.String()}
	if sh.doc, sh.err = cl.Consume(ctx, topic, o); sh.err != nil {
		return sh
	}
	want := assert.Check{Path: "count", Op: "gte", Want: o.Min}
	if c.Exact != nil {
		want = assert.Check{Path: "count", Op: "eq", Want: *c.Exact}
	}
	sh.checks = []assert.Outcome{x.e.eval.Eval(map[string]any(sh.doc), want)}
	return sh
}
