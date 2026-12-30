// Package spec defines the YAML scenario format and validates it up front, so
// typos are reported before anything is executed.
package spec

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"soat/internal/assert"
	"soat/internal/config"
	"soat/internal/vars"

	"github.com/goccy/go-yaml"
)

type Scenario struct {
	ID          string          `yaml:"id"`
	Name        string          `yaml:"name"`
	Description string          `yaml:"description"`
	Tags        []string        `yaml:"tags"`
	Owner       string          `yaml:"owner"`
	Severity    string          `yaml:"severity"`
	Timeout     config.Duration `yaml:"timeout"`
	Retries     *int            `yaml:"retries"`
	Quarantine  string          `yaml:"quarantine"` // reason; result is reported but does not gate
	Locks       []string        `yaml:"locks"`      // scenarios sharing a lock never overlap
	Vars        map[string]any  `yaml:"vars"`
	Cases       []Case          `yaml:"cases"`
	Setup       []Step          `yaml:"setup"`
	Steps       []Step          `yaml:"steps"`
	Teardown    []Step          `yaml:"teardown"`

	File string `yaml:"-"`
}

type Case struct {
	Name string         `yaml:"name"`
	Vars map[string]any `yaml:"vars"`
}

// Flow is a reusable list of steps with declared inputs.
type Flow struct {
	ID          string         `yaml:"id"`
	Description string         `yaml:"description"`
	Params      map[string]any `yaml:"params"` // name -> default; null means required
	Steps       []Step         `yaml:"steps"`
	File        string         `yaml:"-"`
}

type Step struct {
	ID   string `yaml:"id"`
	Name string `yaml:"name"`
	If   string `yaml:"if"`

	HTTP     *HTTP          `yaml:"http"`
	Postgres *Postgres      `yaml:"postgres"`
	Redis    *Redis         `yaml:"redis"`
	Kafka    *Kafka         `yaml:"kafka"`
	Set      map[string]any `yaml:"set"`
	Sleep    string         `yaml:"sleep"`
	Call     string         `yaml:"call"` // registered Go function
	Use      string         `yaml:"use"`  // flow id
	With     map[string]any `yaml:"with"` // arguments for call / use
	Parallel []Step         `yaml:"parallel"`

	Repeat       *Repeat           `yaml:"repeat"`
	Expect       Expect            `yaml:"expect"`
	Capture      map[string]string `yaml:"capture"`
	Eventually   *Poll             `yaml:"eventually"`
	Consistently *Poll             `yaml:"consistently"`
	Timeout      config.Duration   `yaml:"timeout"`
	Continue     bool              `yaml:"continue_on_failure"`
}

type HTTP struct {
	Service  string         `yaml:"service"`
	Method   string         `yaml:"method"`
	Path     string         `yaml:"path"`
	Query    map[string]any `yaml:"query"`
	Headers  map[string]any `yaml:"headers"`
	JSON     any            `yaml:"json"`
	Form     map[string]any `yaml:"form"`
	Body     string         `yaml:"body"`
	NoFollow bool           `yaml:"no_follow"`
}

type Postgres struct {
	Conn  string `yaml:"conn"`
	Query string `yaml:"query"` // read-only transaction
	Exec  string `yaml:"exec"`  // needs allow_write on the connection
	Args  []any  `yaml:"args"`
}

type Redis struct {
	Conn string `yaml:"conn"`
	Key  string `yaml:"key"` // reads type, value and TTL in one go
	Cmd  []any  `yaml:"cmd"`
}

type Kafka struct {
	Conn    string   `yaml:"conn"`
	Topic   string   `yaml:"topic"`
	Produce *Produce `yaml:"produce"`
	Consume *Consume `yaml:"consume"`
}

type Produce struct {
	Key     string         `yaml:"key"`
	Headers map[string]any `yaml:"headers"`
	Value   any            `yaml:"value"`
}

type Consume struct {
	Match  Expect          `yaml:"match"`
	Min    int             `yaml:"min"`
	Exact  *int            `yaml:"exact"`
	Within config.Duration `yaml:"within"`
	Settle config.Duration `yaml:"settle"`
}

type Repeat struct {
	Times       int `yaml:"times"`
	Concurrency int `yaml:"concurrency"`
}

type Poll struct {
	Timeout  config.Duration `yaml:"timeout"`
	Interval config.Duration `yaml:"interval"`
}

// Expect is an ordered list of checks written as path: value or path: {op: value}.
type Expect []assert.Check

func (e *Expect) UnmarshalYAML(b []byte) error {
	var m yaml.MapSlice
	if err := yaml.Unmarshal(b, &m); err != nil {
		return fmt.Errorf("expect phải có dạng đường_dẫn: giá_trị: %w", err)
	}
	for _, it := range m {
		path := fmt.Sprint(it.Key)
		ops, ok := it.Value.(map[string]any)
		if !ok {
			*e = append(*e, assert.Check{Path: path, Op: "eq", Want: it.Value})
			continue
		}
		keys := make([]string, 0, len(ops))
		for k := range ops {
			if !assert.KnownOp(k) {
				return fmt.Errorf("%s: toán tử %q không tồn tại (để so sánh cả object, dùng {eq: {...}} hoặc {like: {...}}); có: %s",
					path, k, strings.Join(assert.Ops(), ", "))
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			*e = append(*e, assert.Check{Path: path, Op: k, Want: ops[k]})
		}
	}
	return nil
}

// Kind returns the action type; Validate guarantees there is exactly one.
func (s *Step) Kind() string {
	k := s.kinds()
	if len(k) == 0 {
		return ""
	}
	return k[0]
}

func (s *Step) kinds() []string {
	var k []string
	for _, x := range []struct {
		n  string
		on bool
	}{{"http", s.HTTP != nil}, {"postgres", s.Postgres != nil}, {"redis", s.Redis != nil}, {"kafka", s.Kafka != nil},
		{"set", s.Set != nil}, {"sleep", s.Sleep != ""}, {"call", s.Call != ""}, {"use", s.Use != ""}, {"parallel", s.Parallel != nil}} {
		if x.on {
			k = append(k, x.n)
		}
	}
	return k
}

// Component names the external system a step touches, or "".
func (s *Step) Component() string {
	switch {
	case s.HTTP != nil:
		return "service:" + s.HTTP.Service
	case s.Postgres != nil:
		return "postgres:" + s.Postgres.Conn
	case s.Redis != nil:
		return "redis:" + s.Redis.Conn
	case s.Kafka != nil:
		return "kafka:" + s.Kafka.Conn
	}
	return ""
}

// Suite is everything loaded from disk.
type Suite struct {
	Scenarios []*Scenario
	Flows     map[string]*Flow
}

// Load parses every scenario and flow file, then validates them against cfg.
// hasFunc reports whether a `call:` name is registered.
func Load(cfg *config.Config, hasFunc func(string) bool) (*Suite, error) {
	su := &Suite{Flows: map[string]*Flow{}}
	var errs []error
	each(cfg.Paths.Flows, &errs, func(p string, b []byte) error {
		var f Flow
		if err := yaml.UnmarshalWithOptions(b, &f, yaml.Strict()); err != nil {
			return err
		}
		if f.ID == "" {
			return errors.New("thiếu id")
		}
		if su.Flows[f.ID] != nil {
			return fmt.Errorf("trùng flow id %q", f.ID)
		}
		f.File = p
		su.Flows[f.ID] = &f
		return nil
	})
	seen := map[string]string{}
	each(cfg.Paths.Scenarios, &errs, func(p string, b []byte) error {
		var s Scenario
		if err := yaml.UnmarshalWithOptions(b, &s, yaml.Strict()); err != nil {
			return err
		}
		if q := seen[s.ID]; q != "" {
			return fmt.Errorf("trùng id %q với %s", s.ID, q)
		}
		seen[s.ID] = p
		s.File = p
		su.Scenarios = append(su.Scenarios, &s)
		return nil
	})
	v := &validator{cfg: cfg, suite: su, hasFunc: hasFunc}
	for _, f := range su.Flows {
		v.at = f.File
		v.steps("steps", f.Steps)
		if v.cycle(f.ID, nil) {
			v.add("flow gọi vòng lặp chính nó")
		}
	}
	for _, s := range su.Scenarios {
		v.scenario(s)
	}
	errs = append(errs, v.errs...)
	sort.Slice(su.Scenarios, func(i, j int) bool { return su.Scenarios[i].File < su.Scenarios[j].File })
	return su, errors.Join(errs...)
}

func each(dir string, errs *[]error, fn func(string, []byte) error) {
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e := filepath.Ext(p); d.IsDir() || (e != ".yaml" && e != ".yml") {
			return nil
		}
		b, err := os.ReadFile(p)
		if err == nil {
			err = fn(p, b)
		}
		if err != nil {
			*errs = append(*errs, fmt.Errorf("%s: %w", p, err))
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		*errs = append(*errs, err)
	}
}

type validator struct {
	cfg     *config.Config
	suite   *Suite
	hasFunc func(string) bool
	at      string
	errs    []error
}

func (v *validator) add(f string, a ...any) {
	v.errs = append(v.errs, fmt.Errorf("%s: %s", v.at, fmt.Sprintf(f, a...)))
}

var reID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
var reVar = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (v *validator) scenario(s *Scenario) {
	v.at = s.File
	if !reID.MatchString(s.ID) {
		v.add("id %q không hợp lệ (chữ, số, - và _)", s.ID)
	}
	if s.Name == "" {
		s.Name = s.ID
	}
	if s.Severity == "" {
		s.Severity = "normal"
	}
	if !slices.Contains([]string{"critical", "high", "normal", "low"}, s.Severity) {
		v.add("severity phải là critical, high, normal hoặc low")
	}
	if len(s.Steps) == 0 {
		v.add("chưa có bước nào trong steps")
	}
	names := map[string]bool{}
	for i, c := range s.Cases {
		if c.Name == "" || names[c.Name] {
			v.add("cases[%d]: tên trống hoặc bị trùng", i)
		}
		names[c.Name] = true
	}
	v.steps("setup", s.Setup)
	v.steps("steps", s.Steps)
	v.steps("teardown", s.Teardown)
}

func (v *validator) steps(at string, steps []Step) {
	ids := map[string]bool{}
	for i := range steps {
		s := &steps[i]
		w := fmt.Sprintf("%s[%d]", at, i)
		if s.ID != "" {
			w += "(" + s.ID + ")"
			if !reID.MatchString(s.ID) {
				v.add("%s: id không hợp lệ", w)
			}
			if ids[s.ID] {
				v.add("%s: id bị trùng", w)
			}
			ids[s.ID] = true
		}
		v.step(w, s)
	}
}

func (v *validator) step(w string, s *Step) {
	k := s.kinds()
	if len(k) != 1 {
		v.add("%s: mỗi bước cần đúng một hành động, đang có %d %v", w, len(k), k)
		return
	}
	known := func(kind, name string, ok bool) {
		if !ok {
			v.add("%s: %s %q chưa khai báo trong config", w, kind, name)
		}
	}
	var tpl []any
	switch k[0] {
	case "http":
		h := s.HTTP
		_, ok := v.cfg.Services[h.Service]
		known("service", h.Service, ok)
		if h.Method == "" {
			h.Method = "GET"
		}
		h.Method = strings.ToUpper(h.Method)
		n := 0
		for _, b := range []bool{h.JSON != nil, h.Form != nil, h.Body != ""} {
			if b {
				n++
			}
		}
		if n > 1 {
			v.add("%s: chỉ dùng một trong json, form, body", w)
		}
		tpl = append(tpl, h.Path, h.Query, h.Headers, h.JSON, h.Form, h.Body)
	case "postgres":
		p := s.Postgres
		c, ok := v.cfg.Postgres[p.Conn]
		known("postgres", p.Conn, ok)
		if (p.Query == "") == (p.Exec == "") {
			v.add("%s: cần đúng một trong query hoặc exec", w)
		}
		if ok && p.Exec != "" && !c.AllowWrite {
			v.add("%s: postgres %q không bật allow_write nên không dùng được exec", w, p.Conn)
		}
		if strings.Contains(p.Query+p.Exec, "{{") {
			v.add("%s: không nhúng {{ }} vào SQL, hãy dùng $1 và args", w)
		}
		tpl = append(tpl, p.Args)
	case "redis":
		_, ok := v.cfg.Redis[s.Redis.Conn]
		known("redis", s.Redis.Conn, ok)
		if (s.Redis.Key == "") == (len(s.Redis.Cmd) == 0) {
			v.add("%s: cần đúng một trong key hoặc cmd", w)
		}
		tpl = append(tpl, s.Redis.Key, s.Redis.Cmd)
	case "kafka":
		q := s.Kafka
		c, ok := v.cfg.Kafka[q.Conn]
		known("kafka", q.Conn, ok)
		if q.Topic == "" {
			v.add("%s: thiếu topic", w)
		}
		if (q.Produce == nil) == (q.Consume == nil) {
			v.add("%s: cần đúng một trong produce hoặc consume", w)
		}
		if ok && q.Produce != nil && !c.AllowWrite {
			v.add("%s: kafka %q không bật allow_write nên không produce được", w, q.Conn)
		}
		if q.Consume != nil && (s.Eventually != nil || s.Consistently != nil) {
			v.add("%s: kafka consume đã tự chờ, dùng within thay cho eventually", w)
		}
		if q.Produce != nil {
			tpl = append(tpl, q.Produce.Key, q.Produce.Headers, q.Produce.Value)
		}
		tpl = append(tpl, q.Topic)
	case "set":
		for n := range s.Set {
			if !reVar.MatchString(n) {
				v.add("%s: tên biến %q không hợp lệ", w, n)
			}
		}
		tpl = append(tpl, s.Set)
	case "call":
		if v.hasFunc != nil && !v.hasFunc(s.Call) {
			v.add("%s: hàm Go %q chưa đăng ký", w, s.Call)
		}
	case "use":
		f := v.suite.Flows[s.Use]
		if f == nil {
			v.add("%s: không có flow %q", w, s.Use)
			break
		}
		for n := range s.With {
			if _, ok := f.Params[n]; !ok {
				v.add("%s: flow %q không có tham số %q", w, s.Use, n)
			}
		}
		for n, d := range f.Params {
			if _, ok := s.With[n]; !ok && d == nil {
				v.add("%s: flow %q thiếu tham số bắt buộc %q", w, s.Use, n)
			}
		}
	case "parallel":
		v.steps(w+".parallel", s.Parallel)
	}
	if s.Eventually != nil && s.Consistently != nil {
		v.add("%s: chỉ dùng một trong eventually hoặc consistently", w)
	}
	if s.Repeat != nil && (s.Repeat.Times < 1 || s.Eventually != nil || s.Consistently != nil) {
		v.add("%s: repeat.times phải >= 1 và không đi cùng eventually/consistently", w)
	}
	if k[0] == "use" || k[0] == "parallel" {
		if s.Repeat != nil || s.Eventually != nil || s.Consistently != nil || s.Expect != nil {
			v.add("%s: %s không đi cùng repeat, eventually, consistently hay expect", w, k[0])
		}
	}
	for n := range s.Capture {
		if !reVar.MatchString(n) {
			v.add("%s: tên biến capture %q không hợp lệ", w, n)
		}
	}
	for _, c := range s.Expect {
		tpl = append(tpl, c.Want, c.Path)
	}
	tpl = append(tpl, s.With, s.If)
	for _, x := range tpl {
		if err := vars.CheckSyntax(x); err != nil {
			v.add("%s: %v", w, err)
		}
	}
}

func (v *validator) cycle(id string, stack []string) bool {
	if slices.Contains(stack, id) {
		return true
	}
	f := v.suite.Flows[id]
	if f == nil {
		return false
	}
	found := false
	Walk(f.Steps, func(s *Step) {
		if s.Use != "" && !found {
			found = v.cycle(s.Use, append(slices.Clone(stack), id))
		}
	})
	return found
}

// Walk visits steps depth first, including parallel children.
func Walk(steps []Step, fn func(*Step)) {
	for i := range steps {
		fn(&steps[i])
		Walk(steps[i].Parallel, fn)
	}
}

// Components lists the systems a scenario verifies, flows included. Setup and
// teardown are left out: cleaning a table is not coverage of it.
func (su *Suite) Components(s *Scenario) []string {
	set := map[string]bool{}
	var visit func([]Step)
	visit = func(st []Step) {
		Walk(st, func(x *Step) {
			if c := x.Component(); c != "" {
				set[c] = true
			}
			if f := su.Flows[x.Use]; x.Use != "" && f != nil {
				visit(f.Steps)
			}
		})
	}
	visit(s.Steps)
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// Topics lists the (conn, topic template) pairs a scenario consumes.
func (su *Suite) Topics(s *Scenario) [][2]string {
	set := map[[2]string]bool{}
	var visit func([]Step)
	visit = func(st []Step) {
		Walk(st, func(x *Step) {
			if x.Kafka != nil && x.Kafka.Consume != nil {
				set[[2]string{x.Kafka.Conn, x.Kafka.Topic}] = true
			}
			if f := su.Flows[x.Use]; x.Use != "" && f != nil {
				visit(f.Steps)
			}
		})
	}
	visit(s.Setup)
	visit(s.Steps)
	visit(s.Teardown)
	out := make([][2]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	return out
}

// Selection filters scenarios.
type Selection struct {
	IDs     []string `json:"ids"`
	Tags    []string `json:"tags"` // any of
	Exclude []string `json:"exclude"`
}

func (su *Suite) Select(q Selection) []*Scenario {
	var out []*Scenario
	for _, s := range su.Scenarios {
		has := func(tags []string) bool {
			return slices.ContainsFunc(tags, func(t string) bool { return slices.Contains(s.Tags, t) })
		}
		if len(q.IDs) > 0 && !slices.Contains(q.IDs, s.ID) || len(q.Tags) > 0 && !has(q.Tags) || has(q.Exclude) {
			continue
		}
		out = append(out, s)
	}
	return out
}
