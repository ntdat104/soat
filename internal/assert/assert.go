// Package assert evaluates declarative checks against a step result.
package assert

import (
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"soat/internal/vars"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Check is one operator applied to one path.
type Check struct {
	Path string `json:"path"`
	Op   string `json:"op"`
	Want any    `json:"want"`
}

// Outcome is the evaluated check, kept as evidence.
type Outcome struct {
	Check
	Got     any    `json:"got"`
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

var opHelp = map[string]string{
	"eq": "bằng (số so theo giá trị, 10 = 10.0)", "ne": "khác", "gt": ">", "gte": ">=", "lt": "<", "lte": "<=",
	"between": "[min, max]", "approx": "[giá trị, sai số]", "contains": "chuỗi con hoặc phần tử", "not_contains": "không chứa",
	"matches": "regex", "in": "thuộc danh sách", "not_in": "không thuộc danh sách", "exists": "true/false", "empty": "true/false",
	"len": "độ dài", "type": "string|number|integer|bool|object|array|null|uuid|datetime|email", "like": "object con khớp một phần",
	"unordered": "cùng phần tử, khác thứ tự", "schema": "file JSON Schema", "unique": "danh sách không trùng", "sorted": "asc|desc",
	"every": "mọi phần tử thoả {op: giá trị}",
}

// KnownOp reports whether op exists.
func KnownOp(op string) bool { _, ok := opHelp[op]; return ok }

// Ops returns all operator names, sorted.
func Ops() []string {
	out := make([]string, 0, len(opHelp))
	for k := range opHelp {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Evaluator carries the settings checks need (where schemas live).
type Evaluator struct {
	SchemaDir string
	mu        sync.Mutex
	cache     map[string]*jsonschema.Schema
}

// Eval runs a single check against doc.
func (e *Evaluator) Eval(doc any, c Check) Outcome {
	got, found := vars.Lookup(doc, c.Path)
	o := Outcome{Check: c, Got: got}
	if !found && c.Op != "exists" {
		o.Message = fmt.Sprintf("không tìm thấy %q trong kết quả", c.Path)
		return o
	}
	if c.Op == "exists" {
		want, _ := c.Want.(bool)
		o.OK, o.Got = found == want, found
	} else {
		ok, err := e.apply(c.Op, got, c.Want)
		o.OK = ok
		if err != nil {
			o.OK, o.Message = false, c.Path+": "+err.Error()
			return o
		}
	}
	if !o.OK && o.Message == "" {
		o.Message = fmt.Sprintf("%s: cần %s %s, nhận %s", c.Path, c.Op, show(c.Want), show(o.Got))
	}
	return o
}

func (e *Evaluator) apply(op string, got, want any) (bool, error) {
	switch op {
	case "eq":
		return Equal(got, want), nil
	case "ne":
		return !Equal(got, want), nil
	case "gt", "gte", "lt", "lte":
		c, err := compare(got, want)
		if err != nil {
			return false, err
		}
		return map[string]bool{"gt": c > 0, "gte": c >= 0, "lt": c < 0, "lte": c <= 0}[op], nil
	case "between":
		b, ok := want.([]any)
		if !ok || len(b) != 2 {
			return false, fmt.Errorf("between cần [min, max]")
		}
		lo, err := compare(got, b[0])
		if err != nil {
			return false, err
		}
		hi, err := compare(got, b[1])
		return lo >= 0 && hi <= 0, err
	case "approx":
		b, ok := want.([]any)
		if !ok || len(b) != 2 {
			return false, fmt.Errorf("approx cần [giá trị, sai số]")
		}
		g, w, t := rat(got), rat(b[0]), rat(b[1])
		if g == nil || w == nil || t == nil {
			return false, fmt.Errorf("approx chỉ dùng cho số, nhận %s", show(got))
		}
		d := new(big.Rat).Sub(g, w)
		return d.Abs(d).Cmp(t) <= 0, nil
	case "contains", "not_contains":
		ok, err := contains(got, want)
		if err != nil {
			return false, err
		}
		return ok == (op == "contains"), nil
	case "matches":
		re, err := regexp.Compile(vars.ToString(want))
		if err != nil {
			return false, err
		}
		return re.MatchString(vars.ToString(got)), nil
	case "in", "not_in":
		l, ok := want.([]any)
		if !ok {
			return false, fmt.Errorf("%s cần một danh sách", op)
		}
		hit := false
		for _, x := range l {
			hit = hit || Equal(got, x)
		}
		return hit == (op == "in"), nil
	case "empty":
		w, _ := want.(bool)
		n, err := length(got)
		if got == nil {
			n, err = 0, nil
		}
		return (n == 0) == w, err
	case "len":
		n, err := length(got)
		if err != nil {
			return false, err
		}
		return Equal(n, want), nil
	case "type":
		return isType(got, vars.ToString(want))
	case "like":
		if p := like(got, want, ""); p != "" {
			return false, fmt.Errorf("%s", p)
		}
		return true, nil
	case "unordered":
		return unordered(got, want)
	case "unique":
		w, _ := want.(bool)
		l, ok := got.([]any)
		if !ok {
			return false, fmt.Errorf("unique cần danh sách, nhận %s", show(got))
		}
		seen := map[string]bool{}
		for _, x := range l {
			seen[canon(x)] = true
		}
		return (len(seen) == len(l)) == w, nil
	case "sorted":
		return sorted(got, vars.ToString(want))
	case "every":
		l, ok := got.([]any)
		m, ok2 := want.(map[string]any)
		if !ok || !ok2 {
			return false, fmt.Errorf("every cần danh sách và {op: giá trị}")
		}
		if len(l) == 0 {
			return false, fmt.Errorf("every: danh sách rỗng")
		}
		for i, x := range l {
			for k, w := range m {
				ok, err := e.apply(k, x, w)
				if err != nil || !ok {
					return false, fmt.Errorf("phần tử %d: cần %s %s, nhận %s", i, k, show(w), show(x))
				}
			}
		}
		return true, nil
	case "schema":
		return e.schema(got, vars.ToString(want))
	}
	return false, fmt.Errorf("toán tử không hợp lệ %q", op)
}

func (e *Evaluator) schema(got any, name string) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.cache[name]
	if s == nil {
		p := filepath.Join(e.SchemaDir, filepath.Clean("/"+name))
		f, err := os.Open(p)
		if err != nil {
			return false, fmt.Errorf("không mở được schema: %w", err)
		}
		defer f.Close()
		doc, err := jsonschema.UnmarshalJSON(f)
		if err != nil {
			return false, err
		}
		c := jsonschema.NewCompiler()
		c.AssertFormat()
		if err := c.AddResource(p, doc); err != nil {
			return false, err
		}
		if s, err = c.Compile(p); err != nil {
			return false, err
		}
		if e.cache == nil {
			e.cache = map[string]*jsonschema.Schema{}
		}
		e.cache[name] = s
	}
	// Normalise Go ints and friends into JSON types first.
	b, err := json.Marshal(got)
	if err != nil {
		return false, err
	}
	doc, err := vars.DecodeJSON(b)
	if err != nil {
		return false, err
	}
	if err := s.Validate(doc); err != nil {
		return false, fmt.Errorf("sai schema %s: %s", name, strings.ReplaceAll(err.Error(), "\n", "; "))
	}
	return true, nil
}

func rat(v any) *big.Rat {
	switch v.(type) {
	case json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		s := vars.ToString(v)
		// Reject absurd exponents: Rat would allocate the full expansion.
		if i := strings.IndexAny(s, "eE"); i >= 0 && len(s)-i > 5 {
			return nil
		}
		if r, ok := new(big.Rat).SetString(s); ok {
			return r
		}
	}
	return nil
}

// Equal compares deeply; numbers compare by value regardless of Go type.
func Equal(a, b any) bool {
	if x, y := rat(a), rat(b); x != nil && y != nil {
		return x.Cmp(y) == 0
	}
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			w, ok := y[k]
			if !ok || !Equal(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !Equal(x[i], y[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}

func compare(a, b any) (int, error) {
	if x, y := rat(a), rat(b); x != nil && y != nil {
		return x.Cmp(y), nil
	}
	x, ok1 := a.(string)
	y, ok2 := b.(string)
	if ok1 && ok2 {
		t1, e1 := time.Parse(time.RFC3339Nano, x)
		t2, e2 := time.Parse(time.RFC3339Nano, y)
		if e1 == nil && e2 == nil {
			return t1.Compare(t2), nil
		}
		return strings.Compare(x, y), nil
	}
	return 0, fmt.Errorf("không so sánh được %s với %s", show(a), show(b))
}

func contains(got, want any) (bool, error) {
	switch g := got.(type) {
	case string:
		return strings.Contains(g, vars.ToString(want)), nil
	case []any:
		for _, x := range g {
			if Equal(x, want) {
				return true, nil
			}
		}
		return false, nil
	case map[string]any:
		_, ok := g[vars.ToString(want)]
		return ok, nil
	}
	return false, fmt.Errorf("contains không dùng được với %s", show(got))
}

func length(v any) (int, error) {
	switch t := v.(type) {
	case string:
		return len([]rune(t)), nil
	case []any:
		return len(t), nil
	case map[string]any:
		return len(t), nil
	}
	return 0, fmt.Errorf("%s không có độ dài", show(v))
}

var (
	reUUID  = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	reEmail = regexp.MustCompile(`^[^@\s]+@[^@\s]+\.[^@\s]+$`)
)

func isType(v any, t string) (bool, error) {
	s, isStr := v.(string)
	switch t {
	case "string":
		return isStr, nil
	case "number":
		return rat(v) != nil, nil
	case "integer":
		r := rat(v)
		return r != nil && r.IsInt(), nil
	case "bool":
		_, ok := v.(bool)
		return ok, nil
	case "object":
		_, ok := v.(map[string]any)
		return ok, nil
	case "array":
		_, ok := v.([]any)
		return ok, nil
	case "null":
		return v == nil, nil
	case "uuid":
		return isStr && reUUID.MatchString(s), nil
	case "email":
		return isStr && reEmail.MatchString(s), nil
	case "datetime":
		_, err := time.Parse(time.RFC3339Nano, s)
		return isStr && err == nil, nil
	}
	return false, fmt.Errorf("type %q không hợp lệ", t)
}

// like returns "" when want is a subset of got, otherwise where it differs.
func like(got, want any, at string) string {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			return fmt.Sprintf("%s: cần object, nhận %s", orRoot(at), show(got))
		}
		keys := make([]string, 0, len(w))
		for k := range w {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v, ok := g[k]
			if !ok {
				return fmt.Sprintf("%s: thiếu trường", orRoot(at+"."+k))
			}
			if p := like(v, w[k], at+"."+k); p != "" {
				return p
			}
		}
		return ""
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return fmt.Sprintf("%s: cần %d phần tử, nhận %s", orRoot(at), len(w), show(got))
		}
		for i := range w {
			if p := like(g[i], w[i], fmt.Sprintf("%s.%d", at, i)); p != "" {
				return p
			}
		}
		return ""
	}
	if !Equal(got, want) {
		return fmt.Sprintf("%s: cần %s, nhận %s", orRoot(at), show(want), show(got))
	}
	return ""
}

func orRoot(s string) string {
	if s == "" {
		return "$"
	}
	return strings.TrimPrefix(s, ".")
}

func unordered(got, want any) (bool, error) {
	g, ok1 := got.([]any)
	w, ok2 := want.([]any)
	if !ok1 || !ok2 {
		return false, fmt.Errorf("unordered cần hai danh sách")
	}
	if len(g) != len(w) {
		return false, nil
	}
	used := make([]bool, len(g))
next:
	for _, x := range w {
		for i, y := range g {
			if !used[i] && Equal(x, y) {
				used[i] = true
				continue next
			}
		}
		return false, nil
	}
	return true, nil
}

func sorted(got any, dir string) (bool, error) {
	l, ok := got.([]any)
	if !ok {
		return false, fmt.Errorf("sorted cần danh sách")
	}
	if dir != "asc" && dir != "desc" {
		return false, fmt.Errorf("sorted cần asc hoặc desc")
	}
	for i := 1; i < len(l); i++ {
		c, err := compare(l[i-1], l[i])
		if err != nil {
			return false, err
		}
		if (dir == "asc" && c > 0) || (dir == "desc" && c < 0) {
			return false, nil
		}
	}
	return true, nil
}

func canon(v any) string {
	if r := rat(v); r != nil {
		return "n:" + r.RatString()
	}
	b, _ := json.Marshal(v)
	return string(b)
}

func show(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	if r := []rune(string(b)); len(r) > 200 {
		return string(r[:200]) + "…"
	}
	return string(b)
}
