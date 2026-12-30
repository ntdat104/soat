package vars

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"os"
	"strings"
	"sync"
	"text/template"
	"time"
)

// Scope is a concurrency-safe set of scenario variables.
type Scope struct {
	mu   sync.RWMutex
	data map[string]any
}

func NewScope(layers ...map[string]any) *Scope {
	s := &Scope{data: map[string]any{}}
	for _, l := range layers {
		maps.Copy(s.data, l)
	}
	return s
}

func (s *Scope) Set(k string, v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[k] = v
}

// Snapshot returns a shallow copy, safe to read while other steps write.
func (s *Scope) Snapshot() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.data)
}

// With returns a child scope that has extra variables layered on top.
func (s *Scope) With(extra map[string]any) *Scope { return NewScope(s.Snapshot(), extra) }

// Render expands templates in v recursively. A string that is exactly one
// {{ action }} keeps the native type of its result, so numbers, booleans,
// objects and nulls survive the trip into a JSON body.
func (s *Scope) Render(v any) (any, error) { return render(v, s.Snapshot()) }

// String renders v and formats the result as text.
func (s *Scope) String(v string) (string, error) {
	r, err := s.Render(v)
	if err != nil {
		return "", err
	}
	return ToString(r), nil
}

func render(v any, data map[string]any) (any, error) {
	switch t := v.(type) {
	case string:
		return renderString(t, data)
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			rk, err := renderString(k, data)
			if err != nil {
				return nil, err
			}
			r, err := render(e, data)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", k, err)
			}
			out[ToString(rk)] = r
		}
		return out, nil
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			r, err := render(e, data)
			if err != nil {
				return nil, fmt.Errorf("[%d]: %w", i, err)
			}
			out[i] = r
		}
		return out, nil
	}
	return v, nil
}

func renderString(s string, data map[string]any) (any, error) {
	if !strings.Contains(s, "{{") {
		return s, nil
	}
	src := s
	trim := strings.TrimSpace(s)
	single := strings.HasPrefix(trim, "{{") && strings.HasSuffix(trim, "}}") && strings.Count(trim, "{{") == 1
	var kept any
	if single {
		inner := strings.TrimSuffix(strings.TrimPrefix(trim[2:len(trim)-2], "- "), " -")
		src = "{{ __keep (" + inner + ") }}"
	}
	fm := Funcs()
	fm["__keep"] = func(v any) string { kept = v; return "" }
	fm["get"] = func(path string) (any, error) {
		v, ok := Lookup(data, path)
		if !ok {
			return nil, fmt.Errorf("variable %q is not set", path)
		}
		return v, nil
	}
	t, err := template.New("v").Funcs(fm).Option("missingkey=error").Parse(src)
	if err != nil {
		return nil, fmt.Errorf("template %q: %w", s, err)
	}
	var b bytes.Buffer
	if err := t.Execute(&b, data); err != nil {
		return nil, fmt.Errorf("template %q: %w", s, err)
	}
	if single {
		return kept, nil
	}
	return b.String(), nil
}

// CheckSyntax parses every template in v without executing it.
func CheckSyntax(v any) error {
	switch t := v.(type) {
	case string:
		if !strings.Contains(t, "{{") {
			return nil
		}
		fm := Funcs()
		fm["get"] = func(string) any { return nil }
		if _, err := template.New("v").Funcs(fm).Parse(t); err != nil {
			return fmt.Errorf("template %q: %w", t, err)
		}
	case map[string]any:
		for k, e := range t {
			if err := CheckSyntax(e); err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
		}
	case []any:
		for _, e := range t {
			if err := CheckSyntax(e); err != nil {
				return err
			}
		}
	}
	return nil
}

const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

func randN(n int64) int64 {
	if n <= 0 {
		return 0
	}
	i, err := rand.Int(rand.Reader, big.NewInt(n))
	if err != nil {
		panic(err)
	}
	return i.Int64()
}

// UUID returns a random (v4) UUID.
func UUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func RandString(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[randN(int64(len(alphabet)))]
	}
	return string(b)
}

func num(v any) (float64, error) {
	var f float64
	if _, err := fmt.Sscan(ToString(v), &f); err != nil {
		return 0, fmt.Errorf("%v is not a number", v)
	}
	return f, nil
}

func arith(op func(a, b float64) float64) func(a, b any) (any, error) {
	return func(a, b any) (any, error) {
		x, err := num(a)
		if err != nil {
			return nil, err
		}
		y, err := num(b)
		if err != nil {
			return nil, err
		}
		r := op(x, y)
		if r == float64(int64(r)) {
			return int64(r), nil
		}
		return r, nil
	}
}

// Funcs lists the functions available inside {{ }}.
func Funcs() template.FuncMap {
	return template.FuncMap{
		"uuid":       UUID,
		"randString": RandString,
		"randInt":    func(lo, hi int) int64 { return int64(lo) + randN(int64(hi-lo+1)) },
		"repeat":     func(s string, n int) string { return strings.Repeat(s, n) },
		"now":        func() string { return time.Now().UTC().Format(time.RFC3339Nano) },
		"nowUnix":    func() int64 { return time.Now().Unix() },
		"nowAdd": func(d string) (string, error) {
			x, err := time.ParseDuration(d)
			return time.Now().UTC().Add(x).Format(time.RFC3339Nano), err
		},
		"env":    os.Getenv,
		"upper":  strings.ToUpper,
		"lower":  strings.ToLower,
		"add":    arith(func(a, b float64) float64 { return a + b }),
		"sub":    arith(func(a, b float64) float64 { return a - b }),
		"mul":    arith(func(a, b float64) float64 { return a * b }),
		"sha256": func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) },
		"hmac256": func(key, s string) string {
			m := hmac.New(sha256.New, []byte(key))
			m.Write([]byte(s))
			return hex.EncodeToString(m.Sum(nil))
		},
		"base64": func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) },
		"json": func(v any) (string, error) {
			b, err := json.Marshal(v)
			return string(b), err
		},
		"null": func() any { return nil },
	}
}

// ToString formats a value the way it should appear in a URL, key or message.
func ToString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case json.Number:
		return t.String()
	case map[string]any, []any:
		b, _ := json.Marshal(t)
		return string(b)
	case float64:
		b, _ := json.Marshal(t)
		return string(b)
	}
	return fmt.Sprint(v)
}

// DecodeJSON decodes without losing integer precision.
func DecodeJSON(b []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	if d.More() {
		return nil, fmt.Errorf("trailing data after JSON value")
	}
	return v, nil
}
