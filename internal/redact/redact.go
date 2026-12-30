// Package redact masks secrets before evidence is stored or displayed.
package redact

import (
	"regexp"
	"slices"
	"strings"
	"sync"
)

const Mask = "***"

type Redactor struct {
	keys   *regexp.Regexp
	values []string
}

// New masks any field whose name matches the built-in list or keys, and any
// occurrence of the given literal secret values.
func New(keys, values []string) *Redactor {
	p := `authorization|cookie|passw(or)?d|secret|token|api[-_]?key|private[-_]?key|cvv|card[-_]?number`
	for _, k := range keys {
		p += "|" + regexp.QuoteMeta(k)
	}
	r := &Redactor{keys: regexp.MustCompile("(?i)(" + p + ")")}
	for _, v := range values {
		if len(v) >= 6 { // shorter values would mangle ordinary text
			r.values = append(r.values, v)
		}
	}
	return r
}

func (r *Redactor) String(s string) string {
	for _, v := range r.values {
		s = strings.ReplaceAll(s, v, Mask)
	}
	return s
}

// Value returns a masked deep copy.
func (r *Redactor) Value(v any) any {
	switch t := v.(type) {
	case string:
		return r.String(t)
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			if r.Sensitive(k) && scalar(e) {
				out[k] = Mask
			} else {
				out[k] = r.Value(e)
			}
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = r.Value(e)
		}
		return out
	}
	return v
}

// Sensitive reports whether a field name should be masked.
func (r *Redactor) Sensitive(key string) bool { return r.keys.MatchString(key) }

func scalar(v any) bool {
	switch t := v.(type) {
	case map[string]any, []any, bool, nil:
		return false
	case string:
		return t != ""
	}
	return true
}

// Session masks one scenario. It also learns: once a secret has been seen in a
// sensitive field (a login token, say), its value is masked everywhere after
// that, including URLs, Redis keys and failure messages.
type Session struct {
	r    *Redactor
	mu   sync.Mutex
	seen []string
}

func (r *Redactor) Session() *Session { return &Session{r: r} }

func (s *Session) learn(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			if x, ok := e.(string); ok && s.r.Sensitive(k) {
				x = strings.TrimPrefix(x, "Bearer ")
				if len(x) >= 6 && !slices.Contains(s.seen, x) {
					s.seen = append(s.seen, x)
				}
				continue
			}
			s.learn(e)
		}
	case []any:
		for _, e := range t {
			s.learn(e)
		}
	}
}

// Learn records secrets in v without producing output.
func (s *Session) Learn(v any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.learn(v)
}

func (s *Session) String(x string) string { return s.with().String(x) }
func (s *Session) Value(v any) any        { return s.with().Value(v) }

func (s *Session) with() *Redactor {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &Redactor{keys: s.r.keys, values: append(slices.Clone(s.r.values), s.seen...)}
}
