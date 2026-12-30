// Package vars holds the scenario variable scope: path lookup and templating.
package vars

import (
	"strconv"
	"strings"
)

// Lookup resolves a dotted path inside a decoded JSON-like document.
//
//	body.items.0.sku   index
//	body.items[0].sku  index, bracket form
//	body.items.*.sku   every element, as a list
//	body.items.#       length
//	body.a\.b          a key that contains a dot
//
// Header maps are matched case-insensitively as a fallback.
func Lookup(doc any, path string) (any, bool) {
	if path == "" || path == "$" || path == "." {
		return doc, true
	}
	return walk(doc, split(path))
}

func split(path string) []string {
	var out []string
	var b strings.Builder
	flush := func() {
		if b.Len() > 0 {
			out = append(out, b.String())
			b.Reset()
		}
	}
	for i := 0; i < len(path); i++ {
		switch c := path[i]; {
		case c == '\\' && i+1 < len(path):
			i++
			b.WriteByte(path[i])
		case c == '.' || c == '[' || c == ']':
			flush()
		default:
			b.WriteByte(c)
		}
	}
	flush()
	return out
}

func walk(cur any, segs []string) (any, bool) {
	if len(segs) == 0 {
		return cur, true
	}
	s, rest := segs[0], segs[1:]
	switch v := cur.(type) {
	case map[string]any:
		if s == "#" {
			return len(v), true
		}
		if s == "*" {
			out := []any{}
			for _, e := range v {
				if r, ok := walk(e, rest); ok {
					out = append(out, r)
				}
			}
			return out, true
		}
		if e, ok := v[s]; ok {
			return walk(e, rest)
		}
		for k, e := range v {
			if strings.EqualFold(k, s) {
				return walk(e, rest)
			}
		}
		return nil, false
	case []any:
		if s == "#" {
			return len(v), true
		}
		if s == "*" {
			out := []any{}
			for _, e := range v {
				if r, ok := walk(e, rest); ok {
					out = append(out, r)
				}
			}
			return out, true
		}
		i, err := strconv.Atoi(s)
		if err != nil {
			return nil, false
		}
		if i < 0 {
			i += len(v)
		}
		if i < 0 || i >= len(v) {
			return nil, false
		}
		return walk(v[i], rest)
	}
	return nil, false
}
