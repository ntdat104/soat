package assert

import (
	"encoding/json"
	"testing"

	"soat/internal/vars"
)

func TestOperators(t *testing.T) {
	doc, err := vars.DecodeJSON([]byte(`{"n":10,"big":9007199254740993,"s":"Xin chào","nil":null,"t":"2026-01-02T03:04:05Z",
		"l":[1,2,3],"dup":[1,1.0],"o":{"a":1,"b":{"c":2}},"id":"3f2b8c1e-1111-4222-8333-444455556666","items":[{"p":5},{"p":9}]}`))
	if err != nil {
		t.Fatal(err)
	}
	L := func(v ...any) []any { return v }
	M := func(k string, v any) map[string]any { return map[string]any{k: v} }
	for _, c := range []struct {
		path, op string
		want     any
		ok       bool
	}{
		{"n", "eq", 10.0, true}, {"n", "eq", "10", false}, {"n", "ne", 11, true},
		{"big", "eq", json.Number("9007199254740992"), false}, // float64 would say equal
		{"n", "between", L(1, 10), true}, {"n", "between", L(11, 12), false}, {"n", "approx", L(9.99, 0.02), true},
		{"n", "gt", 9, true}, {"n", "lt", 10, false}, {"nil", "gt", 1, false},
		{"s", "contains", "chào", true}, {"s", "len", 8, true}, {"s", "matches", "^Xin", true},
		{"nil", "eq", nil, true}, {"nil", "exists", true, true}, {"none", "exists", false, true}, {"none", "ne", 1, false},
		{"t", "gt", "2026-01-02T04:04:05+07:00", true}, {"t", "type", "datetime", true}, {"id", "type", "uuid", true},
		{"l", "contains", 2, true}, {"l", "unordered", L(3, 1, 2), true}, {"l", "sorted", "asc", true}, {"l", "sorted", "desc", false},
		{"dup", "unique", true, false}, {"l", "unique", true, true}, {"l.#", "eq", 3, true}, {"l.-1", "eq", 3, true},
		{"o", "like", M("b", M("c", 2)), true}, {"o", "like", M("b", M("c", 3)), false}, {"o", "eq", M("a", 1), false},
		{"items.*.p", "eq", L(5, 9), true}, {"items.*.p", "every", M("lt", 10), true}, {"items.*.p", "every", M("lt", 9), false},
		{"items[1].p", "eq", 9, true}, {"n", "in", L(1, 10), true}, {"n", "not_in", L(1, 10), false},
	} {
		if o := (&Evaluator{}).Eval(doc, Check{c.path, c.op, c.want}); o.OK != c.ok || (!o.OK && o.Message == "") {
			t.Errorf("%s %s %v: ok=%v, cần %v (%s)", c.path, c.op, c.want, o.OK, c.ok, o.Message)
		}
	}
}

func TestEveryOnEmptyListFails(t *testing.T) {
	if (&Evaluator{}).Eval(map[string]any{"l": []any{}}, Check{"l", "every", map[string]any{"gt": 0}}).OK {
		t.Fatal("danh sách rỗng không được coi là đạt")
	}
}
