package vars

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestRenderKeepsTypes(t *testing.T) {
	s := NewScope(map[string]any{"n": json.Number("12345678901234567"), "o": map[string]any{"a": true}, "nil": nil, "neg": 3})
	for in, want := range map[string]any{
		"{{ .n }}": json.Number("12345678901234567"), "id-{{ .n }}": "id-12345678901234567", "{{ .o }}": map[string]any{"a": true},
		"{{ .nil }}": nil, "{{ mul 3 1.5 }}": 4.5, "{{ add .neg 1 }}": int64(4), "{{ -5 }}": -5, "{{- .neg -}}": 3, "thường": "thường",
		"{{ get \"o.a\" }}": true, "k:{ {{- .neg -}} }": "k:{3}",
	} {
		got, err := s.Render(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s = %#v (%v), cần %#v", in, got, err, want)
		}
	}
	if _, err := s.Render("{{ .khongco }}"); err == nil {
		t.Error("biến chưa đặt phải báo lỗi")
	}
}
