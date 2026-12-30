package redact

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSessionLearnsSecrets(t *testing.T) {
	s := New([]string{"cccd"}, []string{"db-password"}).Session()
	s.Learn(map[string]any{"body": map[string]any{"token": "abcdef123456"}})
	b, _ := json.Marshal(s.Value(map[string]any{
		"key": "session:abcdef123456", "url": "postgres://u:db-password@h", "CCCD": "001", "Authorization": "Bearer abcdef123456",
		"token_ok": false, "list": []any{map[string]any{"password": "x"}}, "giu": "nguyen",
	}))
	for _, x := range []string{"abcdef123456", "db-password", `"001"`, `"x"`} {
		if strings.Contains(string(b), x) {
			t.Errorf("lộ %s trong %s", x, b)
		}
	}
	if !strings.Contains(string(b), "nguyen") || !strings.Contains(string(b), `"token_ok":false`) {
		t.Errorf("che quá tay: %s", b)
	}
}
