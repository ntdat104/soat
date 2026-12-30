package spec

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"soat/internal/config"
)

func TestValidateReportsMistakes(t *testing.T) {
	for name, c := range map[string]struct{ yaml, want string }{
		"trường lạ":        {"id: a\nstep: []", "step"},
		"toán tử sai":      {"id: a\nsteps: [{sleep: 1s, expect: {x: {gtt: 1}}}]", "gtt"},
		"service lạ":       {"id: a\nsteps: [{http: {service: ma}}]", `"ma" chưa khai báo`},
		"hai hành động":    {"id: a\nsteps: [{sleep: 1s, set: {a: 1}}]", "đúng một hành động"},
		"sql nhúng biến":   {"id: a\nsteps: [{postgres: {conn: db, query: \"select '{{ .x }}'\"}}]", "không nhúng"},
		"exec khi chỉ đọc": {"id: a\nsteps: [{postgres: {conn: db, exec: delete from t}}]", "allow_write"},
		"template hỏng":    {"id: a\nsteps: [{set: {a: '{{ .x '}}]", "template"},
		"flow lạ":          {"id: a\nsteps: [{use: ma}]", "không có flow"},
	} {
		d := t.TempDir()
		_ = os.WriteFile(filepath.Join(d, "a.yaml"), []byte(c.yaml), 0o644)
		cfg := &config.Config{Paths: config.Paths{Scenarios: d, Flows: filepath.Join(d, "none")},
			Postgres: map[string]config.Postgres{"db": {DSN: "x"}}}
		if _, err := Load(cfg, nil); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: nhận %v", name, err)
		}
	}
}
