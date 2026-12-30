package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"soat/internal/config"
	"soat/internal/driver"
	"soat/internal/store"
)

func TestGuard(t *testing.T) {
	st := store.New(t.TempDir(), 10)
	for name, c := range map[string]struct {
		token, method, path, host string
		hdr                       map[string]string
		code                      int
	}{
		"mở trang":             {"", "GET", "/", "127.0.0.1:7788", nil, 200},
		"dns rebinding":        {"", "GET", "/api/overview", "evil.example", nil, 403},
		"csrf":                 {"", "POST", "/api/runs", "localhost", nil, 403},
		"thiếu token":          {"bi-mat", "GET", "/api/overview", "localhost", nil, 401},
		"token sai":            {"bi-mat", "GET", "/api/overview", "localhost", map[string]string{"Authorization": "Bearer x"}, 401},
		"token đúng":           {"bi-mat", "GET", "/api/overview", "localhost", map[string]string{"Authorization": "Bearer bi-mat"}, 200},
		"đường dẫn vượt ngoài": {"", "GET", "/api/runs/..%2f..%2fetc/junit.xml", "localhost", nil, 404},
	} {
		s := New(&config.Config{Name: "t"}, &driver.Clients{}, nil, st, c.token)
		s.local = true
		r := httptest.NewRequest(c.method, c.path, strings.NewReader("{}"))
		r.Host = c.host
		for k, v := range c.hdr {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		s.guard(s.routes()).ServeHTTP(w, r)
		if w.Code != c.code {
			t.Errorf("%s: nhận %d, cần %d", name, w.Code, c.code)
		}
	}
	if err := New(&config.Config{}, &driver.Clients{}, nil, st, "").Serve(t.Context(), "0.0.0.0:0"); err == nil || err == http.ErrServerClosed {
		t.Error("mở ra mạng ngoài mà không có token phải bị từ chối")
	}
}
