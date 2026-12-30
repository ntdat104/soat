package driver

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"soat/internal/config"
	"soat/internal/vars"
)

const maxBody = 10 << 20

type HTTP struct {
	cfg              config.Service
	follow, noFollow *http.Client
}

func newHTTP(s config.Service) *HTTP {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	if s.Insecure {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // opt-in, for self-signed test environments
	}
	return &HTTP{
		cfg:    s,
		follow: &http.Client{Transport: tr},
		noFollow: &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
}

// HTTPRequest is a fully rendered request.
type HTTPRequest struct {
	Method, Path string
	Query        map[string]any
	Headers      map[string]any
	JSON         any
	HasJSON      bool
	Form         map[string]any
	Body         string
	NoFollow     bool
}

// Do sends the request. The returned request document is ready for evidence.
func (h *HTTP) Do(ctx context.Context, r HTTPRequest) (req Doc, res Doc, err error) {
	u, err := url.Parse(strings.TrimRight(h.cfg.BaseURL, "/") + "/" + strings.TrimLeft(r.Path, "/"))
	if err != nil {
		return nil, nil, err
	}
	q := u.Query()
	for k, v := range r.Query {
		if l, ok := v.([]any); ok {
			for _, x := range l {
				q.Add(k, vars.ToString(x))
			}
			continue
		}
		q.Set(k, vars.ToString(v))
	}
	u.RawQuery = q.Encode()

	var body []byte
	hd := http.Header{}
	switch {
	case r.HasJSON:
		if body, err = json.Marshal(r.JSON); err != nil {
			return nil, nil, err
		}
		hd.Set("Content-Type", "application/json")
	case r.Form != nil:
		f := url.Values{}
		for k, v := range r.Form {
			f.Set(k, vars.ToString(v))
		}
		body = []byte(f.Encode())
		hd.Set("Content-Type", "application/x-www-form-urlencoded")
	case r.Body != "":
		body = []byte(r.Body)
	}
	for k, v := range h.cfg.Headers {
		hd.Set(k, v)
	}
	for k, v := range r.Headers {
		if v == nil {
			hd.Del(k) // `Authorization: null` removes a default header
			continue
		}
		hd.Set(k, vars.ToString(v))
	}
	req = Doc{"method": r.Method, "url": u.String(), "headers": flat(hd)}
	if len(body) > 0 {
		req["body"] = parseBody(body)
	}
	ctx, cancel := context.WithTimeout(ctx, h.cfg.Timeout.Or(10*time.Second))
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, r.Method, u.String(), bytes.NewReader(body))
	if err != nil {
		return req, nil, err
	}
	hr.Header = hd
	if v := hd.Get("Host"); v != "" {
		hr.Host = v
	}
	c := h.follow
	if r.NoFollow {
		c = h.noFollow
	}
	t := time.Now()
	resp, err := c.Do(hr)
	if err != nil {
		return req, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return req, nil, err
	}
	if len(b) > maxBody {
		return req, nil, fmt.Errorf("response lớn hơn %d MB", maxBody>>20)
	}
	return req, Doc{
		"status": resp.StatusCode, "headers": flat(resp.Header), "body": parseBody(b),
		"size": len(b), "duration_ms": ms(time.Since(t)),
	}, nil
}

func (h *HTTP) probe(ctx context.Context) ([][2]any, string, error) {
	p := h.cfg.Health
	if p == "" {
		p = "/"
	}
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(h.cfg.BaseURL, "/")+p, nil)
	if err != nil {
		return nil, "", err
	}
	r, err := h.follow.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer r.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
	d := [][2]any{{"Địa chỉ", h.cfg.BaseURL}, {"Health", p}, {"HTTP", r.StatusCode}}
	if r.StatusCode >= 500 || (h.cfg.Health != "" && r.StatusCode >= 400) {
		return d, fmt.Sprintf("health trả về %d", r.StatusCode), nil
	}
	return d, "", nil
}

func flat(h http.Header) Doc {
	d := Doc{}
	for k, v := range h {
		d[strings.ToLower(k)] = strings.Join(v, ", ")
	}
	return d
}

func parseBody(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	if v, err := vars.DecodeJSON(b); err == nil {
		return v
	}
	return string(b)
}

// Curl renders a request document as a copy-paste command.
func Curl(req Doc) string {
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }
	var b strings.Builder
	fmt.Fprintf(&b, "curl -i -X %v %s", req["method"], quote(vars.ToString(req["url"])))
	hd, _ := req["headers"].(Doc)
	keys := make([]string, 0, len(hd))
	for k := range hd {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, " \\\n  -H %s", quote(k+": "+vars.ToString(hd[k])))
	}
	if v, ok := req["body"]; ok {
		fmt.Fprintf(&b, " \\\n  --data-raw %s", quote(vars.ToString(v)))
	}
	return b.String()
}
