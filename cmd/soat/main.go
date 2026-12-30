// Command soat runs end-to-end scenarios and serves the dashboard.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"soat/internal/config"
	"soat/internal/custom"
	"soat/internal/driver"
	"soat/internal/engine"
	"soat/internal/report"
	"soat/internal/server"
	"soat/internal/spec"
	"soat/internal/store"
	"soat/web"
)

const usage = `soat - kiểm thử tự động API, PostgreSQL, Redis và Kafka

Cách dùng: soat <lệnh> [tuỳ chọn]

  serve      mở dashboard
  run        chạy kịch bản (dùng cho CI)
  validate   kiểm tra cú pháp kịch bản, không gọi hệ thống nào
  list       liệt kê kịch bản
  doctor     kiểm tra kết nối tới mọi thành phần

Mã thoát của run: 0 đạt, 1 có kịch bản sai kỳ vọng, 2 lỗi cấu hình hoặc hạ tầng.
Xem tuỳ chọn: soat <lệnh> -h
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code, err := dispatch(ctx, os.Args[1], os.Args[2:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "Lỗi:", err)
		code = 2
	}
	stop()
	os.Exit(code)
}

type list []string

func (l *list) String() string { return strings.Join(*l, ",") }
func (l *list) Set(s string) error {
	for _, x := range strings.Split(s, ",") {
		if x = strings.TrimSpace(x); x != "" {
			*l = append(*l, x)
		}
	}
	return nil
}

func hasFunc(n string) bool { return custom.Funcs[n] != nil }

func dispatch(ctx context.Context, cmd string, args []string) (int, error) {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	def := os.Getenv("SOAT_CONFIG")
	if def == "" {
		def = "config/local.yaml"
	}
	cfgPath := fs.String("config", def, "file môi trường (hoặc biến SOAT_CONFIG)")
	var ids, tags, exclude list
	if cmd == "run" || cmd == "list" {
		fs.Var(&ids, "id", "chỉ lấy các id này, cách nhau bằng dấu phẩy")
		fs.Var(&tags, "tags", "lấy kịch bản có ít nhất một tag")
		fs.Var(&exclude, "exclude", "bỏ kịch bản có tag")
	}
	var workers *int
	var failFast *bool
	var out *string
	if cmd == "run" {
		workers = fs.Int("workers", 0, "số kịch bản chạy song song (mặc định theo config)")
		failFast = fs.Bool("fail-fast", false, "dừng ngay khi có kịch bản hỏng")
		out = fs.String("out", "", "thư mục ghi junit.xml và report.html (mặc định: thư mục reports)")
	}
	addr := new(string)
	if cmd == "serve" {
		addr = fs.String("addr", "127.0.0.1:7788", "địa chỉ dashboard")
	}
	switch cmd {
	case "serve", "run", "validate", "list", "doctor":
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0, nil
	default:
		return 2, fmt.Errorf("không có lệnh %q\n\n%s", cmd, usage)
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 2, err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return 2, err
	}
	sel := spec.Selection{IDs: ids, Tags: tags, Exclude: exclude}

	if cmd == "doctor" {
		return doctor(ctx, cfg)
	}
	suite, err := spec.Load(cfg, hasFunc)
	if err != nil && cmd != "serve" { // the dashboard shows these errors itself
		return 2, fmt.Errorf("kịch bản chưa hợp lệ:\n%w", err)
	}
	switch cmd {
	case "validate":
		fmt.Printf("Hợp lệ: %d kịch bản, %d flow\n", len(suite.Scenarios), len(suite.Flows))
		return 0, nil
	case "list":
		for _, s := range suite.Select(sel) {
			fmt.Printf("%-28s %-9s %-3d case  [%s]  %s\n", s.ID, s.Severity, max(len(s.Cases), 1), strings.Join(s.Tags, " "), s.Name)
		}
		return 0, nil
	}
	cl, err := driver.Open(ctx, cfg)
	if err != nil {
		return 2, err
	}
	defer cl.Close()
	st := store.New(cfg.Paths.Reports, cfg.Run.KeepRuns)
	if cmd == "serve" {
		fmt.Printf("Dashboard: http://%s  (môi trường: %s)\n", *addr, cfg.Name)
		return 0, server.New(cfg, cl, custom.Funcs, st, os.Getenv("SOAT_TOKEN")).Serve(ctx, *addr)
	}

	e := engine.New(cfg, suite, cl, custom.Funcs)
	run, exec, err := e.Prepare(engine.Options{Selection: sel, Trigger: trigger(), FailFast: *failFast, Workers: *workers})
	if err != nil {
		return 2, err
	}
	byKey := map[string]*report.Scenario{}
	for _, s := range run.Scenarios {
		byKey[s.Key] = s
	}
	fmt.Printf("Lượt chạy %s trên %s: %d kịch bản\n\n", run.ID, cfg.Name, len(run.Scenarios))
	e.OnEvent = func(ev engine.Event) {
		if ev.Type != "scenario" || ev.Status == report.Running {
			return
		}
		run.Update(func() { printScenario(byKey[ev.Key]) })
	}
	exec(ctx)
	if err := st.Save(run); err != nil {
		return 2, err
	}
	dir := *out
	if dir == "" {
		dir = cfg.Paths.Reports
	}
	if err := writeReports(run, dir); err != nil {
		return 2, err
	}
	t := run.Totals
	fmt.Printf("\n%s  đạt %d, sai %d, lỗi %d, bỏ qua %d, chập chờn %d, cách ly %d  trong %.1fs\nBáo cáo: %s\n",
		strings.ToUpper(label(run.Status)), t["passed"], t["failed"], t["error"], t["skipped"], t["flaky"], t["quarantined"], run.DurationMS/1000,
		filepath.Join(dir, "report.html"))
	switch run.Status {
	case report.Passed:
		return 0, nil
	case report.Failed:
		return 1, nil
	}
	return 2, nil
}

func trigger() string {
	if os.Getenv("CI") != "" {
		return "ci"
	}
	return "cli"
}

func writeReports(run *report.Run, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	x, err := report.JUnit(run)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "junit.xml"), x, 0o644); err != nil {
		return err
	}
	j, err := run.JSON(false)
	if err != nil {
		return err
	}
	h, err := web.Static(j)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "report.html"), h, 0o644)
}

func label(s string) string {
	return map[string]string{"passed": "đạt", "failed": "sai", "error": "lỗi", "skipped": "bỏ qua", "running": "đang chạy", "pending": "chờ"}[s]
}

func printScenario(s *report.Scenario) {
	note := ""
	if s.Flaky {
		note = fmt.Sprintf("  (chập chờn: đạt ở lần %d)", s.Attempt)
	}
	if s.Quarantine != "" {
		note += "  (cách ly: " + s.Quarantine + ")"
	}
	fmt.Printf("  %-6s %-58s %7.0fms%s\n", label(s.Status), s.Key, s.DurationMS, note)
	if report.Bad(s.Status) {
		fmt.Printf("         %s\n", s.Message)
	}
}

func doctor(ctx context.Context, cfg *config.Config) (int, error) {
	cl, err := driver.Open(ctx, cfg)
	if err != nil {
		return 2, err
	}
	defer cl.Close()
	cx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	code := 0
	for _, h := range cl.Probe(cx) {
		state := map[string]string{"up": "OK", "degraded": "CẢNH BÁO", "down": "HỎNG"}[h.State]
		if h.State != "up" {
			code = 2
		}
		var d []string
		for _, kv := range h.Detail {
			d = append(d, fmt.Sprintf("%v=%v", kv[0], kv[1]))
		}
		fmt.Printf("%-9s %-22s %7.1fms  %s %s\n", state, h.ID, h.LatencyMS, strings.Join(d, "  "), h.Error)
	}
	return code, nil
}
