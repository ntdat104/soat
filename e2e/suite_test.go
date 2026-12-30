//go:build e2e

// Package e2e exposes every YAML scenario as a Go subtest, for IDEs and
// `go test -run`:
//
//	go test -tags e2e ./e2e -run 'TestSuite/order-happy-path' -v
package e2e

import (
	"context"
	"os"
	"testing"

	"soat/internal/config"
	"soat/internal/custom"
	"soat/internal/driver"
	"soat/internal/engine"
	"soat/internal/report"
	"soat/internal/spec"
)

func TestSuite(t *testing.T) {
	if err := os.Chdir(".."); err != nil {
		t.Fatal(err)
	}
	path := os.Getenv("SOAT_CONFIG")
	if path == "" {
		path = "config/local.yaml"
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	su, err := spec.Load(cfg, func(n string) bool { return custom.Funcs[n] != nil })
	if err != nil {
		t.Fatal(err)
	}
	cl, err := driver.Open(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	for _, s := range su.Scenarios {
		t.Run(s.ID, func(t *testing.T) {
			if s.Quarantine != "" {
				t.Skip("cách ly: " + s.Quarantine)
			}
			run, exec, err := engine.New(cfg, su, cl, custom.Funcs).Prepare(engine.Options{Selection: spec.Selection{IDs: []string{s.ID}}, Trigger: "go test"})
			if err != nil {
				t.Fatal(err)
			}
			exec(t.Context())
			for _, r := range run.Scenarios {
				if r.Status != report.Passed {
					t.Errorf("%s: %s: %s", r.Key, r.Status, r.Message)
				}
			}
		})
	}
}
