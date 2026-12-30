// Package report defines run results and renders them for people and CI.
package report

import (
	"encoding/json"
	"slices"
	"sync"
	"time"

	"soat/internal/assert"
)

// Statuses. Failed means the system answered but broke an expectation; Error
// means the check itself could not be carried out (dependency down, bad query).
const (
	Pending = "pending"
	Running = "running"
	Passed  = "passed"
	Failed  = "failed"
	Error   = "error"
	Skipped = "skipped"
)

type Run struct {
	ID         string         `json:"id"`
	Env        string         `json:"env"`
	Status     string         `json:"status"`
	Trigger    string         `json:"trigger"`
	Commit     string         `json:"commit,omitempty"`
	Filter     string         `json:"filter,omitempty"`
	StartedAt  time.Time      `json:"started_at"`
	DurationMS float64        `json:"duration_ms"`
	Totals     map[string]int `json:"totals"`
	Scenarios  []*Scenario    `json:"scenarios"`

	mu sync.Mutex
}

type Scenario struct {
	Key         string    `json:"key"`
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Case        string    `json:"case,omitempty"`
	Description string    `json:"description,omitempty"`
	File        string    `json:"file"`
	Tags        []string  `json:"tags"`
	Owner       string    `json:"owner,omitempty"`
	Severity    string    `json:"severity"`
	Quarantine  string    `json:"quarantine,omitempty"`
	Components  []string  `json:"components"`
	Status      string    `json:"status"`
	Message     string    `json:"message,omitempty"`
	Attempt     int       `json:"attempt"`
	Flaky       bool      `json:"flaky,omitempty"`
	Prior       []string  `json:"prior,omitempty"`
	TraceID     string    `json:"trace_id,omitempty"`
	StartedAt   time.Time `json:"started_at"`
	DurationMS  float64   `json:"duration_ms"`
	Steps       []*Step   `json:"steps,omitempty"`
}

type Step struct {
	Index      int              `json:"index"`
	Depth      int              `json:"depth"`
	Phase      string           `json:"phase"`
	ID         string           `json:"id,omitempty"`
	Name       string           `json:"name"`
	Kind       string           `json:"kind"`
	Component  string           `json:"component,omitempty"`
	Status     string           `json:"status"`
	StartMS    float64          `json:"start_ms"`
	DurationMS float64          `json:"duration_ms"`
	Polls      int              `json:"polls,omitempty"`
	Checks     []assert.Outcome `json:"checks,omitempty"`
	Captured   map[string]any   `json:"captured,omitempty"`
	Error      string           `json:"error,omitempty"`
	Request    any              `json:"request,omitempty"`
	Response   any              `json:"response,omitempty"`
	Curl       string           `json:"curl,omitempty"`
}

// Update mutates the run under its lock.
func (r *Run) Update(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn()
}

// Tally recomputes totals. Call inside Update.
func (r *Run) Tally() {
	t := map[string]int{"total": len(r.Scenarios)}
	for _, s := range r.Scenarios {
		t[s.Status]++
		if s.Flaky {
			t["flaky"]++
		}
		if s.Quarantine != "" && Bad(s.Status) {
			t["quarantined"]++
		}
	}
	r.Totals = t
}

// Verdict is the gate: quarantined scenarios are shown but do not count.
func (r *Run) Verdict() string {
	v := Passed
	for _, s := range r.Scenarios {
		if s.Quarantine != "" {
			continue
		}
		switch s.Status {
		case Failed:
			return Failed
		case Error, Skipped, Pending, Running:
			v = Error
		}
	}
	return v
}

func Bad(status string) bool { return status == Failed || status == Error }

// JSON serialises a consistent copy; lite drops the steps.
func (r *Run) JSON(lite bool) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !lite {
		return json.Marshal(r)
	}
	c := struct {
		*Run
		Scenarios []Scenario `json:"scenarios"`
	}{Run: r}
	c.Scenarios = make([]Scenario, len(r.Scenarios))
	for i, s := range r.Scenarios {
		c.Scenarios[i] = *s
		c.Scenarios[i].Steps = nil
	}
	return json.Marshal(c)
}

// ScenarioJSON serialises one scenario with all evidence.
func (r *Run) ScenarioJSON(key string) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	i := slices.IndexFunc(r.Scenarios, func(s *Scenario) bool { return s.Key == key })
	if i < 0 {
		return nil, nil
	}
	return json.Marshal(r.Scenarios[i])
}
