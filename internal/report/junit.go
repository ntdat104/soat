package report

import (
	"encoding/xml"
	"fmt"
	"strings"
)

type junitSuites struct {
	XMLName xml.Name     `xml:"testsuites"`
	Suites  []junitSuite `xml:"testsuite"`
}
type junitSuite struct {
	Name     string      `xml:"name,attr"`
	Tests    int         `xml:"tests,attr"`
	Failures int         `xml:"failures,attr"`
	Errors   int         `xml:"errors,attr"`
	Skipped  int         `xml:"skipped,attr"`
	Time     string      `xml:"time,attr"`
	Stamp    string      `xml:"timestamp,attr"`
	Cases    []junitCase `xml:"testcase"`
}
type junitCase struct {
	Name    string    `xml:"name,attr"`
	Class   string    `xml:"classname,attr"`
	Time    string    `xml:"time,attr"`
	Failure *junitMsg `xml:"failure,omitempty"`
	Error   *junitMsg `xml:"error,omitempty"`
	Skipped *junitMsg `xml:"skipped,omitempty"`
}
type junitMsg struct {
	Message string `xml:"message,attr"`
	Text    string `xml:",chardata"`
}

// JUnit renders a finished run for CI. Quarantined failures become skipped.
func JUnit(r *Run) ([]byte, error) {
	s := junitSuite{Name: "soat." + r.Env, Tests: len(r.Scenarios), Time: secs(r.DurationMS), Stamp: r.StartedAt.UTC().Format("2006-01-02T15:04:05")}
	for _, x := range r.Scenarios {
		n := x.Name
		if x.Case != "" {
			n += " [" + x.Case + "]"
		}
		c := junitCase{Name: n, Class: x.ID, Time: secs(x.DurationMS)}
		m := &junitMsg{Message: x.Message, Text: failText(x)}
		switch {
		case Bad(x.Status) && x.Quarantine != "":
			c.Skipped = &junitMsg{Message: "cách ly: " + x.Quarantine + "; " + x.Message}
			s.Skipped++
		case x.Status == Failed:
			c.Failure = m
			s.Failures++
		case x.Status == Error:
			c.Error = m
			s.Errors++
		case x.Status == Skipped:
			c.Skipped = &junitMsg{Message: x.Message}
			s.Skipped++
		}
		s.Cases = append(s.Cases, c)
	}
	b, err := xml.MarshalIndent(junitSuites{Suites: []junitSuite{s}}, "", "  ")
	return append([]byte(xml.Header), b...), err
}

func secs(ms float64) string { return fmt.Sprintf("%.3f", ms/1000) }

func failText(x *Scenario) string {
	var b strings.Builder
	fmt.Fprintf(&b, "file: %s\ntrace_id: %s\n", x.File, x.TraceID)
	for _, s := range x.Steps {
		if !Bad(s.Status) {
			continue
		}
		fmt.Fprintf(&b, "\n[%s] %s (%s)\n%s\n", s.Phase, s.Name, s.Component, s.Error)
		if s.Curl != "" {
			b.WriteString(s.Curl + "\n")
		}
	}
	return b.String()
}
