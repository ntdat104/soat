// Package store keeps finished runs as JSON files. No database to operate, and
// runs made by the CLI or copied from CI show up on the dashboard by themselves.
package store

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"soat/internal/report"
)

type Store struct {
	dir   string
	keep  int
	mu    sync.Mutex
	cache map[string]*report.Run // without steps
}

func New(dir string, keep int) *Store {
	return &Store{dir: filepath.Join(dir, "runs"), keep: keep, cache: map[string]*report.Run{}}
}

var reID = regexp.MustCompile(`^[0-9A-Za-z-]+$`)

func (s *Store) Save(r *report.Run) error {
	b, err := r.JSON(false)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	p := filepath.Join(s.dir, r.ID+".json")
	if err := os.WriteFile(p+".tmp", b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(p+".tmp", p); err != nil { // readers never see half a file
		return err
	}
	return s.prune()
}

func (s *Store) ids() []string {
	es, _ := os.ReadDir(s.dir)
	var out []string
	for _, e := range es {
		if n, ok := strings.CutSuffix(e.Name(), ".json"); ok && reID.MatchString(n) {
			out = append(out, n)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(out))) // ids start with a timestamp
	return out
}

func (s *Store) prune() error {
	ids := s.ids()
	var errs []error
	for i := s.keep; i < len(ids); i++ {
		errs = append(errs, os.Remove(filepath.Join(s.dir, ids[i]+".json")))
	}
	return errors.Join(errs...)
}

// Raw returns the stored file of a run, or nil if there is none.
func (s *Store) Raw(id string) []byte {
	if !reID.MatchString(id) {
		return nil
	}
	b, err := os.ReadFile(filepath.Join(s.dir, id+".json"))
	if err != nil {
		return nil
	}
	return b
}

func (s *Store) Load(id string) *report.Run {
	b := s.Raw(id)
	if b == nil {
		return nil
	}
	var r report.Run
	if json.Unmarshal(b, &r) != nil {
		return nil
	}
	return &r
}

// Recent returns up to n runs, newest first, without steps.
func (s *Store) Recent(n int) []*report.Run {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*report.Run{}
	for _, id := range s.ids() {
		if len(out) == n {
			break
		}
		r := s.cache[id]
		if r == nil {
			if r = s.Load(id); r == nil {
				continue
			}
			for _, x := range r.Scenarios {
				x.Steps = nil
			}
			s.cache[id] = r
		}
		out = append(out, r)
	}
	return out
}
