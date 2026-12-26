// Package unverifiable makes what was not checked visible. It lists every
// declared field that no check reads, and holds the one wording for each kind of
// unknown.
package unverifiable

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/contracts"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Entry is one row of contracts/coverage.json. A path that ends in .* stands
// for everything below it. A list adds nothing to a path.
type Entry struct {
	Kind   string       `json:"kind"`
	Path   string       `json:"path"`
	Probe  *string      `json:"probe"`
	Reason graph.Reason `json:"reason"`
}

var (
	coverage   = mustCoverage()
	vocabulary = mustVocabulary()
)

func mustCoverage() []Entry {
	var out []Entry
	if err := json.Unmarshal(contracts.Coverage, &out); err != nil {
		panic(err)
	}
	return out
}

type words struct {
	Reasons map[graph.Reason]string `json:"reasons"`
	Phrases map[string]string       `json:"phrases"`
}

func mustVocabulary() words {
	var w words
	if err := json.Unmarshal(contracts.Vocabulary, &w); err != nil {
		panic(err)
	}
	return w
}

// Coverage returns the rows of the coverage file.
func Coverage() []Entry { return slices.Clone(coverage) }

// Phrase returns the wording for an unknown Fact, with what was missing.
func Phrase(f graph.Fact) string {
	return fmt.Sprintf("%s (%s)", vocabulary.Reasons[f.Reason()], f.Missing())
}

// Say returns one of the fixed phrases, such as "age unknown".
func Say(phrase string) string { return vocabulary.Phrases[phrase] }

// covers reports whether an entry's path stands for a field's path.
func (e Entry) covers(path string) bool {
	if prefix, ok := strings.CutSuffix(e.Path, ".*"); ok {
		return path == prefix || strings.HasPrefix(path, prefix+".")
	}
	return path == e.Path
}

// Find returns the entry for a field, or false if the file does not know it.
func Find(kind, path string) (Entry, bool) {
	for _, e := range coverage {
		if e.Kind == kind && e.covers(path) {
			return e, true
		}
	}
	return Entry{}, false
}

// Fields returns the unverifiable entries of one declared resource: every field
// that has no probe, set or not, and every field that the coverage file does not
// know.
func Fields(s *snapshot.Snapshot, kind string, r snapshot.Resource) ([]finding.Finding, error) {
	l := finding.New(s)
	paths := leaves("spec", r.Spec)
	for _, e := range coverage {
		if e.Kind != kind || e.Probe != nil {
			continue
		}
		declared := finding.Absent(kind)
		if slices.ContainsFunc(paths, e.covers) {
			declared = finding.Known("set", kind)
		}
		missing := e.Path
		if e.Reason == graph.NotProbed {
			missing = "outside note 7.1"
		}
		l.Add(kind, r.Name, &r.Generation, e.Path, record.Application, declared, finding.Unknown(e.Reason, missing))
	}
	for _, p := range paths {
		if _, ok := Find(kind, p); !ok {
			l.Add(kind, r.Name, &r.Generation, p, record.Application, finding.Known("set", kind), finding.Unknown(graph.UnsupportedVersion, p))
		}
	}
	return l.Done()
}

// leaves returns the path of each value under a field, without duplicates.
func leaves(path string, v any) []string {
	var out []string
	add := func(paths []string) {
		for _, p := range paths {
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	switch v := v.(type) {
	case map[string]any:
		if len(v) == 0 && path != "spec" {
			return []string{path}
		}
		for k, x := range v {
			add(leaves(path+"."+k, x))
		}
	case []any:
		if len(v) == 0 {
			return []string{path}
		}
		for _, x := range v {
			add(leaves(path, x))
		}
	default:
		return []string{path}
	}
	slices.Sort(out)
	return out
}
