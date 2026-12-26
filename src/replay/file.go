package replay

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay/detectability"
	"github.com/MannanSaood/voight/src/replay/invariants"
)

var (
	// ErrSecret means that something would put a credential into a file.
	ErrSecret = errors.New("looks like a credential")
	// ErrVersion means that a version is not known, so a run cannot be repeated.
	ErrVersion = errors.New("version not known")
)

// Versions is what a run used. Images are digests, by name.
type Versions struct {
	Kubernetes graph.Fact            `json:"kubernetes"`
	Strimzi    graph.Fact            `json:"strimzi"`
	Kafka      graph.Fact            `json:"kafka"`
	Images     map[string]graph.Fact `json:"images"`
}

var digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Check names every version that is not known.
func (v Versions) Check() error {
	var bad []string
	for _, x := range []struct {
		name string
		fact graph.Fact
	}{{"kubernetes", v.Kubernetes}, {"strimzi", v.Strimzi}, {"kafka", v.Kafka}} {
		if value, known := x.fact.Value(); !known || value == "latest" {
			bad = append(bad, x.name)
		}
	}
	if len(v.Images) == 0 {
		bad = append(bad, "images")
	}
	for _, name := range slices.Sorted(maps.Keys(v.Images)) {
		if value, _ := v.Images[name].Value(); !digest.MatchString(fmt.Sprint(value)) {
			bad = append(bad, "digest of image "+name)
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("%w: %s", ErrVersion, strings.Join(bad, ", "))
	}
	return nil
}

// Same says whether another run used the same versions. An image that the
// platform chose by a tag can change behind it, and then the run is another one.
func (v Versions) Same(got Versions) error {
	var bad []string
	differs := func(name string, a, b graph.Fact) {
		x, _ := a.Value()
		y, _ := b.Value()
		if x != y {
			bad = append(bad, fmt.Sprintf("%s was %v and is %v", name, x, y))
		}
	}
	differs("kubernetes", v.Kubernetes, got.Kubernetes)
	differs("strimzi", v.Strimzi, got.Strimzi)
	differs("kafka", v.Kafka, got.Kafka)
	for _, name := range slices.Sorted(maps.Keys(v.Images)) {
		differs("image "+name, v.Images[name], got.Images[name])
	}
	if len(bad) > 0 {
		return fmt.Errorf("%w: %s", ErrVersion, strings.Join(bad, ", "))
	}
	return nil
}

// Start is what a run was started with, beside its sequence and faults.
type Start struct {
	RunSeed   int64            `json:"run_seed"`
	Versions  Versions         `json:"versions"`
	Resources []map[string]any `json:"start"`
}

// File holds everything needed to repeat a run.
type File struct {
	Format int `json:"format"`
	Start
	MaxWaitSeconds int64       `json:"max_wait_seconds"`
	Operations     []Operation `json:"operations"`
	Faults         []Fault     `json:"faults"`
	Expected       []Outcome   `json:"expected"`
}

// Outcome is what a repeated run is compared by. Times and generated names are
// not part of it.
type Outcome struct {
	Invariant     string  `json:"invariant"`
	Result        string  `json:"result"`
	AtOperation   *string `json:"at_operation"`
	Key           *string `json:"key"`
	Detectability *string `json:"detectability"`
}

// Save makes a replay file from the output directory of a run.
func Save(dir string) ([]byte, error) {
	f := File{Format: 1, Faults: []Fault{}, Expected: []Outcome{}}
	read := func(name string) ([]byte, error) { return os.ReadFile(filepath.Join(dir, name)) }

	b, err := read("run.json")
	if err != nil {
		return nil, err
	}
	if err := contract.Decode("run.schema.json", b, &f.Start); err != nil {
		return nil, err
	}
	if b, err = read("sequence.json"); err != nil {
		return nil, err
	}
	s, err := ReadSequence(b)
	if err != nil {
		return nil, err
	}
	f.Operations, f.MaxWaitSeconds = s.Operations, s.MaxWaitSeconds
	if b, err = read("faults.json"); err != nil {
		return nil, err
	}
	if f.Faults, err = ReadFaults(b, s); err != nil {
		return nil, err
	}

	if b, err = read("invariants.json"); err != nil {
		return nil, err
	}
	var results []json.RawMessage
	if err := json.Unmarshal(b, &results); err != nil {
		return nil, err
	}
	if b, err = read("detectability.json"); err != nil {
		return nil, err
	}
	var seen struct{ Results []detectability.Result }
	if err := contract.Decode("detectability.schema.json", b, &seen); err != nil {
		return nil, err
	}
	next := 0 // the detectability results are in the order of the broken invariants
	for _, raw := range results {
		var r invariants.Result
		if err := contract.Decode("invariant-result.schema.json", raw, &r); err != nil {
			return nil, err
		}
		o := Outcome{Invariant: r.Name, Result: r.Result, AtOperation: r.AtOperation, Key: r.Key}
		if r.Result == invariants.Broken {
			if next >= len(seen.Results) {
				return nil, fmt.Errorf("%w: detectability.json has no result for %s", ErrInput, r.Name)
			}
			o.Detectability = &seen.Results[next].Result
			next++
		}
		f.Expected = append(f.Expected, o)
	}

	out, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return nil, err
	}
	if _, err := Read(out); err != nil { // a file that is saved can always be read
		return nil, err
	}
	return append(out, '\n'), nil
}

// Read reads a replay file. It refuses unknown types, and anything that looks
// like a credential.
func Read(data []byte) (File, error) {
	var f File
	if err := contract.Decode("replay.schema.json", data, &f); err != nil {
		return f, err
	}
	s := Sequence{MaxWaitSeconds: f.MaxWaitSeconds, Operations: f.Operations}
	if err := errors.Join(s.validate(), validateFaults(f.Faults, s)); err != nil {
		return f, err
	}
	var all any
	if err := json.Unmarshal(data, &all); err != nil {
		return f, err
	}
	return f, noSecret("", all)
}

var secretName = regexp.MustCompile(`(?i)(password|passwd|token|jaas\.config|private\.?key|client\.?secret|access\.?key)$`)

// noSecret allows a reference to a Secret, which is an object, but no text under
// a name that means a credential.
func noSecret(path string, v any) error {
	switch v := v.(type) {
	case map[string]any:
		for name, x := range v {
			text, isText := x.(string)
			if isText && text != "" && secretName.MatchString(name) {
				return fmt.Errorf("%w: %s.%s", ErrSecret, path, name)
			}
			if err := noSecret(path+"."+name, x); err != nil {
				return err
			}
		}
	case []any:
		for i, x := range v {
			if err := noSecret(fmt.Sprintf("%s[%d]", path, i), x); err != nil {
				return err
			}
		}
	case string:
		if strings.Contains(v, "-----BEGIN") {
			return fmt.Errorf("%w: %s", ErrSecret, path)
		}
	}
	return nil
}

// ReadStart reads the resources that a run begins with, and refuses the same
// things as Read.
func ReadStart(data []byte) ([]map[string]any, error) {
	var resources []any
	if err := json.Unmarshal(data, &resources); err != nil {
		return nil, err
	}
	unread := graph.Fact{}
	if f, err := graph.Unknown(graph.NotProbed, "version"); err != nil {
		return nil, err
	} else {
		unread = f
	}
	b, err := json.Marshal(map[string]any{"run_seed": 0, "start": resources,
		"versions": Versions{Kubernetes: unread, Strimzi: unread, Kafka: unread, Images: map[string]graph.Fact{}}})
	if err != nil {
		return nil, err
	}
	var s Start
	if err := contract.Decode("run.schema.json", b, &s); err != nil {
		return nil, err
	}
	return s.Resources, noSecret("start", resources)
}

// Reproduced says whether a repeated run gave the expected outcome. An outcome
// that was unknown the first time cannot be reproduced.
func Reproduced(expected, got []Outcome) bool {
	if len(expected) != len(got) {
		return false
	}
	same := func(a, b *string) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
	left := slices.Clone(got)
	for _, e := range expected {
		i := slices.IndexFunc(left, func(g Outcome) bool {
			return e.Invariant == g.Invariant && e.Result == g.Result && same(e.AtOperation, g.AtOperation) && same(e.Key, g.Key)
		})
		if i < 0 || e.Result == invariants.Unknown {
			return false
		}
		left = slices.Delete(left, i, i+1)
	}
	return true
}

// Count gives the line to print and the exit code for a number of repeated runs.
func Count(expected []Outcome, runs [][]Outcome) (string, int) {
	n := 0
	for _, got := range runs {
		if Reproduced(expected, got) {
			n++
		}
	}
	code := 0
	if n < len(runs) || n == 0 {
		code = 1
	}
	return fmt.Sprintf("reproduced %d of %d", n, len(runs)), code
}
