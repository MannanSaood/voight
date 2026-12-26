// Package p5f03 holds the acceptance cases for P5-F03.
package p5f03

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/MannanSaood/voight/contracts"
	"github.com/MannanSaood/voight/src/adapters/second"
	"github.com/MannanSaood/voight/src/conformance"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	// On what was read from a live Strimzi cluster and a live Juju controller. The
	// two do not pass until two people have read the table of meanings and signed
	// it in design/conformance-result.md.
	t.Run("strimzi-conforms", func(t *testing.T) { conforms(t, strimzi(t, "healthy"), strimzi(t, "seeds/seed-1")) })
	t.Run("second-engine-conforms", func(t *testing.T) { conforms(t, juju(t, "healthy"), juju(t, "seeded")) })

	t.Run("extra-type-fails", func(t *testing.T) {
		in := sample.Output(t, fixture.Healthy())
		in.Graph = bytes.Replace(in.Graph, []byte(`"type": "instance"`), []byte(`"type": "charm"`), 1)
		only(t, in, "types-known")
	})

	t.Run("bare-value-fails", func(t *testing.T) {
		in := sample.Output(t, fixture.Healthy())
		in.Graph = sample.Edit(t, in.Graph, func(facts map[string]any) { facts["kafka-version"] = "4.4.0" })
		only(t, in, "facts-wrapped")
	})

	t.Run("changed-contract-fails", func(t *testing.T) {
		in := sample.Output(t, fixture.Healthy())
		changed := fstest.MapFS{}
		for name := range conformance.Frozen {
			b, err := fs.ReadFile(contracts.Files, name)
			if err != nil {
				t.Fatal(err)
			}
			changed[name] = &fstest.MapFile{Data: b}
		}
		in.Contracts = changed
		only(t, in, "")
		changed["graph.schema.json"].Data = bytes.Replace(changed["graph.schema.json"].Data, []byte(`"principal"`), []byte(`"principal", "charm"`), 1)
		only(t, in, "contracts-unchanged")
	})

	t.Run("healthy-both-zero-divergence", func(t *testing.T) {
		for name, in := range map[string]conformance.Input{"strimzi": strimzi(t, "healthy"), "juju": juju(t, "healthy")} {
			var r struct {
				Divergences []any `json:"divergences"`
			}
			if err := json.Unmarshal(in.Report, &r); err != nil || r.Divergences == nil || len(r.Divergences) > 0 {
				t.Errorf("%s: %d divergences, %v", name, len(r.Divergences), err)
			}
		}
	})

	// The table in design/conformance-result.md comes from this.
	t.Run("overlap-is-enough", func(t *testing.T) {
		read := func(in conformance.Input) *graph.Graph {
			g, err := graph.Read(bytes.NewReader(in.Graph))
			if err != nil {
				t.Fatal(err)
			}
			return g
		}
		both, onlyStrimzi, onlyJuju := conformance.Overlap(read(strimzi(t, "healthy")), read(juju(t, "healthy")))
		t.Logf("both: %v; Strimzi only: %v; Juju only: %v", both, onlyStrimzi, onlyJuju)
		if len(both) < 3 {
			t.Errorf("only %v are used by both", both)
		}
	})
}

func strimzi(t *testing.T, name string) conformance.Input {
	return sample.Output(t, fixture.Recorded(t, "fixtures", name, "snapshot.json"))
}

func juju(t *testing.T, name string) conformance.Input {
	t.Helper()
	f, err := os.Open(fixture.Path("fixtures", "second", name+".json"))
	if err != nil {
		t.Skip("NOT RUN: nothing has been recorded from a Juju controller")
	}
	defer f.Close()
	s, err := second.Load(f)
	if err != nil {
		t.Fatal(err)
	}
	return sample.Second(t, s)
}

func conforms(t *testing.T, outputs ...conformance.Input) {
	t.Helper()
	unknown := ""
	for _, in := range outputs {
		in.ReadBy = signed(t)
		for _, r := range conformance.Check(in) {
			switch r.Result {
			case conformance.Fail:
				t.Errorf("%s: %s", r.Rule, r.Why)
			case conformance.Unknown:
				unknown = r.Rule + ", " + r.Why
			}
		}
	}
	if unknown != "" && !t.Failed() {
		t.Skip("NOT RUN: " + unknown)
	}
}

// signed returns the names below "Signed:" in the result document.
func signed(t *testing.T) []string {
	b, err := os.ReadFile(fixture.Path("design", "conformance-result.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, after, _ := strings.Cut(string(b), "\nSigned:")
	var names []string
	for _, m := range regexp.MustCompile(`(?m)^\d+\. *(\S.*)$`).FindAllStringSubmatch(after, -1) {
		names = append(names, strings.TrimSpace(m[1]))
	}
	return names
}

// only checks that exactly this rule failed.
func only(t *testing.T, in conformance.Input, rule string) {
	t.Helper()
	failed := ""
	for _, r := range conformance.Check(in) {
		if r.Result == conformance.Fail {
			failed += r.Rule
		}
	}
	if failed != rule {
		t.Errorf("failed %q, want %q", failed, rule)
	}
}
