// Package p5f03 holds the acceptance cases for P5-F03.
package p5f03

import (
	"bytes"
	"io/fs"
	"testing"
	"testing/fstest"

	"voight/contracts"
	"voight/src/conformance"
	"voight/tests/fixture"
	"voight/tests/sample"
)

func TestCases(t *testing.T) {
	// On the snapshot of a live cluster. It does not pass until two people have read the
	// table of meanings in design/conformance-result.md.
	t.Run("strimzi-conforms", func(t *testing.T) {
		for _, r := range conformance.Check(sample.Output(t, fixture.Recorded(t, "fixtures", "healthy", "snapshot.json"))) {
			if r.Result == conformance.Fail {
				t.Errorf("%s: %s, %s", r.Rule, r.Result, r.Why)
			} else if r.Result == conformance.Unknown {
				defer t.Skipf("NOT RUN: %s, %s", r.Rule, r.Why)
			}
		}
	})
	juju := func(t *testing.T) {
		t.Skip("NOT RUN: the adapter for the second engine is not written, see tests/P5-F02")
	}
	t.Run("second-engine-conforms", juju)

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

	t.Run("healthy-both-zero-divergence", juju)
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
