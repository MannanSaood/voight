package conformance_test

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/MannanSaood/voight/contracts"
	"github.com/MannanSaood/voight/src/adapters/strimzi"
	"github.com/MannanSaood/voight/src/conformance"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

// The input is handwritten, so this shows that the rules can pass. It does not
// show that Strimzi conforms.
func TestHandwrittenStrimziOutput(t *testing.T) {
	for name, s := range map[string]*snapshot.Snapshot{"healthy": fixture.Healthy(), "seed 1": fixture.Seed(fixture.Healthy(), 1), "seed 2": fixture.Seed(fixture.Healthy(), 2),
		"seed 3": fixture.Seed(fixture.Healthy(), 3), "seed 4": fixture.Seed(fixture.Healthy(), 4)} {
		in := sample.Output(t, s)
		if err := contract.Matches("../../contracts/graph.schema.json", in.Graph); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		results := conformance.Check(in)
		for _, r := range results {
			if want := map[bool]string{true: conformance.Unknown, false: conformance.Pass}[r.Rule == "meaning-kept"]; r.Result != want {
				t.Errorf("%s: %+v", name, r)
			}
		}
		if conformance.Conforms(results) {
			t.Errorf("%s: conforms, and nobody has read the table", name)
		}
	}
}

func TestEveryRuleCanFail(t *testing.T) {
	good := sample.Output(t, fixture.Seed(fixture.Healthy(), 1))
	swap := func(b []byte, old, new string) []byte {
		if !bytes.Contains(b, []byte(old)) {
			t.Fatalf("%q is not in the sample", old)
		}
		return bytes.Replace(b, []byte(old), []byte(new), 1)
	}
	for rule, spoil := range map[string]func(*conformance.Input){
		"types-known": func(in *conformance.Input) { in.Graph = swap(in.Graph, `"type": "part"`, `"type": "charm"`) },
		"facts-wrapped": func(in *conformance.Input) {
			in.Graph = sample.Edit(t, in.Graph, func(facts map[string]any) { facts["x"] = "4.4.0" })
		},
		"key-stable": func(in *conformance.Input) { in.Report = swap(in.Report, `|orders|config`, `|other|config`) },
		"declared-and-observed-separate": func(in *conformance.Input) {
			in.Graph = sample.Edit(t, in.Graph, func(facts map[string]any) {}) // unchanged
			in.Report = sample.CopySide(t, in.Report)
		},
		"unknowns-have-reasons": func(in *conformance.Input) {
			in.Graph = sample.Edit(t, in.Graph, func(facts map[string]any) {
				facts["x"] = map[string]any{"state": "unknown", "reason": "because", "missing": "x"}
			})
		},
		"no-free-text-facts": func(in *conformance.Input) {
			in.Graph = sample.Edit(t, in.Graph, func(facts map[string]any) {
				facts["x"] = map[string]any{"state": "known", "value": `{"units": 3}`, "source": "x"}
			})
		},
		"contracts-unchanged": func(in *conformance.Input) { in.Contracts = fstest.MapFS{} },
	} {
		in := good
		spoil(&in)
		var failed []string
		for _, r := range conformance.Check(in) {
			if r.Result == conformance.Fail {
				failed = append(failed, r.Rule)
			}
		}
		if !slices.Equal(failed, []string{rule}) {
			t.Errorf("%s: failed %v", rule, failed)
		}
	}
}

func TestTwoReadersAreNeeded(t *testing.T) {
	in := sample.Output(t, fixture.Healthy())
	for _, x := range []struct {
		names []string
		want  bool
	}{{nil, false}, {[]string{"a"}, false}, {[]string{"a", "a"}, false}, {[]string{"a", ""}, false}, {[]string{"a", "b"}, true}} {
		in.ReadBy = x.names
		if got := conformance.Conforms(conformance.Check(in)); got != x.want {
			t.Errorf("%q: %v", x.names, got)
		}
	}
}

func TestUnreadableOutputFailsEveryRule(t *testing.T) {
	results := conformance.Check(conformance.Input{Graph: []byte("x"), Report: []byte("{}"), Contracts: contracts.Files})
	if len(results) != len(conformance.Rules()) || slices.ContainsFunc(results, func(r conformance.Result) bool { return r.Result != conformance.Fail }) {
		t.Errorf("%+v", results)
	}
}

func TestOverlapLeavesOutATypeThatIsAlwaysUnknown(t *testing.T) {
	a, err := strimzi.Graph(fixture.Healthy())
	if err != nil {
		t.Fatal(err)
	}
	b := &graph.Graph{Nodes: []graph.Node{{ID: "x", Type: graph.Resource, Declared: map[string]graph.Fact{"a": fixture.Known(1)}},
		{ID: "y", Type: graph.Instance, Observed: map[string]graph.Fact{"a": fixture.Unknown(graph.Permission, "a")}}}}
	both, only, second := conformance.Overlap(a, b)
	if !slices.Equal(both, []string{"node resource"}) || !slices.Contains(only, "node instance") || len(second) != 0 {
		t.Errorf("%v, %v, %v", both, only, second)
	}
	if want := []string{"edge grant", "edge identity", "edge member", "edge owns", "edge runs", "edge uses"}; !slices.Equal(only[:len(want)], want) {
		t.Errorf("Strimzi uses %v", only)
	}
}

// A part that was refused is an unknown fact, and never a missing one.
func TestRefusedPartsShowInTheGraph(t *testing.T) {
	s := fixture.Healthy()
	s.Observed.ACLs, s.Declared.Users = fixture.Refused[[]snapshot.ACL]("acls"), fixture.Refused[[]snapshot.Resource]("users")
	g, err := strimzi.Graph(s)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(g.Nodes[0])
	if n := strings.Count(string(b), `"reason":"permission"`); n != 2 {
		t.Errorf("%d unknown parts in %s", n, b)
	}
}

func TestAKeyMayBeUsedOnce(t *testing.T) {
	in := sample.Output(t, fixture.Seed(fixture.Healthy(), 1))
	in.Report = sample.Repeat(t, in.Report)
	for _, r := range conformance.Check(in) {
		if want := map[bool]string{true: conformance.Fail, false: conformance.Pass}[r.Rule == "key-stable"]; r.Result != want && r.Rule != "meaning-kept" {
			t.Errorf("%+v", r)
		}
	}
}
