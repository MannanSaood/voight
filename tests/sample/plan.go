package sample

import (
	"encoding/json"
	"testing"
	"time"

	corpus "github.com/MannanSaood/voight/facts"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

// Facts is the real corpus, without the facts that are named.
func Facts(t *testing.T, without ...string) facts.Set {
	t.Helper()
	set, err := facts.Load(corpus.Files)
	if err != nil {
		t.Fatal(err)
	}
	var out facts.Set
	for _, e := range set {
		keep := true
		for _, id := range without {
			keep = keep && e.ID != id
		}
		if keep {
			out = append(out, e)
		}
	}
	if len(out) != len(set)-len(without) {
		t.Fatalf("not all of %v are facts", without)
	}
	return out
}

// At is the healthy cluster with these versions.
func At(strimzi, kafka string) *snapshot.Snapshot {
	s := fixture.Healthy()
	s.Cluster.StrimziVersion = fixture.Known(strimzi)
	k, _, _ := s.Declared.Kafka.Get()
	k.Spec["kafka"].(map[string]any)["version"] = kafka
	return s
}

// Target has a window of two days that starts a week after the snapshot.
func Target(kubernetes string, want map[string]string) build.Target {
	return build.Target{Window: build.Window{Start: fixture.At.AddDate(0, 0, 7), End: fixture.At.AddDate(0, 0, 9)},
		Current: map[string]string{build.Kubernetes: kubernetes}, Target: want, Rotations: []string{}}
}

// Plan builds a plan and checks it against its contract.
func Plan(t *testing.T, s *snapshot.Snapshot, target build.Target, set facts.Set) *build.Plan {
	t.Helper()
	b, err := json.Marshal(target)
	if err != nil {
		t.Fatal(err)
	}
	if target, err = build.ReadTarget(b); err != nil {
		t.Fatal(err)
	}
	p, err := build.Make(s, target, set)
	if err != nil {
		t.Fatal(err)
	}
	if b, err = json.Marshal(p); err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches(fixture.Path("contracts", "plan.schema.json"), b); err != nil {
		t.Error(err)
	}
	return p
}

// Upgrade is a plan that says go: Strimzi can go back, and Kafka cannot.
func Upgrade(t *testing.T) *build.Plan {
	t.Helper()
	p := Plan(t, At("1.3.1", "4.3.2"), Target("1.37.1", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.4.0"}), Facts(t))
	if p.Verdict != build.Go || len(p.Steps) != 2 {
		t.Fatalf("%s, %+v, %+v", p.Verdict, p.Steps, p.Reasons)
	}
	return p
}

// Expire sets when the certificates of the TLS listener end.
func Expire(s *snapshot.Snapshot, at time.Time) *snapshot.Snapshot {
	fixture.SetChain(s, snapshot.Got(fixture.Chain(fixture.CAStart, at)))
	return s
}

func Running(kafka string) map[string]graph.Fact {
	return map[string]graph.Fact{build.Kafka: fixture.Known(kafka)}
}
