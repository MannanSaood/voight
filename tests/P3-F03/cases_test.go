// Package p3f03 holds the acceptance cases for P3-F03. The inputs are written by
// hand, and test how a run is judged. One runs on a disposable
// cluster.
package p3f03

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
)

func TestCases(t *testing.T) {
	message := func(op string, acknowledged, read []string) invariants.Messages {
		return invariants.Messages{Operation: op, At: fixture.At, Acknowledged: acknowledged, Read: snapshot.Got(read)}
	}
	sample := func(op string, offset graph.Fact) invariants.Sample {
		return invariants.Sample{Operation: op, At: fixture.At, Group: "g", Topic: "orders", Offset: offset}
	}
	healthy := invariants.Observed{
		// "3" was sent, and never acknowledged.
		Messages: []invariants.Messages{message("one", []string{"1", "2"}, []string{"2", "1", "3"}), message("two", []string{"1", "2", "4"}, []string{"1", "2", "3", "4"})},
		Offsets:  []invariants.Sample{sample("one", fixture.Known("absent")), sample("one", fixture.Known(5)), sample("two", fixture.Unknown(graph.Unreachable, "offset")), sample("two", fixture.Known(5)), sample("two", fixture.Known(9))},
		Reports:  []invariants.ReportAt{at(t, "one", fixture.Healthy()), at(t, "two", fixture.Healthy())},
	}
	seeded := func(op string, n int) invariants.ReportAt { return at(t, op, fixture.Seed(fixture.Healthy(), n)) }

	t.Run("no-acknowledged-loss-broken", func(t *testing.T) {
		o := healthy
		o.Messages = append(slices.Clone(o.Messages), message("three", []string{"1", "2", "4"}, []string{}))
		broken(t, o, invariants.NoLoss, "three")
	})
	t.Run("no-acknowledged-loss-held", func(t *testing.T) {
		held(t, healthy, invariants.NoLoss)
		// A topic that was recreated on purpose starts a new list.
		o := healthy
		o.Messages = append(slices.Clone(o.Messages), message("recreate", []string{}, []string{}), message("four", []string{"9"}, []string{"9"}))
		held(t, o, invariants.NoLoss)
	})

	t.Run("no-offset-regression-broken", func(t *testing.T) {
		for _, bad := range []graph.Fact{fixture.Known(3), fixture.Known("absent")} {
			o := healthy
			o.Offsets = append(slices.Clone(o.Offsets), sample("three", bad))
			broken(t, o, invariants.NoRegression, "three")
		}
	})
	t.Run("no-offset-regression-held", func(t *testing.T) {
		held(t, healthy, invariants.NoRegression)
		o := healthy
		o.Offsets = append(slices.Clone(o.Offsets), sample("recreate", fixture.Known(0)), sample("recreate", fixture.Known(2)))
		o.Resets = []invariants.Reset{{Operation: "recreate", Topic: "orders"}}
		held(t, o, invariants.NoRegression)
		o.Offsets = append(o.Offsets, sample("recreate", fixture.Known(1))) // the reset counts once
		broken(t, o, invariants.NoRegression, "recreate")
	})

	t.Run("acl-set-equality-broken", func(t *testing.T) {
		o := healthy
		o.Reports = append(slices.Clone(o.Reports), seeded("three", 2))
		broken(t, o, invariants.ACLs, "three")
	})
	t.Run("acl-set-equality-held", func(t *testing.T) {
		held(t, healthy, invariants.ACLs)
		// A difference that settles before its bound breaks nothing.
		o := healthy
		o.Reports = []invariants.ReportAt{seeded("one", 2), at(t, "two", fixture.Healthy())}
		held(t, o, invariants.ACLs)
	})

	t.Run("converges-within-bound-broken", func(t *testing.T) {
		o := healthy
		o.Reports = append(slices.Clone(o.Reports), seeded("three", 1))
		broken(t, o, invariants.Converges, "three")

		// Past its bound, and settled later. It is reported once, where it was seen first.
		late := notReady(time.Hour)
		o.Reports = []invariants.ReportAt{at(t, "one", late), at(t, "two", late), at(t, "two", fixture.Healthy())}
		broken(t, o, invariants.Converges, "one")
	})
	t.Run("converges-within-bound-held", func(t *testing.T) {
		held(t, healthy, invariants.Converges)
		o := healthy
		o.Reports = []invariants.ReportAt{seeded("one", 1), at(t, "two", fixture.Healthy())}
		held(t, o, invariants.Converges)
	})

	t.Run("unknown-bound-gives-unknown", func(t *testing.T) {
		s := fixture.Seed(fixture.Healthy(), 1)
		s.Cluster.StrimziVersion = fixture.Unknown(graph.NoEngineSignal, "version")
		o := healthy
		o.Reports = append(slices.Clone(o.Reports), at(t, "three", s))
		r := only(t, o, invariants.Converges)
		if r.Result != invariants.Unknown || r.Key == nil || invariants.AnyBroken(invariants.Check(o)) {
			t.Errorf("%+v", r)
		}
	})

	// The operator puts a renewal off, and nothing that the verifier reads shows it.
	t.Run("converges-within-bound-broken-by-an-operation-without-effect", func(t *testing.T) {
		o := healthy
		o.Undone = []invariants.Undone{{Operation: "two", At: fixture.At, BoundKnown: true, Why: "still the old one"}}
		broken(t, o, invariants.Converges, "two")
		o.Undone[0].BoundKnown = false
		if r := only(t, o, invariants.Converges); r.Result != invariants.Unknown {
			t.Errorf("without a known bound: %+v", r)
		}
		// The divergence of the same operation is reported once, and not twice.
		o.Undone[0].BoundKnown = true
		o.Reports = append(slices.Clone(o.Reports), seeded("two", 1))
		broken(t, o, invariants.Converges, "two")
	})

	t.Run("nothing-seen-gives-unknown", func(t *testing.T) {
		dark := invariants.Observed{Reports: []invariants.ReportAt{at(t, "one", fixture.Healthy()), {Operation: "two", At: fixture.At}}}
		refused := healthy
		s := fixture.Healthy()
		s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls")
		refused.Reports = []invariants.ReportAt{at(t, "one", s)}
		for _, name := range []string{invariants.NoLoss, invariants.NoRegression, invariants.ACLs, invariants.Converges} {
			if r := only(t, dark, name); r.Result != invariants.Unknown {
				t.Errorf("%+v", r)
			}
		}
		if r := only(t, refused, invariants.ACLs); r.Result != invariants.Unknown {
			t.Errorf("%+v", r)
		}
	})

	t.Run("healthy-rolling-restart-all-held", func(t *testing.T) {
		live.Needed(t)
		live.Sequence(t, live.Build(t, "replay"), "run", "--sequence", "tests/P3-F03/live/sequence.json").Healthy(t)
	})
}

func at(t *testing.T, op string, s *snapshot.Snapshot) invariants.ReportAt {
	t.Helper()
	r, err := report.Build(s, report.Options{Overrides: []bound.Override{{
		Cluster: "kafka/my-cluster", Kind: "KafkaTopic", Operation: bound.ConfigChange, Seconds: 600, Owner: "test", Reason: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	if s.Cluster.StrimziVersion.Reason() != "" { // and no override
		if r, err = report.Build(s, report.Options{}); err != nil {
			t.Fatal(err)
		}
	}
	return invariants.ReportAt{Operation: op, At: fixture.At, Report: r}
}

func notReady(since time.Duration) *snapshot.Snapshot {
	s := fixture.Seed(fixture.Healthy(), 1)
	topics, _, _ := s.Declared.Topics.Get()
	topics[0].Status.Conditions = []snapshot.Condition{{Type: "Ready", Status: "False", LastTransitionTime: fixture.At.Add(-since).Format(time.RFC3339)}}
	return s
}

func only(t *testing.T, o invariants.Observed, name string) invariants.Result {
	t.Helper()
	var found []invariants.Result
	for _, r := range invariants.Check(o) {
		b, _ := json.Marshal(r)
		if err := contract.Matches("../../contracts/invariant-result.schema.json", b); err != nil {
			t.Error(err)
		}
		if r.Name == name {
			found = append(found, r)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d results for %s", len(found), name)
	}
	return found[0]
}

func held(t *testing.T, o invariants.Observed, name string) {
	t.Helper()
	if r := only(t, o, name); r.Result != invariants.Held {
		t.Errorf("%+v", r)
	}
}

func broken(t *testing.T, o invariants.Observed, name, op string) {
	t.Helper()
	r := only(t, o, name)
	if r.Result != invariants.Broken || r.AtOperation == nil || *r.AtOperation != op || len(r.Evidence) == 0 {
		t.Errorf("%+v, want broken at %s", r, op)
	}
}
