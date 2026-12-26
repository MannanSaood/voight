// Package p2f09 holds the acceptance cases for P2-F09. The inputs of the cases
// that are not about a recorded cluster are written by hand.
package p2f09

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("class-in-flight", func(t *testing.T) {
		s := fixture.Seed(fixture.Healthy(), 1)
		topics, _, _ := s.Declared.Topics.Get()
		topics[0].Generation = fixture.Known(2) // the operator has handled generation 1 only
		d := only(t, s, report.Options{})
		if d.Age.Reason() != graph.StatusBehind {
			t.Errorf("age = %+v", d.Age)
		}
		want(t, d, classify.InFlight, false)

		// The operator says since when it is not ready, and that is within bounds.
		s = notReady(fixture.At.Add(-time.Minute))
		want(t, only(t, s, limit(3600)), classify.InFlight, false)
	})

	t.Run("restart-within-bound-in-flight", func(t *testing.T) {
		ledger := filepath.Join(t.TempDir(), "ledger.json")
		o := report.Options{Ledger: ledger}
		build(t, fixture.Healthy(), o)
		at := func(after time.Duration) *snapshot.Snapshot {
			s := fixture.Healthy()
			s.Cluster.TakenAt = fixture.At.Add(after)
			topics, _, _ := s.Observed.Topics.Get()
			p, _, _ := topics[2].Partitions.Get()
			p[0].ISR = []int32{0, 1}
			return s
		}
		only(t, at(time.Minute), o)
		d := only(t, at(2*time.Minute), o)
		if !d.IsMinimum {
			t.Error("the age is from the first sample, so it is a minimum")
		}
		want(t, d, classify.InFlight, false)
		// The bound is 120 + 30 + 3 x (30 + 300) seconds.
		want(t, only(t, at(30*time.Minute), o), classify.Drift, true)
		// Without a ledger the age is unknown.
		want(t, only(t, at(2*time.Minute), report.Options{}), classify.Drift, false)
	})

	t.Run("class-drift", func(t *testing.T) {
		for _, seed := range []string{"seed-1", "seed-2"} {
			s, _ := fixture.Seeded(t, seed)
			want(t, only(t, s, report.Options{}), classify.Drift, false)
		}
	})

	t.Run("class-identity-gap", func(t *testing.T) {
		s, _ := fixture.Seeded(t, "seed-4")
		want(t, only(t, s, report.Options{}), classify.IdentityGap, false)
	})

	t.Run("class-operator-bug", func(t *testing.T) {
		want(t, only(t, notReady(fixture.At.Add(-time.Hour)), limit(600)), classify.OperatorBug, true)
	})

	t.Run("class-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("settings")
		r := build(t, s, report.Options{Checks: []string{"topics"}})
		if len(r.Divergences) != 0 || len(r.Unverifiable) == 0 {
			t.Fatalf("%d divergences, %d unverifiable", len(r.Divergences), len(r.Unverifiable))
		}
		for _, f := range r.Unverifiable {
			if *f.Record.Classification != classify.Unverifiable {
				t.Errorf("%s", *f.Record.Classification)
			}
		}
	})

	t.Run("unknown-age-not-escalated", func(t *testing.T) {
		d := only(t, fixture.Seed(fixture.Healthy(), 1), limit(0))
		if d.Age.IsKnown() || !d.Bound.Seconds.IsKnown() || d.Escalated {
			t.Errorf("%+v", d)
		}
	})

	t.Run("unknown-bound-not-escalated", func(t *testing.T) {
		s := notReady(fixture.At.Add(-1000 * time.Hour))
		s.Cluster.StrimziVersion = fixture.Unknown(graph.NoEngineSignal, "version") // so no default applies
		d := only(t, s, report.Options{})
		if !d.Age.IsKnown() || d.Bound.Seconds.IsKnown() || d.Escalated {
			t.Errorf("%+v", d)
		}
	})

	t.Run("text-and-json-agree", func(t *testing.T) {
		s := fixture.Seed(fixture.Seed(fixture.Healthy(), 1), 4)
		ledger := filepath.Join(t.TempDir(), "ledger.json")
		build(t, fixture.Healthy(), report.Options{Ledger: ledger})
		build(t, s, report.Options{Ledger: ledger})
		s.Cluster.TakenAt = fixture.At.Add(90 * time.Second)
		r := build(t, s, report.Options{Ledger: ledger})
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := contract.Matches("../../contracts/report.schema.json", b); err != nil {
			t.Error(err)
		}
		var text strings.Builder
		if err := r.WriteText(&text); err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Divergences  []map[string]any
			Unverifiable []map[string]any
			Counts       map[string]int
		}
		if err := json.Unmarshal(b, &doc); err != nil {
			t.Fatal(err)
		}
		if len(doc.Divergences) != 2 || strings.Count(text.String(), "  declared: ") != 2 || doc.Counts["drift"] != 1 || doc.Counts["identity_gap"] != 1 {
			t.Errorf("%d in JSON, counts %v", len(doc.Divergences), doc.Counts)
		}
		for _, d := range append(doc.Divergences, doc.Unverifiable...) {
			if !strings.Contains(text.String(), d["key"].(string)) {
				t.Errorf("%s is not in the text", d["key"])
			}
		}
		for _, d := range doc.Divergences { // each has the parts of a valid record
			for _, k := range []string{"age", "is_minimum", "bound", "bound_source", "derivation", "escalated"} {
				delete(d, k)
			}
			b, _ := json.Marshal(d)
			if err := contract.Matches("../../contracts/record.schema.json", b); err != nil {
				t.Error(err)
			}
		}
		if !strings.Contains(text.String(), "at least 90 seconds") {
			t.Error("a minimum age is not marked")
		}
	})

	t.Run("healthy-zero", func(t *testing.T) {
		r := build(t, fixture.Recorded(t, "fixtures", "healthy", "snapshot.json"), report.Options{})
		if len(r.Divergences) != 0 || len(r.Unverifiable) == 0 {
			t.Errorf("%d divergences, %d unverifiable", len(r.Divergences), len(r.Unverifiable))
		}
	})
}

// notReady is seed 1 on a topic that the operator has seen and could not settle.
func notReady(since time.Time) *snapshot.Snapshot {
	s := fixture.Seed(fixture.Healthy(), 1)
	topics, _, _ := s.Declared.Topics.Get()
	topics[0].Status.Conditions = []snapshot.Condition{{Type: "Ready", Status: "False", LastTransitionTime: since.Format(time.RFC3339)}}
	return s
}

// limit sets the bound for a topic setting.
func limit(seconds int64) report.Options {
	return report.Options{Overrides: []bound.Override{{
		Cluster: "kafka/my-cluster", Kind: "KafkaTopic", Operation: bound.ConfigChange, Seconds: seconds, Owner: "test", Reason: "test",
	}}}
}

func build(t *testing.T, s *snapshot.Snapshot, o report.Options) *report.Report {
	t.Helper()
	r, err := report.Build(s, o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func only(t *testing.T, s *snapshot.Snapshot, o report.Options) classify.Result {
	t.Helper()
	r := build(t, s, o)
	if len(r.Divergences) != 1 {
		t.Fatalf("%d divergences, want 1", len(r.Divergences))
	}
	return r.Divergences[0]
}

func want(t *testing.T, d classify.Result, class record.Classification, escalated bool) {
	t.Helper()
	if *d.Record.Classification != class || d.Escalated != escalated {
		t.Errorf("%s is %s, escalated %v; want %s, %v (age %+v, bound %+v)", *d.Record.Key, *d.Record.Classification, d.Escalated, class, escalated, d.Age, d.Bound)
	}
}
