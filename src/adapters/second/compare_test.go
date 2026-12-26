package second

import (
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

func TestAUnitThatNeverJoinedIsReported(t *testing.T) {
	for name, c := range map[string]struct {
		scope   string
		inScope bool
		unit    string
		want    record.Outcome // empty if nothing is said
	}{
		"joined":              {"global", true, "sender/0", ""},
		"never joined":        {"global", false, "sender/0", record.Diverged},
		"joins its neighbour": {"container", false, "sender/0", record.Unverifiable},
		"not from this model": {"global", false, "remote/0", ""},
	} {
		s := &State{
			TakenAt: time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC), Controller: "c", Model: "admin/m",
			Applications: []Application{{Name: "sender", Units: []Unit{{Name: "sender/0"}}}},
			Relations:    []Relation{{ID: 1, Key: "receiver:extra sender:extra", Scope: c.scope}},
			Sides:        snapshot.Got([]Side{{Relation: 1, Application: "receiver", Units: []Joined{{Unit: c.unit, InScope: c.inScope}}}}),
			Secrets:      snapshot.Got([]Secret{}),
			Offers:       snapshot.Got([]string{}),
		}
		found, err := s.Findings()
		if err != nil {
			t.Fatal(err)
		}
		var got record.Outcome
		charm := false
		for _, f := range found {
			switch f.Record.Difference.Field {
			case "in-scope/" + c.unit:
				got = f.Record.Outcome
			case "charm-revision/sender/0":
				charm = f.Record.Difference.Observed.Reason() == graph.NoEngineSignal
			}
		}
		if got != c.want || !charm {
			t.Errorf("%s: %q, want %q; the unit's charm is unknown: %v", name, got, c.want, charm)
		}
	}
}
