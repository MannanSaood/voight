// Package p2f05 holds the acceptance cases for P2-F05. The inputs of the cases
// that are not about a live cluster are written by hand.
package p2f05

import (
	"fmt"
	"testing"

	"totem/src/checks/groups"
	"totem/src/graph"
	"totem/src/record"
	"totem/src/snapshot"
	"totem/tests/fixture"
)

func TestCases(t *testing.T) {
	fixture.Live(t, "known-lag-reported")

	t.Run("no-commit-gives-unknown", func(t *testing.T) {
		s := fixture.Healthy()
		g := group(s)
		commits, _, _ := g.Commits.Get()
		commits[0].Offset = fixture.Unknown(graph.NoEngineSignal, "committed offset")
		commits[1].Offset = fixture.Known(60)
		commits[2].Offset = fixture.Known(101) // read a moment after the end offset
		seen, found, err := groups.Check(s)
		if err != nil || len(found) != 0 || len(seen) != 1 {
			t.Fatalf("%v, %d findings, %d groups", err, len(found), len(seen))
		}
		p := seen[0].Partitions
		if p[0].Committed.IsKnown() || p[0].Lag.IsKnown() || p[2].Lag.IsKnown() {
			t.Errorf("%+v", p)
		}
		if lag, _ := p[1].Lag.Value(); fmt.Sprint(lag) != "40" {
			t.Errorf("lag = %v, want 40", lag)
		}
	})

	t.Run("empty-group-listed", func(t *testing.T) {
		s := fixture.Healthy()
		g := group(s)
		g.Members, g.State = snapshot.Got([]snapshot.Member{}), fixture.Known("Empty")
		seen, _, err := groups.Check(s)
		if err != nil || len(seen) != 1 || seen[0].Members == nil || len(seen[0].Members) != 0 {
			t.Fatalf("%v %+v", err, seen)
		}
		if v, _ := seen[0].State.Value(); v != "Empty" {
			t.Errorf("state = %v", v)
		}
	})

	t.Run("refused-group-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		group(s).Members = fixture.Refused[[]snapshot.Member]("members")
		_, found, err := groups.Check(s)
		if err != nil || len(found) != 1 {
			t.Fatalf("%v, %d findings", err, len(found))
		}
		r := found[0].Record
		if r.Resource.Kind != "ConsumerGroup" || r.Difference.Field != "group" || r.Outcome != record.Unverifiable || r.Difference.Observed.Reason() != graph.Permission {
			t.Errorf("%s", *r.Key)
		}
	})

	fixture.Live(t, "healthy-zero-divergence")
}

func group(s *snapshot.Snapshot) *snapshot.Group {
	all, _, _ := s.Observed.Groups.Get()
	return &all[0]
}
