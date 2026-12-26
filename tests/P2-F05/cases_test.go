// Package p2f05 holds the acceptance cases for P2-F05. The inputs of the cases
// that are not about a live cluster are written by hand.
package p2f05

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/MannanSaood/voight/src/checks/groups"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("known-lag-reported", func(t *testing.T) {
		fixture.NeedsCluster(t)
		defer fixture.Script(t, "tests/P2-F05/live/start")
		fixture.Script(t, "tests/P2-F05/live/stop")
		r, err := report.Build(fixture.TakeUntil(t, readable(0)), report.Options{Checks: []string{"groups"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Groups) != 1 || r.Groups[0].Group != "orders" || len(r.Groups[0].Members) != 0 || len(r.Divergences) != 0 {
			t.Fatalf("%+v, %d divergences", r.Groups, len(r.Divergences))
		}
		total := int64(0)
		for _, p := range r.Groups[0].Partitions {
			v, _ := p.Lag.Value()
			n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
			if err != nil {
				t.Errorf("%+v", p)
			}
			total += n
		}
		if total != 100 {
			t.Errorf("a lag of %d, want 100", total)
		}
	})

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

	t.Run("healthy-zero-divergence", func(t *testing.T) {
		fixture.NeedsCluster(t)
		r, err := report.Build(fixture.TakeUntil(t, readable(1)), report.Options{Checks: []string{"groups"}})
		if err != nil || len(r.Divergences) != 0 || len(r.Groups) != 1 || len(r.Groups[0].Members) != 1 {
			t.Errorf("%v, %+v", err, r)
		}
	})
}

// readable waits for the group to have so many members, and for every offset in
// it to be read. It does not look at the numbers.
func readable(members int) func(*snapshot.Snapshot) bool {
	return func(s *snapshot.Snapshot) bool {
		all, _, _ := s.Observed.Groups.Get()
		if len(all) != 1 {
			return false
		}
		m, _, ok := all[0].Members.Get()
		commits, _, okCommits := all[0].Commits.Get()
		if !ok || !okCommits || len(m) != members || len(commits) != 3 {
			return false
		}
		topics, _, _ := s.Observed.Topics.Get()
		for _, topic := range topics {
			partitions, _, _ := topic.Partitions.Get()
			for _, p := range partitions {
				if topic.Name == "orders" && !p.End.IsKnown() {
					return false
				}
			}
		}
		return len(topics) > 0
	}
}

func group(s *snapshot.Snapshot) *snapshot.Group {
	all, _, _ := s.Observed.Groups.Get()
	return &all[0]
}
