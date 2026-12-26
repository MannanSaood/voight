// Package p2f08 holds the acceptance cases for P2-F08. The inputs of the cases
// that are not about seed 3 are written by hand. src/report tests the same rule
// on a handwritten copy of seed 3, which does not count here.
package p2f08

import (
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/checks/consumers"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("seed-3-stale-reported", func(t *testing.T) {
		s, want := fixture.Seeded(t, "seed-3")
		want.Matches(t, fixture.One(t, fixture.Must(t)(check(s))))
	})
	t.Run("seed-3-restarted-clean", func(t *testing.T) {
		s, _ := fixture.Seeded(t, "seed-3")
		if got := about(fixture.Must(t)(check(s)), "restarted"); len(got) != 0 {
			t.Errorf("%+v", got)
		}
	})
	for _, name := range []string{"reloading", "stale-mounted"} {
		t.Run("seed-3-"+name+"-unverifiable", func(t *testing.T) {
			s, _ := fixture.Seeded(t, "seed-3")
			wantUnverifiable(t, about(fixture.Must(t)(check(s)), name), graph.NoEngineSignal)
		})
	}

	t.Run("near-rotation-unverifiable", func(t *testing.T) {
		for offset, want := range map[time.Duration]record.Outcome{
			-4 * time.Minute: record.Unverifiable, 4 * time.Minute: record.Unverifiable, -6 * time.Minute: record.Diverged, 6 * time.Minute: "",
		} {
			s := with(fixture.Consumer("app", "10.0.0.50", snapshot.ViaSubPath, fixture.CAStart.Add(offset)))
			got := about(fixture.Must(t)(check(s)), "app")
			if (want == "") != (len(got) == 0) || (len(got) == 1 && got[0].Record.Outcome != want) {
				t.Errorf("started %v from the rotation: %+v", offset, got)
			}
		}
	})

	t.Run("copied-secret-unverifiable", func(t *testing.T) {
		p := fixture.Consumer("copy", "10.0.0.20", snapshot.ViaVolume, fixture.At) // the address of a group member
		p.Containers[0].Secrets[0].Secret = "my-own-copy"
		wantUnverifiable(t, about(fixture.Must(t)(check(with(p))), "copy"), graph.SecretNotRead)
	})

	t.Run("other-namespace-unverifiable", func(t *testing.T) {
		wantUnverifiable(t, about(fixture.Must(t)(check(fixture.Healthy())), "*"), graph.Permission)
	})

	fixture.HealthyZero(t, check)
}

func check(s *snapshot.Snapshot) ([]finding.Finding, error) {
	edges, _, err := identity.Check(s)
	if err != nil {
		return nil, err
	}
	return consumers.Check(s, edges)
}

func about(found []finding.Finding, workload string) []finding.Finding {
	var out []finding.Finding
	for _, f := range found {
		if strings.HasSuffix(string(f.Record.Difference.Side), "/"+workload) {
			out = append(out, f)
		}
	}
	return out
}

func wantUnverifiable(t *testing.T, got []finding.Finding, reason graph.Reason) {
	t.Helper()
	if len(got) != 1 || got[0].Record.Outcome != record.Unverifiable || got[0].Record.Difference.Observed.Reason() != reason {
		t.Errorf("got %+v, want one unverifiable entry with reason %s", got, reason)
	}
}

// with replaces the usual consumer.
func with(p snapshot.Pod) *snapshot.Snapshot {
	s := fixture.Healthy()
	fixture.EditPods(s, func(v []snapshot.Pod) []snapshot.Pod { return append(v[:len(v)-1], p) })
	return s
}
