// Package p4f03 holds the acceptance cases for P4-F03.
package p4f03

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"voight/src/plan/build"
	"voight/src/plan/shadow"
	"voight/tests/fixture"
	"voight/tests/sample"
)

type lab struct {
	fail string
	err  error
	did  []string
}

func (l *lab) Do(_ context.Context, s build.Step) error {
	l.did = append(l.did, s.ID)
	if s.ID == l.fail {
		return l.err
	}
	return nil
}

func TestCases(t *testing.T) {
	fixture.Live(t, "one-step-upgrade-done")

	// On a stand-in for the shadow, because this is a rule of the runner.
	t.Run("failed-step-stops-run", func(t *testing.T) {
		p := sample.Upgrade(t)
		run := func(l *lab, goOn bool) []string {
			steps, err := shadow.Steps(context.Background(), p, l, func(build.Step) bool { return goOn }, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for _, s := range steps {
				if (s.StartedAt != nil) != (s.Result != shadow.NotRun) || (s.EndedAt != nil) != (s.StartedAt != nil) {
					t.Errorf("%+v", s)
				}
				out = append(out, s.Result)
			}
			return out
		}
		first := p.Steps[0].ID
		for name, x := range map[string]struct {
			lab  *lab
			goOn bool
			want []string
			did  int
		}{
			"all good":                {&lab{}, true, []string{shadow.Done, shadow.Done}, 2},
			"a step fails":            {&lab{fail: first, err: errors.New("no")}, true, []string{shadow.Failed, shadow.NotRun}, 1},
			"a checkpoint is not met": {&lab{}, false, []string{shadow.Done, shadow.NotRun}, 1},
			"a step cannot be done":   {&lab{fail: first, err: shadow.ErrNotHere}, true, []string{shadow.NotRun, shadow.Done}, 2},
		} {
			if got := run(x.lab, x.goOn); !slices.Equal(got, x.want) || len(x.lab.did) != x.did {
				t.Errorf("%s: %v, did %v", name, got, x.lab.did)
			}
		}
		p.Verdict = build.Incomplete
		l := &lab{}
		if _, err := shadow.Steps(context.Background(), p, l, func(build.Step) bool { return true }, time.Now); err == nil || len(l.did) > 0 {
			t.Error("an incomplete plan was run")
		}
	})

	fixture.Live(t, "differences-listed", "original-never-contacted", "shadow-removed", "healthy-start-zero-divergence")
}
