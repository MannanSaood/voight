package drill_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/restore/drill"
)

type lab struct {
	did   []string
	proof func(stage string) (string, error)
}

func (l *lab) Do(_ context.Context, stage string) (string, error) {
	l.did = append(l.did, stage)
	return l.proof(stage)
}

func limits(n int64) map[string]int64 {
	out := map[string]int64{}
	for _, s := range drill.Names() {
		out[s] = n
	}
	return out
}

func TestStages(t *testing.T) {
	for name, x := range map[string]struct {
		proof func(string) (string, error)
		did   int
		last  string
		code  int
	}{
		"all done": {func(string) (string, error) { return "seen", nil }, 5, drill.Done, 0},
		"backup fails": {func(s string) (string, error) {
			return "seen", map[string]error{drill.Backup: errors.New("exit status 1")}[s]
		}, 2, drill.Failed, 1},
		"destroy unproved": {func(s string) (string, error) { return map[bool]string{false: "seen"}[s == drill.Destroy], nil }, 3, drill.Unknown, 1},
		"settle fails":     {func(s string) (string, error) { return "seen", map[string]error{drill.Settle: errors.New("no")}[s] }, 5, drill.Failed, 1},
	} {
		l := &lab{proof: x.proof}
		stages := drill.Run(context.Background(), l, limits(60), time.Now)
		if !slices.Equal(l.did, drill.Names()[:x.did]) || stages[len(stages)-1].Result != x.last || drill.ExitCode(stages) != x.code {
			t.Errorf("%s: did %v, %+v, exit %d", name, l.did, stages, drill.ExitCode(stages))
		}
		for _, s := range stages {
			if s.Proof == "" {
				t.Errorf("%s: stage %s has no proof", name, s.Name)
			}
		}
	}
}

func TestAStageOverItsLimitFailsEvenIfItSaysOtherwise(t *testing.T) {
	l := limits(60)
	l[drill.Seed] = 0
	stages := drill.Run(context.Background(), &lab{proof: func(string) (string, error) { return "seen", nil }}, l, time.Now)
	if len(stages) != 1 || stages[0].Result != drill.Failed {
		t.Errorf("%+v", stages)
	}
}
