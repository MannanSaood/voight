// Package p6f01 holds the acceptance cases for P6-F01.
package p6f01

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"voight/src/restore/drill"
	"voight/tests/fixture"
)

type lab struct{ did []string }

func (l *lab) Do(_ context.Context, stage string) (string, error) {
	l.did = append(l.did, stage)
	if stage == drill.Backup {
		return "", errors.New("the backup command ended with exit code 1")
	}
	return "seen", nil
}

func TestCases(t *testing.T) {
	fixture.Live(t, "five-stages-in-order", "destroy-proved")

	// On a stand-in for the clusters, because this is a rule of the runner.
	t.Run("failed-backup-stops-before-destroy", func(t *testing.T) {
		limits := map[string]int64{}
		for _, s := range drill.Names() {
			limits[s] = 60
		}
		l := &lab{}
		stages := drill.Run(context.Background(), l, limits, time.Now)
		if !slices.Equal(l.did, []string{drill.Seed, drill.Backup}) || stages[1].Result != drill.Failed || drill.ExitCode(stages) != 1 {
			t.Errorf("did %v, %+v", l.did, stages)
		}
	})

	fixture.Live(t, "foreign-cluster-refused", "backup-contents-not-read", "healthy-before-backup")
}
