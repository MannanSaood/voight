// Package p3f01 holds the acceptance cases for P3-F01. Three of them test the
// runner on a simulated cluster. The rest run on a disposable one.
package p3f01

import (
	"context"
	"testing"

	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/simulated"
)

func TestCases(t *testing.T) {
	var run *live.Replay // one sequence with every type of operation
	t.Run("healthy-sequence-zero-divergence", func(t *testing.T) {
		live.Needed(t)
		run = live.Sequence(t, live.Build(t, "replay"), "run", "--sequence", "tests/P3-F01/live/sequence.json")
		run.Healthy(t)
	})
	var sequence replay.Sequence
	live.Load(t, &sequence, "live", "sequence.json")
	for _, name := range simulated.Types() {
		t.Run(name, func(t *testing.T) {
			live.Needed(t)
			if run == nil {
				t.Fatal("the sequence did not run")
			}
			for i, op := range sequence.Operations {
				if op.Type != name {
					continue
				}
				if i >= len(run.Steps) || run.Steps[i].Operation != op.ID || run.Steps[i].Result != replay.Met {
					t.Errorf("%s: %+v", op.ID, run.Steps)
				}
				return
			}
			t.Error("the sequence has no such operation")
		})
	}
	t.Run("foreign-cluster-refused", live.ForeignRefused)

	t.Run("failed-precondition-stops", func(t *testing.T) {
		c := simulated.New()
		missing := simulated.Op("one", "config-change")
		missing.Target.Name = "no-such-topic"
		r := c.Runner(t, nil, missing, simulated.Op("two", "broker-restart")).Run(context.Background())
		if r.Exit != 2 || len(c.Acts) != 0 || len(r.Records) != 1 || r.Records[0].Outcome != record.Failed {
			t.Errorf("exit %d, actions %v, %d records", r.Exit, c.Acts, len(r.Records))
		}
	})

	t.Run("failed-postcondition-exits-1", func(t *testing.T) {
		c := simulated.New()
		c.Ignore = true
		r := c.Runner(t, nil, simulated.Op("one", "config-change"), simulated.Op("two", "broker-restart")).Run(context.Background())
		if r.Exit != 1 || len(c.Acts) != 1 || r.Records[0].Outcome != record.Failed {
			t.Errorf("exit %d, actions %v", r.Exit, c.Acts)
		}
	})

	t.Run("one-record-per-operation", func(t *testing.T) {
		c := simulated.New()
		r := c.Runner(t, nil, simulated.Op("one", "config-change"), simulated.Op("two", "acl-change"), simulated.Op("three", "rolling-restart")).Run(context.Background())
		if r.Exit != 0 || len(r.Records) != 3 {
			t.Fatalf("exit %d, %d records: %s", r.Exit, len(r.Records), r.Reason)
		}
		for i, id := range []string{"one", "two", "three"} {
			if v, _ := r.Records[i].OperationID.Value(); v != id || r.Records[i].Outcome != record.Converged {
				t.Errorf("record %d is %v, %s", i, v, r.Records[i].Outcome)
			}
		}
	})
}
