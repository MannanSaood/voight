// Package p4f04 holds the acceptance cases for P4-F04, on handwritten snapshots.
// No step has been run on a cluster.
package p4f04

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	p := sample.Upgrade(t)
	step := p.Steps[0]
	before := checkpoint.State{Snapshot: sample.At("1.3.1", "4.3.2")}
	after := func() *snapshot.Snapshot { return sample.At("1.4.0", "4.3.2") }
	judge := func(t *testing.T, s build.Step, a checkpoint.State, want, why string) *checkpoint.Result {
		t.Helper()
		r, err := checkpoint.Judge(s, before, a)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(r)
		if err := contract.Matches("../../contracts/checkpoint.schema.json", b); err != nil {
			t.Error(err)
		}
		if r.Result != want || !strings.Contains(strings.Join(r.Reasons, "\n"), why) || (len(r.Reasons) == 0) != (want == checkpoint.Met) {
			t.Errorf("%s, %q; want %s, %q", r.Result, r.Reasons, want, why)
		}
		return r
	}

	t.Run("clean-step-met", func(t *testing.T) {
		judge(t, step, checkpoint.State{Snapshot: after()}, checkpoint.Met, "")
		judge(t, p.Steps[1], checkpoint.State{Snapshot: after(), Versions: sample.Running("4.4.0")}, checkpoint.Met, "")
	})

	t.Run("divergence-stops-run", func(t *testing.T) {
		r := judge(t, step, checkpoint.State{Snapshot: fixture.Seed(after(), 1)}, checkpoint.NotMet, "Verify finds a difference")
		if len(r.Divergences) != 1 {
			t.Errorf("%v", r.Divergences)
		}
	})

	t.Run("version-not-reached", func(t *testing.T) {
		judge(t, step, before, checkpoint.NotMet, "runs 1.3.1")
		judge(t, p.Steps[1], checkpoint.State{Snapshot: after(), Versions: sample.Running("4.3.2")}, checkpoint.NotMet, "runs 4.3.2")
		// What the Kafka resource asks for is not what the brokers run.
		judge(t, p.Steps[1], checkpoint.State{Snapshot: sample.At("1.4.0", "4.4.0")}, checkpoint.Unknown, "running version of kafka was not read")
	})

	t.Run("consumer-lost-from-edge", func(t *testing.T) {
		// A new CA appeared, and the consumer started before it.
		change := func(via string) *snapshot.Snapshot {
			s := after()
			made := fixture.At.Add(-time.Hour)
			chain := fixture.Chain(made, fixture.At.AddDate(1, 0, 0))
			chain[0].Serial = "12"
			fixture.SetChain(s, snapshot.Got(chain))
			fixture.EditPods(s, func(v []snapshot.Pod) []snapshot.Pod {
				return append(v[:len(v)-1], fixture.Consumer("orders-app", "10.0.0.20", via, fixture.At.AddDate(0, -1, 0)))
			})
			return s
		}
		judge(t, step, checkpoint.State{Snapshot: change(snapshot.ViaEnv)}, checkpoint.NotMet, "orders-app does not trust")
		judge(t, step, checkpoint.State{Snapshot: change(snapshot.ViaVolume)}, checkpoint.Unknown, "orders-app trusts")
		gone := after()
		fixture.EditPods(gone, func(v []snapshot.Pod) []snapshot.Pod { return v[:len(v)-1] })
		judge(t, step, checkpoint.State{Snapshot: gone}, checkpoint.NotMet, "orders-app no longer uses")
		// A rotation that changed nothing did not happen.
		turn := build.Step{ID: "rotate-strimzi-managed-ca", Engine: "strimzi-managed-ca", Operation: build.Rotation, From: "1.3.1", To: "1.3.1"}
		judge(t, turn, before, checkpoint.NotMet, "old certificate")
	})

	t.Run("newly-unverifiable-gives-unknown", func(t *testing.T) {
		s := after()
		s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls")
		if r := judge(t, step, checkpoint.State{Snapshot: s}, checkpoint.Unknown, "cannot be now"); len(r.UnverifiableNew) == 0 {
			t.Error("nothing is listed")
		}

		// The bound decides, and an unknown one never gives not_met.
		wait := func(l checkpoint.Limit, take func() (checkpoint.State, error)) (*checkpoint.Result, int, error) {
			clock, takes := fixture.At, 0
			r, err := checkpoint.Wait(context.Background(), step, before, func(context.Context) (checkpoint.State, error) {
				takes++
				clock = clock.Add(40 * time.Second)
				return take()
			}, l, time.Millisecond, func() time.Time { return clock })
			return r, takes, err
		}
		old := func() (checkpoint.State, error) { return before, nil }
		bound := int64(100)
		if r, n, err := wait(checkpoint.Limit{Seconds: &bound, Text: "100 seconds"}, old); err != nil || r.Result != checkpoint.NotMet || n != 3 || r.WaitedSeconds != 120 || r.Bound != "100 seconds" {
			t.Errorf("%+v, %d times, %v", r, n, err)
		}
		if r, _, err := wait(checkpoint.Limit{Text: "no formula", MaxWait: 60}, old); err != nil || r.Result != checkpoint.Unknown || !slices.Contains(r.Reasons, "bound unknown: no formula") {
			t.Errorf("%+v, %v", r, err)
		}
		if _, n, err := wait(checkpoint.Limit{Text: "no formula"}, old); !errors.Is(err, checkpoint.ErrNoLimit) || n != 0 {
			t.Errorf("%d times, %v", n, err)
		}
		if r, _, err := wait(checkpoint.Limit{Seconds: &bound, Text: "x"}, func() (checkpoint.State, error) { return checkpoint.State{}, errors.New("no answer") }); err != nil || r.Result != checkpoint.Unknown {
			t.Errorf("%+v, %v", r, err)
		}
	})

	t.Run("healthy-baseline-zero-divergence", func(t *testing.T) {
		if _, err := checkpoint.Judge(step, checkpoint.State{Snapshot: fixture.Seed(sample.At("1.3.1", "4.3.2"), 1)}, before); err == nil {
			t.Error("a baseline with a difference was accepted")
		}
		r := judge(t, step, checkpoint.State{Snapshot: after()}, checkpoint.Met, "")
		if len(r.Divergences)+len(r.UnverifiableNew) != 0 || len(r.Identity.Before) != 1 || len(r.Identity.After) != 1 || !r.Identity.After[0].Serial.IsKnown() {
			t.Errorf("%+v", r)
		}
		if f := r.VersionsObserved[build.Kafka]; f.IsKnown() || f.Reason() != graph.NoEngineSignal {
			t.Errorf("%+v", f)
		}
	})
}
