// Package p4f05 holds the acceptance cases for P4-F05, on handwritten snapshots.
// No rollback has been run on a cluster.
package p4f05

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/plan/rollback"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	p := sample.Upgrade(t)
	step := p.Steps[0]
	met := &checkpoint.Result{Step: step.ID, Result: checkpoint.Met}
	before := checkpoint.State{Snapshot: sample.At("1.3.1", "4.3.2")}
	data := func(found ...string) rollback.Data {
		return rollback.Data{BeforeStep: []string{"m1", "m2"}, AfterStep: []string{"m3"}, Found: snapshot.Got(found)}
	}
	all := data("m1", "m2", "m3")
	judge := func(t *testing.T, s build.Step, cp *checkpoint.Result, after *snapshot.Snapshot, d rollback.Data, result, kept, why string) {
		t.Helper()
		r, err := rollback.Judge(s, cp, before, checkpoint.State{Snapshot: after}, d)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(r)
		if err := contract.Matches("../../contracts/rollback.schema.json", b); err != nil {
			t.Error(err)
		}
		if text := strings.Join(append(r.Reasons, r.Differences...), "\n"); r.Result != result || r.Data != kept || !strings.Contains(text, why) || (result == rollback.Restored) != (text == "") {
			t.Errorf("%s, data %s, %q; want %s, %s, %q", r.Result, r.Data, text, result, kept, why)
		}
	}
	back := func() *snapshot.Snapshot { return sample.At("1.3.1", "4.3.2") }

	t.Run("true-reversible-restored", func(t *testing.T) {
		judge(t, step, met, back(), all, rollback.Restored, rollback.Intact, "")
	})

	t.Run("false-reversible-caught", func(t *testing.T) {
		judge(t, step, met, fixture.Seed(back(), 1), all, rollback.NotRestored, rollback.Intact, "|")
		judge(t, step, met, sample.At("1.4.0", "4.3.2"), all, rollback.NotRestored, rollback.Intact, "runs 1.4.0, and ran 1.3.1")
		moved := back()
		groups, _, _ := moved.Observed.Groups.Get()
		commits, _, _ := groups[0].Commits.Get()
		commits[0].Offset = fixture.Known(50)
		judge(t, step, met, moved, all, rollback.NotRestored, rollback.Intact, "offset.orders.0")
		blind := back()
		blind.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls")
		judge(t, step, met, blind, all, rollback.Unknown, rollback.Intact, "cannot be now")
		// The comparison looks at what the brokers show, and not at this.
		undeclared := back()
		undeclared.Declared.Users = fixture.Refused[[]snapshot.Resource]("KafkaUser resources")
		judge(t, step, met, undeclared, all, rollback.Unknown, rollback.Intact, "cannot be now")
		unseen := back()
		unseen.Cluster.StrimziVersion = fixture.Unknown(graph.Permission, "operator image")
		judge(t, step, met, unseen, all, rollback.Unknown, rollback.Intact, "running version of strimzi")
	})

	t.Run("one-way-not-attempted", func(t *testing.T) {
		kafka := p.Steps[1]
		judge(t, kafka, &checkpoint.Result{Step: kafka.ID, Result: checkpoint.Met}, back(), all, rollback.NotAttempted, rollback.Unknown, "one-way: fact kafka-upgrade-to-4.4")
		for name, cp := range map[string]*checkpoint.Result{"missing": nil, "of another step": {Step: kafka.ID, Result: checkpoint.Met}, "not met": {Step: step.ID, Result: checkpoint.NotMet}, "unknown": {Step: step.ID, Result: checkpoint.Unknown}} {
			r, err := rollback.Skip(step, cp)
			if err != nil || r == nil || r.Result != rollback.NotAttempted {
				t.Errorf("%s: %+v, %v", name, r, err)
			}
		}
	})

	t.Run("new-data-lost-is-not-restored", func(t *testing.T) {
		judge(t, step, met, back(), data("m1", "m2"), rollback.NotRestored, rollback.Lost, "1 of 3 test messages are gone")
		unread := all
		unread.Found = fixture.Refused[[]string]("messages")
		judge(t, step, met, back(), unread, rollback.Unknown, rollback.Unknown, "could not be read")
	})

	t.Run("consumer-off-edge-after-rollback", func(t *testing.T) {
		after := back()
		chain := fixture.Chain(fixture.At.Add(-time.Hour), fixture.At.AddDate(1, 0, 0))
		chain[0].Serial, chain[1].Serial = "12", "11"
		fixture.SetChain(after, snapshot.Got(chain))
		consumer := func(started time.Time) {
			fixture.EditPods(after, func(v []snapshot.Pod) []snapshot.Pod {
				return append(v[:len(v)-1], fixture.Consumer("orders-app", "10.0.0.20", snapshot.ViaEnv, started))
			})
		}
		consumer(fixture.At.AddDate(0, -1, 0))
		judge(t, step, met, after, all, rollback.NotRestored, rollback.Intact, "identity.tls.consumer")
		// A new certificate that every client trusts is no difference.
		consumer(fixture.At.Add(-time.Minute))
		judge(t, step, met, after, all, rollback.Restored, rollback.Intact, "")
	})

	t.Run("healthy-after-rollback-zero-divergence", func(t *testing.T) {
		r, err := rollback.Judge(step, met, before, checkpoint.State{Snapshot: back()}, all)
		if err != nil || len(r.Differences) != 0 || len(r.Identity) != 1 || r.Identity[0] != "listener tls, kafka/orders-app: trusted" {
			t.Errorf("%+v, %v", r, err)
		}
	})
}
