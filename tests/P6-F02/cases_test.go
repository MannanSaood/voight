// Package p6f02 holds the acceptance cases for P6-F02. The snapshots are
// handwritten. No cluster has been restored.
package p6f02

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	t.Run("full-restore-equivalent", func(t *testing.T) {
		r := compare(t, sample.Restored(), sample.Messages())
		want(t, r, equivalence.Equivalent)
		if lost, _ := r.Messages.AfterBackupLost.Value(); fmt.Sprint(lost) != "2" || r.Messages.Expected != 3 {
			t.Errorf("%+v", r.Messages)
		}
		if len(r.Offsets) != 3 || len(r.Identity) != 1 || r.Identity[0].Owner.IsKnown() {
			t.Errorf("%+v, %+v", r.Offsets, r.Identity)
		}
	})

	t.Run("missing-acl", func(t *testing.T) {
		after := sample.Restored()
		fixture.EditACLs(after, func(a []snapshot.ACL) []snapshot.ACL { return a[1:] })
		// The rule is gone from the brokers, and KafkaUser still asks for it.
		want(t, compare(t, after, sample.Messages()), equivalence.NotEquivalent, "strimzi|KafkaUser|kafka|orders-app|acl.allow:read:topic:literal:orders:*|application")
		// It is gone from both, so the restored cluster agrees with itself.
		users, _, _ := after.Declared.Users.Get()
		rules := users[0].Spec["authorization"].(map[string]any)["acls"].([]any)
		rules[0].(map[string]any)["operations"] = []any{"Describe"}
		want(t, compare(t, after, sample.Messages()), equivalence.NotEquivalent, "strimzi|KafkaUser|kafka|orders-app|acl.allow:read:topic:literal:orders:*|application")
	})

	t.Run("offset-moved", func(t *testing.T) {
		for name, edit := range map[string]func([]snapshot.Commit) []snapshot.Commit{
			"earlier": func(c []snapshot.Commit) []snapshot.Commit { c[1].Offset = fixture.Known(40); return c },
			"later":   func(c []snapshot.Commit) []snapshot.Commit { c[1].Offset = fixture.Known(101); return c },
			"absent":  func(c []snapshot.Commit) []snapshot.Commit { return append(c[:1], c[2]) },
		} {
			after := sample.Restored()
			commits(after, edit)
			r := compare(t, after, sample.Messages())
			if len(r.Differences) != 1 || r.Result != equivalence.NotEquivalent || r.Differences[0].Difference.Field != "offset.orders.1" {
				t.Fatalf("%s: %s, %v", name, r.Result, keys(r))
			}
			if d := r.Differences[0].Difference; !d.Declared.IsKnown() || !d.Observed.IsKnown() {
				t.Errorf("%s: %+v", name, d)
			}
		}
	})

	t.Run("message-missing", func(t *testing.T) {
		m := sample.Messages()
		m.Found = snapshot.Got([]string{"m1", "m3", "m4"})
		r := compare(t, sample.Restored(), m)
		want(t, r, equivalence.NotEquivalent)
		if lost, _ := r.Messages.AfterBackupLost.Value(); !slices.Equal(r.Messages.Missing, []string{"m2"}) || fmt.Sprint(lost) != "1" {
			t.Errorf("%+v", r.Messages)
		}
	})

	t.Run("consumer-off-edge", func(t *testing.T) {
		const key = "strimzi|Kafka|kafka|my-cluster|identity.tls.consumer|consumer:kafka/orders-app"
		after := sample.Restored()
		consumer := func(started time.Time, via string) {
			fixture.EditPods(after, func(p []snapshot.Pod) []snapshot.Pod {
				return append(p[:len(p)-1], fixture.Consumer("orders-app", "10.0.1.20", via, started))
			})
		}
		consumer(fixture.At, snapshot.ViaEnv) // before the new CA
		r := compare(t, after, sample.Messages())
		want(t, r, equivalence.NotEquivalent, key)
		if slices.ContainsFunc(r.Accepted, func(a equivalence.Accepted) bool { return a.What == "CA of listener tls" }) {
			t.Error("the new CA was accepted")
		}
		// It cannot be shown which certificate this one uses.
		consumer(fixture.At, snapshot.ViaVolume)
		want(t, compare(t, after, sample.Messages()), equivalence.Unknown, key)
		// It did not come back at all.
		fixture.EditPods(after, func(p []snapshot.Pod) []snapshot.Pod { return p[:len(p)-1] })
		want(t, compare(t, after, sample.Messages()), equivalence.NotEquivalent, key)
	})

	t.Run("new-ca-all-consumers-accepted", func(t *testing.T) {
		r := compare(t, sample.Restored(), sample.Messages())
		want(t, r, equivalence.Equivalent)
		var what []string
		for _, a := range r.Accepted {
			if a.Why == "" {
				t.Errorf("%s has no reason", a.What)
			}
			what = append(what, a.What)
		}
		if !slices.Equal(what, []string{"CA of listener tls", "timestamps", "certificate serials"}) {
			t.Errorf("accepted %q", what)
		}
	})

	t.Run("unknown-offset-gives-unknown", func(t *testing.T) {
		after := sample.Restored()
		commits(after, func(c []snapshot.Commit) []snapshot.Commit {
			c[0].Offset = fixture.Unknown(graph.Permission, "offset")
			return c
		})
		r := compare(t, after, sample.Messages())
		want(t, r, equivalence.Unknown, "strimzi|ConsumerGroup|kafka|my-cluster:orders-1|offset.orders.0|application")
		// A real difference still decides.
		fixture.EditACLs(after, func(a []snapshot.ACL) []snapshot.ACL { return a[1:] })
		if r := compare(t, after, sample.Messages()); r.Result != equivalence.NotEquivalent {
			t.Errorf("%s", r.Result)
		}
	})

	t.Run("healthy-self-comparison", func(t *testing.T) {
		m := sample.Messages()
		m.AfterBackup = nil
		r, err := equivalence.Compare(fixture.Healthy(), fixture.Healthy(), m)
		if err != nil {
			t.Fatal(err)
		}
		want(t, r, equivalence.Equivalent)
		if len(r.Accepted) != 0 {
			t.Errorf("accepted %v", r.Accepted)
		}
	})
}

func commits(s *snapshot.Snapshot, edit func([]snapshot.Commit) []snapshot.Commit) {
	groups, _, _ := s.Observed.Groups.Get()
	c, _, _ := groups[0].Commits.Get()
	groups[0].Commits = snapshot.Got(edit(c))
}

func compare(t *testing.T, after *snapshot.Snapshot, m equivalence.Messages) *equivalence.Result {
	t.Helper()
	r, err := equivalence.Compare(fixture.Healthy(), after, m)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches("../../contracts/equivalence.schema.json", b); err != nil {
		t.Error(err)
	}
	return r
}

func keys(r *equivalence.Result) []string {
	out := []string{}
	for _, d := range r.Differences {
		out = append(out, *d.Key)
		if d.Outcome == record.Converged {
			out = append(out, "converged")
		}
	}
	return out
}

func want(t *testing.T, r *equivalence.Result, result string, differences ...string) {
	t.Helper()
	if r.Result != result || !slices.Equal(keys(r), append([]string{}, differences...)) {
		t.Errorf("%s with %q\nwant %s with %q", r.Result, keys(r), result, differences)
	}
}
