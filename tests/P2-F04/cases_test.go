// Package p2f04 holds the acceptance cases for P2-F04. The inputs of the cases
// that are not about a recorded cluster are written by hand.
package p2f04

import (
	"testing"

	"github.com/MannanSaood/voight/src/checks/acls"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	check := func(t *testing.T, s *snapshot.Snapshot) []finding.Finding { return fixture.Must(t)(acls.Check(s)) }

	t.Run("seed-2-one-record", func(t *testing.T) {
		s, want := fixture.Seeded(t, "seed-2")
		f := fixture.One(t, check(t, s))
		want.Matches(t, f)
		if v, _ := f.Record.Difference.Declared.Value(); v != "absent" {
			t.Errorf("declared = %v", v)
		}
	})

	t.Run("declared-rule-missing", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditACLs(s, func(a []snapshot.ACL) []snapshot.ACL { return a[1:] })
		f := fixture.One(t, check(t, s))
		v, _ := f.Record.Difference.Observed.Value()
		if *f.Record.Key != "strimzi|KafkaUser|kafka|orders-app|acl.allow:read:topic:literal:orders:*|application" || v != "absent" {
			t.Errorf("%s, observed %v", *f.Record.Key, v)
		}
	})

	t.Run("multi-operation-expanded", func(t *testing.T) {
		s := fixture.Healthy()
		users, _, _ := s.Declared.Users.Get()
		rule := users[0].Spec["authorization"].(map[string]any)["acls"].([]any)[0].(map[string]any)
		rule["operations"] = []any{"Read", "Write", "DescribeConfigs"}
		s.Observed.ACLs = snapshot.Got([]snapshot.ACL{})
		n := 0
		for _, op := range []string{"read", "write", "describeconfigs"} {
			n += len(fixture.Find(check(t, s), "acl.allow:"+op+":topic:literal:orders:*"))
		}
		if n != 3 {
			t.Errorf("one rule with three operations gave %d records", n)
		}
	})

	t.Run("prefix-and-literal-differ", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditACLs(s, func(a []snapshot.ACL) []snapshot.ACL { a[2].PatternType = "LITERAL"; return a })
		if d := fixture.Diverged(check(t, s)); len(d) != 2 {
			t.Errorf("%d divergences, want one for each side", len(d))
		}
	})

	t.Run("refused-acls-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("ACLs")
		found := check(t, s)
		// Five declared rules, and one entry for what could not be seen.
		if len(fixture.Diverged(found)) != 0 || len(found) != 6 || len(fixture.Find(found, "acl.undeclared")) != 1 {
			t.Fatalf("%d findings", len(found))
		}
		for _, f := range found {
			if f.Record.Difference.Observed.Reason() != graph.Permission {
				t.Errorf("%s: %v", *f.Record.Key, f.Record.Difference.Observed)
			}
		}
	})

	fixture.HealthyZero(t, acls.Check)
}
