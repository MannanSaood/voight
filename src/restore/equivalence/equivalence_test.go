package equivalence_test

import (
	"testing"

	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func compare(t *testing.T, before, after *snapshot.Snapshot, m equivalence.Messages) *equivalence.Result {
	t.Helper()
	r, err := equivalence.Compare(before, after, m)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Whatever could not be read, on either side, is never called equivalent, and
// never a difference either.
func TestAnyRefusedPartGivesUnknown(t *testing.T) {
	for name, refuse := range map[string]func(*snapshot.Snapshot){
		"topics": func(s *snapshot.Snapshot) { s.Observed.Topics = fixture.Refused[[]snapshot.Topic]("topics") },
		"partitions": func(s *snapshot.Snapshot) {
			fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic {
				v[2].Partitions = fixture.Refused[[]snapshot.Partition]("partitions")
				return v
			})
		},
		"configs": func(s *snapshot.Snapshot) { s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("configs") },
		"one topic's settings": func(s *snapshot.Snapshot) {
			c, _, _ := s.Observed.Configs.Get()
			c[1].Entries = fixture.Refused[[]snapshot.Config]("settings")
		},
		"source of a setting": func(s *snapshot.Snapshot) { fixture.SetConfig(s, "retention.ms", "604800000", "") },
		"acls":                func(s *snapshot.Snapshot) { s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls") },
		"groups":              func(s *snapshot.Snapshot) { s.Observed.Groups = fixture.Refused[[]snapshot.Group]("groups") },
		"commits": func(s *snapshot.Snapshot) {
			g, _, _ := s.Observed.Groups.Get()
			g[0].Commits = fixture.Refused[[]snapshot.Commit]("commits")
		},
		"listeners": func(s *snapshot.Snapshot) { s.Observed.Listeners = fixture.Refused[[]snapshot.Listener]("listeners") },
		"chain":     func(s *snapshot.Snapshot) { fixture.SetChain(s, fixture.Refused[[]snapshot.Certificate]("chain")) },
	} {
		for side := range 2 {
			before, after := fixture.Healthy(), sample.Restored()
			refuse([]*snapshot.Snapshot{before, after}[side])
			r := compare(t, before, after, sample.Messages())
			if r.Result != equivalence.Unknown {
				t.Errorf("%s, side %d: %s", name, side, r.Result)
			}
			for _, d := range r.Differences {
				if d.Outcome != record.Unverifiable {
					t.Errorf("%s, side %d: %s is %s", name, side, *d.Key, d.Outcome)
				}
			}
		}
	}
	after := sample.Restored()
	after.Observed.Pods = fixture.Refused[[]snapshot.Pod]("pods")
	if r := compare(t, fixture.Healthy(), after, sample.Messages()); r.Result != equivalence.Unknown {
		t.Errorf("pods: %s", r.Result)
	}
	m := sample.Messages()
	m.Found = fixture.Refused[[]string]("messages")
	if r := compare(t, fixture.Healthy(), sample.Restored(), m); r.Result != equivalence.Unknown || r.Messages.AfterBackupLost.IsKnown() {
		t.Errorf("messages: %s", r.Result)
	}
}

func TestEachLossIsADifference(t *testing.T) {
	for name, x := range map[string]struct {
		lose  func(*snapshot.Snapshot)
		field string
	}{
		"a topic with its resource": {func(s *snapshot.Snapshot) {
			fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic { return v[1:] })
			d, _, _ := s.Declared.Topics.Get()
			s.Declared.Topics = snapshot.Got(d[:1])
		}, "exists"},
		"a setting": {func(s *snapshot.Snapshot) {
			fixture.SetConfig(s, "retention.ms", "1000", snapshot.SourceTopic)
			d, _, _ := s.Declared.Topics.Get()
			d[0].Spec["config"] = map[string]any{"retention.ms": 1000}
		}, "config.retention.ms"},
		"a listener": {func(s *snapshot.Snapshot) {
			l, _, _ := s.Observed.Listeners.Get()
			s.Observed.Listeners = snapshot.Got(l[:1])
		}, "identity.tls"},
		"a replica": {func(s *snapshot.Snapshot) {
			fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic {
				p, _, _ := v[2].Partitions.Get()
				p[0].ISR = p[0].ISR[1:]
				return v
			})
		}, "partition.0.isr"},
	} {
		after := sample.Restored()
		x.lose(after)
		r := compare(t, fixture.Healthy(), after, sample.Messages())
		if r.Result != equivalence.NotEquivalent || len(r.Differences) != 1 || r.Differences[0].Difference.Field != x.field {
			var fields []string
			for _, d := range r.Differences {
				fields = append(fields, d.Difference.Field)
			}
			t.Errorf("%s: %s, %v", name, r.Result, fields)
		}
	}
}

// Something new in the restored cluster is a difference as well.
func TestSomethingAddedIsADifference(t *testing.T) {
	after := fixture.Seed(sample.Restored(), 2)
	if r := compare(t, fixture.Healthy(), after, sample.Messages()); r.Result != equivalence.NotEquivalent || len(r.Differences) != 1 {
		t.Errorf("%s, %d differences", r.Result, len(r.Differences))
	}
	after = sample.Restored()
	g, _, _ := after.Observed.Groups.Get()
	c, _, _ := g[0].Commits.Get()
	g[0].Commits = snapshot.Got(append(c, snapshot.Commit{Topic: "orders", Partition: 9, Offset: fixture.Known(1)}))
	if r := compare(t, fixture.Healthy(), after, sample.Messages()); r.Result != equivalence.NotEquivalent || len(r.Differences) != 1 {
		t.Errorf("%s, %d differences", r.Result, len(r.Differences))
	}
}

func TestAnotherAssignmentIsAccepted(t *testing.T) {
	before := fixture.Healthy()
	fixture.EditTopics(before, func(v []snapshot.Topic) []snapshot.Topic {
		p, _, _ := v[2].Partitions.Get()
		p[0].Replicas, p[0].ISR, p[0].Leader = []int32{3, 1, 2}, []int32{1, 2, 3}, 3
		return v
	})
	r := compare(t, before, sample.Restored(), sample.Messages())
	found := false
	for _, a := range r.Accepted {
		found = found || a.What == "partition assignment"
	}
	if r.Result != equivalence.Equivalent || !found {
		t.Errorf("%s, %v", r.Result, r.Accepted)
	}
}

func TestSuperUsersDoNotMakeEveryDrillUnknown(t *testing.T) {
	before, after := fixture.Healthy(), sample.Restored()
	for _, s := range []*snapshot.Snapshot{before, after} {
		k, _, _ := s.Declared.Kafka.Get()
		k.Spec["kafka"].(map[string]any)["authorization"] = map[string]any{"type": "simple", "superUsers": []any{"CN=root"}}
	}
	if r := compare(t, before, after, sample.Messages()); r.Result != equivalence.Equivalent {
		t.Errorf("%s", r.Result)
	}
}

func TestAPrincipalThatIsNotAUserIsUnknown(t *testing.T) {
	before, after := fixture.Healthy(), sample.Restored()
	for _, s := range []*snapshot.Snapshot{before, after} {
		fixture.EditACLs(s, func(a []snapshot.ACL) []snapshot.ACL {
			return append(a, snapshot.ACL{Principal: "Group:ops", Permission: "ALLOW", Operation: "READ", ResourceType: "TOPIC", PatternType: "LITERAL", ResourceName: "orders", Host: "*"})
		})
	}
	if r := compare(t, before, after, sample.Messages()); len(r.Differences) != 2 ||
		r.Differences[0].Outcome != record.Diverged || r.Differences[1].Outcome != record.Unverifiable {
		// The first is Verify's own: nothing in the restored cluster declares it.
		t.Errorf("%s, %d differences", r.Result, len(r.Differences))
	}
	before.Cluster.Name = "other"
	if _, err := equivalence.Compare(before, after, sample.Messages()); err == nil {
		t.Error("two different clusters were compared")
	}
}

// One number cannot say what each partition had, so nothing is claimed.
func TestPartitionsWithDifferentReplicaCounts(t *testing.T) {
	before := fixture.Healthy()
	fixture.EditTopics(before, func(v []snapshot.Topic) []snapshot.Topic {
		p, _, _ := v[2].Partitions.Get()
		p[2].Replicas, p[2].ISR = p[2].Replicas[:2], p[2].Replicas[:2]
		return v
	})
	if r := compare(t, before, sample.Restored(), sample.Messages()); r.Result != equivalence.Unknown || len(r.Differences) != 1 || r.Differences[0].Outcome != record.Unverifiable {
		t.Errorf("%s, %d differences", r.Result, len(r.Differences))
	}
}

func TestTheCAThatSignedTheListenerIsCompared(t *testing.T) {
	before, after := fixture.Healthy(), sample.Restored()
	for _, s := range []*snapshot.Snapshot{before, after} {
		l, _, _ := s.Observed.Listeners.Get()
		chain, _, _ := l[1].Chain.Get()
		other := chain[1]
		other.Subject, other.Serial, other.NotBefore = "CN=another", "9", fixture.CAStart
		fixture.SetChain(s, snapshot.Got([]snapshot.Certificate{chain[0], other, chain[1]}))
	}
	if v, _ := compare(t, before, after, sample.Messages()).Identity[0].CAChanged.Value(); v != true {
		t.Errorf("changed: %v", v)
	}
}
