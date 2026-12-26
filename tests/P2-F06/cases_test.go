// Package p2f06 holds the acceptance cases for P2-F06. The inputs of the cases
// that are not about a recorded cluster are written by hand.
package p2f06

import (
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/checks/replication"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("broker-stopped-one-record-per-partition", func(t *testing.T) {
		if fixture.Recording() {
			fixture.Script(t, "tests/P2-F06/live/stop-broker")
			s := fixture.Take(t)
			for end := time.Now().Add(5 * time.Minute); behind(s) == 0 && time.Now().Before(end); s = fixture.Take(t) {
			}
			fixture.Record(t, s, "tests", "P2-F06", "broker-stopped.json")
			fixture.Script(t, "tests/P2-F06/live/wait-healthy")
		}
		s := fixture.Recorded(t, "tests", "P2-F06", "broker-stopped.json")
		affected := behind(s)
		if d := fixture.Diverged(fixture.Must(t)(replication.Check(s))); affected == 0 || len(d) != affected {
			t.Errorf("%d records for %d partitions", len(d), affected)
		}
	})

	t.Run("no-leader-reported", func(t *testing.T) {
		s := fixture.Healthy()
		partition(s, 1).Leader = -1
		if f := fixture.One(t, fixture.Must(t)(replication.Check(s))); *f.Record.Key != "strimzi|KafkaTopic|kafka|orders|partition.1.leader|application" {
			t.Errorf("%s", *f.Record.Key)
		}
	})

	t.Run("order-ignored", func(t *testing.T) {
		s := fixture.Healthy()
		partition(s, 0).ISR = []int32{2, 1, 0}
		if d := fixture.Diverged(fixture.Must(t)(replication.Check(s))); len(d) != 0 {
			t.Errorf("%s", *d[0].Record.Key)
		}
		partition(s, 0).ISR = []int32{2, 0}
		if f := fixture.One(t, fixture.Must(t)(replication.Check(s))); f.Record.Difference.Field != "partition.0.isr" || len(f.Evidence) != 1 {
			t.Errorf("%+v", f)
		}
	})

	t.Run("refused-topic-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic {
			v[2].Partitions = fixture.Refused[[]snapshot.Partition]("orders")
			return v
		})
		found := fixture.Must(t)(replication.Check(s))
		if len(found) != 1 || found[0].Record.Difference.Field != "partition.*.isr" || found[0].Record.Difference.Observed.Reason() != graph.Permission {
			t.Errorf("%+v", found)
		}
	})

	fixture.HealthyZero(t, replication.Check)
}

// partition returns one partition of topic orders.
// behind counts the partitions with fewer brokers in sync than assigned.
func behind(s *snapshot.Snapshot) int {
	n := 0
	topics, _, _ := s.Observed.Topics.Get()
	for _, topic := range topics {
		partitions, _, _ := topic.Partitions.Get()
		for _, p := range partitions {
			if len(p.ISR) < len(p.Replicas) {
				n++
			}
		}
	}
	return n
}

func partition(s *snapshot.Snapshot, n int) *snapshot.Partition {
	topics, _, _ := s.Observed.Topics.Get()
	p, _, _ := topics[2].Partitions.Get()
	return &p[n]
}
