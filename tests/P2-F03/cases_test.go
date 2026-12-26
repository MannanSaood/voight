// Package p2f03 holds the acceptance cases for P2-F03. The inputs of the cases
// that are not about a recorded cluster are written by hand.
package p2f03

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	check := func(t *testing.T, s *snapshot.Snapshot) []finding.Finding { return fixture.Must(t)(topics.Check(s)) }

	t.Run("seed-1-one-record", func(t *testing.T) {
		s, want := fixture.Seeded(t, "seed-1")
		first, second := fixture.One(t, check(t, s)), fixture.One(t, check(t, s))
		want.Matches(t, first)
		if *first.Record.Key != *second.Record.Key {
			t.Error("the key changed between two runs")
		}
	})

	t.Run("missing-topic", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic { return v[1:] }) // without Payments_v1
		f := fixture.One(t, check(t, s))
		// The topic's name on the broker differs from the resource's name.
		if f.Record.Difference.Field != "exists" || f.Record.Resource.Name != "payments" {
			t.Errorf("%s", *f.Record.Key)
		}
	})

	t.Run("partition-difference", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic {
			p, _, _ := v[2].Partitions.Get()
			p[0].Replicas = p[0].Replicas[:2]
			v[2].Partitions = snapshot.Got(p[:2])
			return v
		})
		d := fixture.Diverged(check(t, s))
		if len(d) != 2 || len(fixture.Find(d, "partitions")) != 1 || len(fixture.Find(d, "replicationFactor")) != 1 {
			t.Errorf("%d divergences", len(d))
		}
	})

	t.Run("inherited-default-clean", func(t *testing.T) {
		s := fixture.Healthy()
		for _, source := range []string{"DEFAULT_CONFIG", "STATIC_BROKER_CONFIG", "DYNAMIC_DEFAULT_BROKER_CONFIG"} {
			fixture.SetConfig(s, "segment.bytes", "1", source)
			if d := fixture.Diverged(check(t, s)); len(d) != 0 {
				t.Errorf("%s was reported: %s", source, *d[0].Record.Key)
			}
		}
		fixture.SetConfig(s, "segment.bytes", "1", snapshot.SourceTopic)
		if f := fixture.One(t, check(t, s)); f.Record.Difference.Field != "config.segment.bytes" {
			t.Errorf("%s", *f.Record.Key)
		}
	})

	t.Run("same-value-two-spellings-clean", func(t *testing.T) {
		for _, x := range []struct {
			name             string
			declared         any
			observed         string
			sameAsTheBrokers bool
		}{
			{"retention.ms", json.Number("604800000"), "604800000", true},
			{"retention.ms", "0604800000", "604800000", true},
			{"min.cleanable.dirty.ratio", json.Number("0.50"), "0.5", true},
			{"unclean.leader.election.enable", true, "true", true},
			{"cleanup.policy", "compact, delete", "delete,compact", true},
			{"compression.type", "ZSTD", "zstd", false},
			{"retention.ms", json.Number("9007199254740993"), "9007199254740992", false},
		} {
			s := fixture.Healthy()
			declared, _, _ := s.Declared.Topics.Get()
			declared[0].Spec["config"].(map[string]any)[x.name] = x.declared
			fixture.SetConfig(s, x.name, x.observed, snapshot.SourceTopic)
			if clean := len(fixture.Diverged(check(t, s))) == 0; clean != x.sameAsTheBrokers {
				t.Errorf("%s: %v and %q: clean is %v", x.name, x.declared, x.observed, clean)
			}
		}
	})

	t.Run("refused-config-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("settings")
		found := check(t, s)
		got := fixture.Find(found, "config.retention.ms")
		if len(fixture.Diverged(found)) != 0 || len(got) != 1 || got[0].Record.Outcome != record.Unverifiable || got[0].Record.Difference.Observed.Reason() != graph.Permission {
			t.Errorf("%+v", got)
		}
	})

	t.Run("only-undeclared-user-topics-listed", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.EditTopics(s, func(v []snapshot.Topic) []snapshot.Topic {
			return append(v, snapshot.Topic{Name: "stray", Partitions: v[0].Partitions})
		})
		var listed []string
		for _, f := range fixture.Find(check(t, s), "exists") {
			listed = append(listed, string(f.Record.Difference.Side)+" "+f.Record.Resource.Name)
			if f.Record.Outcome != record.Unverifiable {
				t.Errorf("%s is %s", *f.Record.Key, f.Record.Outcome)
			}
		}
		if len(listed) != 1 || !strings.Contains(listed[0], "stray") { // and not __consumer_offsets
			t.Errorf("listed %v", listed)
		}
	})

	t.Run("unknown-source-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.SetConfig(s, "retention.ms", "604800000", "")
		found := check(t, s)
		got := fixture.Find(found, "config.retention.ms")
		if len(fixture.Diverged(found)) != 0 || len(got) != 1 || got[0].Record.Difference.Observed.Reason() != graph.NoEngineSignal {
			t.Errorf("%+v", got)
		}
	})

	fixture.HealthyZero(t, topics.Check)
}
