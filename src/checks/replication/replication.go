// Package replication compares the replicas assigned to each partition with
// those in sync.
package replication

import (
	"fmt"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

const kind = "KafkaTopic"

// Check returns one finding for each partition that lacks a replica or a
// leader. Internal topics count as much as any other.
func Check(s *snapshot.Snapshot) ([]finding.Finding, error) {
	l := finding.New(s)
	owners := map[string]*snapshot.Resource{}
	declared, _, _ := s.Declared.Topics.Get()
	for i := range declared {
		owners[topics.Name(declared[i])] = &declared[i]
	}
	unread := func(name string, generation *graph.Fact, why graph.Fact) {
		l.Add(kind, name, generation, "partition.*.isr", record.Application, finding.Unknown(why.Reason(), "assigned replicas"), why)
	}

	observed, why, ok := s.Observed.Topics.Get()
	if !ok {
		unread(l.Undeclared("*"), nil, why)
		return l.Done()
	}
	for _, t := range observed {
		name := l.Undeclared(t.Name)
		var generation *graph.Fact
		if r := owners[t.Name]; r != nil {
			name, generation = r.Name, &r.Generation
		}
		partitions, why, ok := t.Partitions.Get()
		if !ok {
			unread(name, generation, why)
			continue
		}
		for _, p := range partitions {
			if p.Leader < 0 {
				l.Add(kind, name, generation, fmt.Sprintf("partition.%d.leader", p.ID), record.Application,
					finding.Known("present", "Kafka: a partition needs a leader"), finding.Absent("describeTopics"))
			}
			assigned, inSync := sorted(p.Replicas), sorted(p.ISR)
			if !slices.Equal(assigned, inSync) {
				l.Add(kind, name, generation, fmt.Sprintf("partition.%d.isr", p.ID), record.Application,
					finding.Known(assigned, "describeTopics: assigned replicas"), finding.Known(inSync, "describeTopics: in-sync replicas"),
					podsOf(s, assigned, inSync)...)
			}
		}
	}
	return l.Done()
}

// podsOf says how the pods of the missing brokers look. It decides nothing,
// because a ready pod can hold a replica that is behind.
func podsOf(s *snapshot.Snapshot, assigned, inSync []int32) []string {
	pods, _, podsRead := s.Observed.Pods.Get()
	var out []string
	for _, id := range assigned {
		if slices.Contains(inSync, id) {
			continue
		}
		line := fmt.Sprintf("broker %d: no pod found", id)
		if !podsRead {
			line = fmt.Sprintf("broker %d: its pod could not be read", id)
		}
		for _, p := range pods {
			if p.Labels["strimzi.io/cluster"] == s.Cluster.Name && p.Labels["strimzi.io/broker-role"] == "true" && strings.HasSuffix(p.Name, fmt.Sprintf("-%d", id)) {
				line = fmt.Sprintf("broker %d: pod %s, ready: %v", id, p.Name, p.Ready)
			}
		}
		out = append(out, line)
	}
	return out
}

func sorted(ids []int32) []int32 {
	out := append([]int32{}, ids...)
	slices.Sort(out)
	return out
}
