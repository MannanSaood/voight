// Package groups reports consumer groups and their lag. Nothing declares how
// much lag is acceptable, so these are observations and never divergences.
package groups

import (
	"encoding/json"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

type Observation struct {
	Group      string            `json:"group"`
	State      graph.Fact        `json:"state"`
	Members    []snapshot.Member `json:"members"`
	Partitions []Partition       `json:"partitions"`
}

type Partition struct {
	Topic     string     `json:"topic"`
	Partition int32      `json:"partition"`
	Committed graph.Fact `json:"committed"`
	End       graph.Fact `json:"end"`
	Lag       graph.Fact `json:"lag"`
}

// Check returns what each group is doing, and an unverifiable finding for each
// group that could not be read.
func Check(s *snapshot.Snapshot) ([]Observation, []finding.Finding, error) {
	l := finding.New(s)
	refused := func(name string, why graph.Fact) {
		l.Add("ConsumerGroup", l.Undeclared(name), nil, "group", record.Application, finding.Unknown(graph.NotDeclarable, "a resource for this group"), why)
	}
	groups, why, ok := s.Observed.Groups.Get()
	if !ok {
		refused("*", why)
	}

	ends := map[string]map[int32]graph.Fact{}
	topics, _, _ := s.Observed.Topics.Get()
	for _, t := range topics {
		ends[t.Name] = map[int32]graph.Fact{}
		partitions, _, _ := t.Partitions.Get()
		for _, p := range partitions {
			ends[t.Name][p.ID] = p.End
		}
	}

	out := []Observation{}
	for _, g := range groups {
		o := Observation{Group: g.Name, State: g.State, Members: []snapshot.Member{}, Partitions: []Partition{}}
		members, whyMembers, membersRead := g.Members.Get()
		commits, whyCommits, commitsRead := g.Commits.Get()
		if !membersRead {
			refused(g.Name, whyMembers)
		} else if !commitsRead { // one entry for a group is enough
			refused(g.Name, whyCommits)
		}
		o.Members = append(o.Members, members...)
		for _, c := range commits {
			end, found := ends[c.Topic][c.Partition]
			if !found {
				end = finding.Unknown(graph.NoEngineSignal, "end offset")
			}
			o.Partitions = append(o.Partitions, Partition{Topic: c.Topic, Partition: c.Partition, Committed: c.Offset, End: end, Lag: lag(c.Offset, end)})
		}
		out = append(out, o)
	}
	found, err := l.Done()
	return out, found, err
}

func lag(committed, end graph.Fact) graph.Fact {
	c, okC := number(committed)
	e, okE := number(end)
	switch {
	case !okC:
		return finding.Unknown(graph.NoEngineSignal, "committed offset")
	case !okE:
		return finding.Unknown(graph.NoEngineSignal, "end offset")
	case e < c:
		return finding.Unknown(graph.NoEngineSignal, "two offsets read at the same moment")
	}
	return finding.Known(e-c, "end offset minus committed offset")
}

func number(f graph.Fact) (int64, bool) {
	v, _ := f.Value()
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}
