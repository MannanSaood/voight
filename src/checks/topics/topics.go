// Package topics compares each KafkaTopic with the topic on the brokers.
package topics

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

const kind = "KafkaTopic"

// Check returns one finding for each difference, and for each thing that could
// not be compared.
func Check(s *snapshot.Snapshot) ([]finding.Finding, error) {
	l := finding.New(s)
	declared, why, ok := s.Declared.Topics.Get()
	if !ok {
		l.Add(kind, l.Undeclared("*"), nil, "exists", record.Application, why, finding.Unknown(why.Reason(), "KafkaTopic resources"))
		return l.Done()
	}
	observed, whyNot, topicsRead := s.Observed.Topics.Get()
	onBroker := map[string]snapshot.Topic{}
	for _, t := range observed {
		onBroker[t.Name] = t
	}

	claimed := map[string]bool{}
	for _, r := range declared {
		name := Name(r)
		claimed[name] = true
		if r.Annotations["strimzi.io/managed"] == "false" {
			l.Add(kind, r.Name, &r.Generation, "exists", record.Application,
				finding.Unknown(graph.NotDeclarable, "the resource is marked as not managed"), finding.Unknown(graph.NotProbed, "topic"))
			continue
		}
		if !topicsRead {
			l.Add(kind, r.Name, &r.Generation, "exists", record.Application, present(), whyNot)
			unreadable(l, r, whyNot)
			compareConfig(l, s, r, name)
			continue
		}
		t, found := onBroker[name]
		if !found {
			l.Add(kind, r.Name, &r.Generation, "exists", record.Application, present(), finding.Absent("describeTopics"))
			continue
		}
		if partitions, whyNot, ok := t.Partitions.Get(); ok {
			comparePartitions(l, r, partitions)
		} else {
			unreadable(l, r, whyNot)
		}
		compareConfig(l, s, r, name)
	}

	for _, t := range observed {
		if !claimed[t.Name] && !t.Internal {
			l.Add(kind, l.Undeclared(t.Name), nil, "exists", record.Application,
				finding.Unknown(graph.NotDeclarable, "a KafkaTopic for this topic"), finding.Known("present", "describeTopics"))
		}
	}
	return l.Done()
}

// Name is the topic that a KafkaTopic declares: spec.topicName, or the
// resource's own name if that is not set.
func Name(r snapshot.Resource) string {
	if name, ok := r.Spec["topicName"].(string); ok && name != "" {
		return name
	}
	return r.Name
}

func present() graph.Fact { return finding.Known("present", "KafkaTopic") }

// unreadable lists the declared fields that need the topic's description.
func unreadable(l *finding.List, r snapshot.Resource, why graph.Fact) {
	for _, f := range [][2]string{{"partitions", "partitions"}, {"replicationFactor", "replicas"}} {
		if n := r.Spec[f[1]]; n != nil {
			l.Add(kind, r.Name, &r.Generation, f[0], record.Application, finding.Known(n, "KafkaTopic spec."+f[1]), why)
		}
	}
}

func comparePartitions(l *finding.List, r snapshot.Resource, partitions []snapshot.Partition) {
	if n := r.Spec["partitions"]; n != nil && fmt.Sprint(n) != strconv.Itoa(len(partitions)) {
		l.Add(kind, r.Name, &r.Generation, "partitions", record.Application,
			finding.Known(n, "KafkaTopic spec.partitions"), finding.Known(len(partitions), "describeTopics"))
	}

	n := r.Spec["replicas"]
	if n == nil {
		return
	}
	// The partitions of one topic can have different numbers of replicas.
	var factors []int
	for _, p := range partitions {
		if !slices.Contains(factors, len(p.Replicas)) {
			factors = append(factors, len(p.Replicas))
		}
	}
	slices.Sort(factors)
	var observed any = factors
	if len(factors) == 1 {
		if fmt.Sprint(n) == strconv.Itoa(factors[0]) {
			return
		}
		observed = factors[0]
	}
	l.Add(kind, r.Name, &r.Generation, "replicationFactor", record.Application,
		finding.Known(n, "KafkaTopic spec.replicas"), finding.Known(observed, "describeTopics"))
}

func compareConfig(l *finding.List, s *snapshot.Snapshot, r snapshot.Resource, topic string) {
	config, _ := r.Spec["config"].(map[string]any)
	declared := map[string]graph.Fact{}
	var names []string
	for name, v := range config {
		if v != nil { // a null in a manifest declares nothing
			declared[name] = finding.Known(v, "KafkaTopic spec.config")
			names = append(names, name)
		}
	}
	slices.Sort(names)

	entries, why, ok := entriesOf(s, topic)
	if !ok {
		for _, name := range names {
			l.Add(kind, r.Name, &r.Generation, "config."+name, record.Application, declared[name], why)
		}
		if len(names) == 0 {
			// Nothing is declared, but an override could not be ruled out.
			l.Add(kind, r.Name, &r.Generation, "config.*", record.Application, finding.Absent("KafkaTopic spec.config"), why)
		}
		return
	}

	onBroker := map[string]snapshot.Config{}
	for _, e := range entries {
		onBroker[e.Name] = e
	}
	for _, name := range names {
		e, found := onBroker[name]
		if !found {
			l.Add(kind, r.Name, &r.Generation, "config."+name, record.Application, declared[name], finding.Absent("describeConfigs"))
			continue
		}
		observed := e.Value
		if e.Source == "" {
			observed = finding.Unknown(graph.NoEngineSignal, "the source of the value")
		}
		if v, known := observed.Value(); !known || !equal(name, config[name], v) {
			l.Add(kind, r.Name, &r.Generation, "config."+name, record.Application, declared[name], observed, "source of the broker's value: "+e.Source)
		}
	}
	for _, e := range entries {
		if _, isDeclared := declared[e.Name]; !isDeclared && e.Source == snapshot.SourceTopic {
			l.Add(kind, r.Name, &r.Generation, "config."+e.Name, record.Application, finding.Absent("KafkaTopic spec.config"), e.Value,
				"the value is set on the topic, and is not a broker default")
		}
	}
}

func entriesOf(s *snapshot.Snapshot, topic string) ([]snapshot.Config, graph.Fact, bool) {
	configs, why, ok := s.Observed.Configs.Get()
	if !ok {
		return nil, why, false
	}
	for _, c := range configs {
		if c.Topic == topic {
			return c.Entries.Get()
		}
	}
	return nil, finding.Unknown(graph.NotProbed, "configuration of topic "+topic), false
}

// equal compares two values as the broker reads them. A manifest may write a
// number as text, or in another form.
func equal(name string, declared, observed any) bool {
	a, b := text(declared), text(observed)
	if strings.EqualFold(a, b) && (a == b || strings.EqualFold(a, "true") || strings.EqualFold(a, "false")) {
		return true
	}
	x, errX := strconv.ParseInt(a, 10, 64)
	y, errY := strconv.ParseInt(b, 10, 64)
	if errX == nil && errY == nil {
		return x == y
	}
	f, errF := strconv.ParseFloat(a, 64)
	g, errG := strconv.ParseFloat(b, 64)
	if errF == nil && errG == nil {
		return f == g
	}
	if name == "cleanup.policy" { // a list whose order has no meaning
		p, q := strings.Split(strings.ReplaceAll(a, " ", ""), ","), strings.Split(strings.ReplaceAll(b, " ", ""), ",")
		slices.Sort(p)
		slices.Sort(q)
		return slices.Equal(p, q)
	}
	return false
}

func text(v any) string {
	switch v := v.(type) {
	case json.Number:
		return v.String()
	case []any:
		parts := make([]string, len(v))
		for i, x := range v {
			parts[i] = text(x)
		}
		return strings.Join(parts, ",")
	default:
		return strings.TrimSpace(fmt.Sprint(v))
	}
}
