package replay

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
)

// State says whether a condition holds.
type State string

const (
	Met    State = "met"
	NotMet State = "not_met"
	Open   State = "unknown"
)

type verdict struct {
	state  State
	why    string
	reason graph.Reason // for Open
}

func met(ok bool, format string, args ...any) verdict {
	if ok {
		return verdict{state: Met}
	}
	return verdict{state: NotMet, why: fmt.Sprintf(format, args...)}
}

func open(why graph.Fact) verdict {
	return verdict{state: Open, why: "not known: " + why.Missing(), reason: why.Reason()}
}

// rule is what one type of operation needs, and how its result is recognised in
// a snapshot. None of them uses the operator's ready condition.
type rule struct {
	kind      string
	arguments []string
	bound     bound.Operation
	pre       func(op Operation, s *snapshot.Snapshot) verdict
	post      func(op Operation, before, after *snapshot.Snapshot, acted time.Time) verdict
}

// changes makes a rule for an operation whose result is a state: the state must
// not hold before, and must hold after.
func changes(kind string, b bound.Operation, state func(Operation, *snapshot.Snapshot) verdict, arguments ...string) rule {
	return rule{kind: kind, arguments: arguments, bound: b,
		pre: func(op Operation, s *snapshot.Snapshot) verdict {
			v := state(op, s)
			if v.state == Open || v.why == noTarget {
				return v
			}
			return met(v.state == NotMet, "the cluster is already in the wanted state")
		},
		post: func(op Operation, _, s *snapshot.Snapshot, _ time.Time) verdict { return state(op, s) },
	}
}

const noTarget = "the target does not exist"

var rules = map[string]rule{
	"scale":                  scale(),
	"config-change":          changes("KafkaTopic", bound.ConfigChange, setting, "name", "value"),
	"partition-reassignment": changes("KafkaTopic", bound.Reassignment, placement, "partition", "replicas"),
	"acl-change":             changes("KafkaUser", bound.ACLChange, rights, "principal", "operation", "resource_type", "pattern_type", "resource_name", "present"),
	"rolling-restart": {kind: "Kafka", bound: bound.RollingRestart,
		pre: func(_ Operation, s *snapshot.Snapshot) verdict { return brokersReady(s) },
		post: func(_ Operation, _, s *snapshot.Snapshot, acted time.Time) verdict {
			return restarted(s, acted, func(snapshot.Pod) bool { return true })
		}},
	"broker-restart": {kind: "Pod", bound: bound.RollingRestart,
		pre: func(op Operation, s *snapshot.Snapshot) verdict {
			if v := brokersReady(s); v.state != Met {
				return v
			}
			return met(slices.ContainsFunc(brokerPods(s), func(p snapshot.Pod) bool { return p.Name == op.Target.Name }), noTarget)
		},
		post: func(op Operation, _, s *snapshot.Snapshot, acted time.Time) verdict {
			return restarted(s, acted, func(p snapshot.Pod) bool { return p.Name == op.Target.Name })
		}},
	"certificate-rotation": {kind: "Kafka", bound: bound.CertificateRotation,
		pre: func(_ Operation, s *snapshot.Snapshot) verdict {
			_, v := authorities(s)
			return v
		},
		post: func(_ Operation, before, s *snapshot.Snapshot, _ time.Time) verdict {
			old, _ := authorities(before)
			now, v := authorities(s)
			if v.state != Met {
				return v
			}
			for name, serial := range now {
				if old[name] == serial {
					return met(false, "listener %s still presents the old CA certificate", name)
				}
			}
			// One connection shows one broker. The pods show the others.
			generation := map[string]string{}
			for _, p := range brokerPods(before) {
				generation[p.Name] = p.Annotations[caGeneration]
			}
			for _, p := range brokerPods(s) {
				if g := p.Annotations[caGeneration]; g == "" || g == generation[p.Name] || !p.Ready {
					return met(false, "broker %s is not running with the new CA certificate", p.Name)
				}
			}
			return verdict{state: Met}
		}},
	"topic-recreate": {kind: "KafkaTopic", bound: bound.Create,
		pre: func(op Operation, s *snapshot.Snapshot) verdict {
			end, v := endOf(op, s)
			if v.state != Met {
				return v
			}
			return met(end > 0, "the topic is empty, so a new one could not be told from the old one")
		},
		post: func(op Operation, before, s *snapshot.Snapshot, _ time.Time) verdict {
			old, _ := endOf(op, before)
			end, v := endOf(op, s)
			if v.state != Met {
				return v
			}
			return met(end < old, "the topic still ends at offset %d", end)
		}},
}

func brokerPods(s *snapshot.Snapshot) []snapshot.Pod {
	pods, _, _ := s.Observed.Pods.Get()
	var out []snapshot.Pod
	for _, p := range pods {
		if p.Labels["strimzi.io/broker-role"] == "true" && p.Labels["strimzi.io/cluster"] == s.Cluster.Name {
			out = append(out, p)
		}
	}
	return out
}

func brokersReady(s *snapshot.Snapshot) verdict {
	if _, why, ok := s.Observed.Pods.Get(); !ok {
		return open(why)
	}
	pods := brokerPods(s)
	if len(pods) == 0 {
		return met(false, "the cluster has no broker pod")
	}
	for _, p := range pods {
		if !p.Ready {
			return met(false, "pod %s is not ready", p.Name)
		}
	}
	return verdict{state: Met}
}

func restarted(s *snapshot.Snapshot, acted time.Time, wanted func(snapshot.Pod) bool) verdict {
	if v := brokersReady(s); v.state != Met {
		return v
	}
	found := false
	for _, p := range brokerPods(s) {
		if !wanted(p) {
			continue
		}
		for _, c := range p.Containers {
			if c.Name != "kafka" {
				continue
			}
			found = true
			v, known := c.StartedAt.Value()
			if !known {
				return open(c.StartedAt)
			}
			// Kubernetes gives whole seconds.
			if at, err := time.Parse(time.RFC3339, fmt.Sprint(v)); err != nil || at.Before(acted.Truncate(time.Second)) {
				return met(false, "pod %s has not restarted", p.Name)
			}
		}
	}
	return met(found, noTarget)
}

// scale is done when every broker is there and ready. Kafka lists a new broker
// before its pod is ready.
func scale() rule {
	r := changes("KafkaNodePool", bound.RollingRestart, brokerCount, "brokers")
	r.post = func(op Operation, _, s *snapshot.Snapshot, _ time.Time) verdict {
		if v := brokerCount(op, s); v.state != Met {
			return v
		}
		return brokersReady(s)
	}
	return r
}

func brokerCount(op Operation, s *snapshot.Snapshot) verdict {
	brokers, why, ok := s.Observed.Brokers.Get()
	if !ok {
		return open(why)
	}
	want, _ := integer(op.Arguments["brokers"])
	return met(int64(len(brokers)) == want, "there are %d brokers, want %d", len(brokers), want)
}

// topicOf returns the topic's name on the brokers.
func topicOf(op Operation, s *snapshot.Snapshot) (string, verdict) {
	declared, why, ok := s.Declared.Topics.Get()
	if !ok {
		return "", open(why)
	}
	for _, r := range declared {
		if r.Name == op.Target.Name {
			return topics.Name(r), verdict{state: Met}
		}
	}
	return "", met(false, noTarget)
}

func setting(op Operation, s *snapshot.Snapshot) verdict {
	topic, v := topicOf(op, s)
	if v.state != Met {
		return v
	}
	configs, why, ok := s.Observed.Configs.Get()
	if !ok {
		return open(why)
	}
	name := fmt.Sprint(op.Arguments["name"])
	for _, c := range configs {
		if c.Topic != topic {
			continue
		}
		entries, why, ok := c.Entries.Get()
		if !ok {
			return open(why)
		}
		for _, e := range entries {
			if e.Name != name {
				continue
			}
			got, known := e.Value.Value()
			if !known {
				return open(e.Value)
			}
			return met(fmt.Sprint(got) == fmt.Sprint(op.Arguments["value"]), "%s is %v", name, got)
		}
	}
	return met(false, "%s is not set on topic %s", name, topic)
}

const caGeneration = "strimzi.io/cluster-ca-cert-generation"

// authorities returns the serial of the CA certificate that each TLS listener
// presents. The broker's own certificate is not used: each broker has another
// one, and a connection can reach any of them.
func authorities(s *snapshot.Snapshot) (map[string]string, verdict) {
	listeners, why, ok := s.Observed.Listeners.Get()
	if !ok {
		return nil, open(why)
	}
	out := map[string]string{}
	for _, l := range listeners {
		if !l.TLS {
			continue
		}
		chain, why, ok := l.Chain.Get()
		if !ok {
			return nil, open(why)
		}
		for _, c := range chain {
			if c.CA {
				out[l.Name] = c.Serial
			}
		}
	}
	return out, met(len(out) > 0, "no listener presents a CA certificate")
}

func partitionsOf(op Operation, s *snapshot.Snapshot) ([]snapshot.Partition, verdict) {
	topic, v := topicOf(op, s)
	if v.state != Met {
		return nil, v
	}
	all, why, ok := s.Observed.Topics.Get()
	if !ok {
		return nil, open(why)
	}
	for _, t := range all {
		if t.Name == topic {
			p, why, ok := t.Partitions.Get()
			if !ok {
				return nil, open(why)
			}
			return p, verdict{state: Met}
		}
	}
	return nil, met(false, noTarget)
}

func placement(op Operation, s *snapshot.Snapshot) verdict {
	partitions, v := partitionsOf(op, s)
	if v.state != Met {
		return v
	}
	id, _ := integer(op.Arguments["partition"])
	list, _ := op.Arguments["replicas"].([]any)
	var want []int64
	for _, x := range list {
		n, _ := integer(x)
		want = append(want, n)
	}
	for _, p := range partitions {
		if int64(p.ID) != id {
			continue
		}
		var got []int64
		for _, r := range p.Replicas {
			got = append(got, int64(r))
		}
		return met(slices.Equal(got, want), "partition %d is on brokers %v", id, got)
	}
	return met(false, noTarget)
}

func rights(op Operation, s *snapshot.Snapshot) verdict {
	acls, why, ok := s.Observed.ACLs.Get()
	if !ok {
		return open(why)
	}
	is := func(name, value string) bool { return strings.EqualFold(fmt.Sprint(op.Arguments[name]), value) }
	found := slices.ContainsFunc(acls, func(a snapshot.ACL) bool {
		return a.Permission == "ALLOW" && op.Arguments["principal"] == a.Principal && op.Arguments["resource_name"] == a.ResourceName &&
			is("operation", a.Operation) && is("resource_type", a.ResourceType) && is("pattern_type", a.PatternType)
	})
	return met(found == (op.Arguments["present"] == true), "the ACL is present: %v", found)
}

func endOf(op Operation, s *snapshot.Snapshot) (int64, verdict) {
	partitions, v := partitionsOf(op, s)
	if v.state != Met {
		return 0, v
	}
	var total int64
	for _, p := range partitions {
		end, known := p.End.Value()
		if !known {
			return 0, open(p.End)
		}
		n, _ := integer(end)
		total += n
	}
	return total, verdict{state: Met}
}
