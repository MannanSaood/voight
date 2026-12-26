// Package strimzi puts what was read from Strimzi and Kafka into the graph.
package strimzi

import (
	"fmt"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

type builder struct {
	graph.Graph
	namespace string
	seen      map[string]bool
}

// ID is the identity of a node, in the form that a record's key starts with.
func (b *builder) id(kind, name string) string {
	return record.Resource{Engine: finding.Engine, Kind: kind, Namespace: b.namespace, Name: name}.Key()
}

func (b *builder) node(id string, t graph.NodeType, declared, observed map[string]graph.Fact) string {
	if !b.seen[id] {
		b.seen[id] = true
		b.Nodes = append(b.Nodes, graph.Node{ID: id, Type: t, Declared: declared, Observed: observed})
	}
	return id
}

func (b *builder) edge(t graph.EdgeType, from, to, what string, facts map[string]graph.Fact) {
	b.Edges = append(b.Edges, graph.Edge{ID: fmt.Sprintf("%d %s", len(b.Edges), what), Type: t, From: from, To: to, Facts: facts})
}

// Graph builds the graph of one snapshot. What could not be read is an unknown
// fact on the cluster.
func Graph(s *snapshot.Snapshot) (*graph.Graph, error) {
	b := &builder{namespace: s.Cluster.Namespace, seen: map[string]bool{}}
	declared := map[string]graph.Fact{}
	observed := map[string]graph.Fact{"metadata-mode-is-legacy": s.Cluster.Legacy, "strimzi-version": s.Cluster.StrimziVersion}
	unread := func(facts map[string]graph.Fact, what string, why graph.Fact, ok bool) {
		if !ok {
			facts[what] = why
		}
	}

	kafka, why, ok := s.Declared.Kafka.Get()
	unread(declared, "kafka", why, ok)
	if inner, _ := kafka.Spec["kafka"].(map[string]any); inner["version"] != nil {
		declared["kafka-version"] = finding.Known(inner["version"], "Kafka spec.kafka.version")
	}
	cluster := b.node(b.id("Kafka", s.Cluster.Name), graph.Resource, declared, observed)

	brokers, why, ok := s.Observed.Brokers.Get()
	unread(observed, "brokers", why, ok)
	brokerID := func(n int32) string { return b.id("Broker", fmt.Sprint(n)) }
	for _, x := range brokers {
		b.edge(graph.Runs, cluster, b.node(brokerID(x.ID), graph.Instance, nil, map[string]graph.Fact{"address": finding.Known(x.Host, "describeCluster")}), "broker", nil)
	}

	b.topics(s, cluster, brokerID, declared, observed, unread)
	b.access(s, cluster, declared, observed, unread)
	if err := b.clients(s, cluster, observed, unread); err != nil {
		return nil, err
	}
	return &b.Graph, b.Validate()
}

type note func(map[string]graph.Fact, string, graph.Fact, bool)

func (b *builder) topics(s *snapshot.Snapshot, cluster string, brokerID func(int32) string, declared, observed map[string]graph.Fact, unread note) {
	list, why, ok := s.Observed.Topics.Get()
	unread(observed, "topics", why, ok)
	seen := map[string]snapshot.Topic{}
	for _, t := range list {
		seen[t.Name] = t
	}
	add := func(id string, asked map[string]graph.Fact, t snapshot.Topic, found bool) {
		facts := map[string]graph.Fact{}
		switch {
		case !ok:
			facts["exists"] = why
		case !found:
			facts["exists"] = finding.Absent("describeTopics")
		default:
			facts["exists"] = finding.Known("present", "describeTopics")
		}
		b.edge(graph.Owns, cluster, b.node(id, graph.Resource, asked, facts), "topic", map[string]graph.Fact{"by": finding.Known("cluster", "label strimzi.io/cluster or describeTopics")})
		partitions, whyNot, read := t.Partitions.Get()
		if found && !read {
			facts["partitions"] = whyNot
		}
		for _, p := range partitions {
			part := b.node(fmt.Sprintf("%s#%d", id, p.ID), graph.Part, nil, map[string]graph.Fact{"leader": finding.Known(p.Leader, "describeTopics"), "end-offset": p.End})
			b.edge(graph.Owns, id, part, "partition", nil)
			for _, r := range p.Replicas {
				in := false
				for _, x := range p.ISR {
					in = in || x == r
				}
				if b.seen[brokerID(r)] {
					b.edge(graph.Member, part, brokerID(r), "replica", map[string]graph.Fact{"in-sync": finding.Known(in, "describeTopics")})
				}
			}
		}
	}
	resources, why, ok2 := s.Declared.Topics.Get()
	unread(declared, "topics", why, ok2)
	claimed := map[string]bool{}
	for _, r := range resources {
		name := topics.Name(r)
		claimed[name] = true
		asked := map[string]graph.Fact{"generation": r.Generation}
		for _, field := range []string{"partitions", "replicas"} {
			if v := r.Spec[field]; v != nil {
				asked[field] = finding.Known(v, "KafkaTopic spec."+field)
			}
		}
		t, found := seen[name]
		add(b.id("KafkaTopic", r.Name), asked, t, found)
	}
	for _, t := range list {
		if !claimed[t.Name] {
			add(b.id("Topic", t.Name), nil, t, true)
		}
	}
}

func (b *builder) access(s *snapshot.Snapshot, cluster string, declared, observed map[string]graph.Fact, unread note) {
	users, why, ok := s.Declared.Users.Get()
	unread(declared, "users", why, ok)
	for _, u := range users {
		asked := map[string]graph.Fact{}
		if auth, _ := u.Spec["authentication"].(map[string]any); auth["type"] != nil {
			asked["authentication"] = finding.Known(auth["type"], "KafkaUser spec.authentication.type")
		}
		b.edge(graph.Owns, cluster, b.node(b.id("KafkaUser", u.Name), graph.Resource, asked, nil), "user", nil)
	}
	acls, why, ok := s.Observed.ACLs.Get()
	unread(observed, "acls", why, ok)
	for _, a := range acls {
		// A pattern can match many resources, so the grant ends at the cluster.
		who := b.node(b.id("Principal", a.Principal), graph.Principal, nil, map[string]graph.Fact{"known-to-brokers": finding.Known("present", "describeAcls")})
		known := func(v string) graph.Fact { return finding.Known(v, "describeAcls") }
		b.edge(graph.Grant, who, cluster, "acl", map[string]graph.Fact{"permission": known(a.Permission), "operation": known(a.Operation),
			"resource-type": known(a.ResourceType), "pattern-type": known(a.PatternType), "resource-name": known(a.ResourceName), "host": known(a.Host)})
	}
}

func (b *builder) clients(s *snapshot.Snapshot, cluster string, observed map[string]graph.Fact, unread note) error {
	groups, why, ok := s.Observed.Groups.Get()
	unread(observed, "groups", why, ok)
	for _, g := range groups {
		b.node(b.id("Group", g.Name), graph.Resource, nil, map[string]graph.Fact{"state": g.State})
	}
	pods, why, ok := s.Observed.Pods.Get()
	unread(observed, "pods", why, ok)
	for _, p := range pods {
		id := b.id("Pod", p.Name)
		for _, c := range p.Containers {
			for _, use := range c.Secrets {
				b.node(id, graph.Instance, nil, map[string]graph.Fact{"started-at": c.StartedAt, "ready": finding.Known(p.Ready, "pod status")})
				b.edge(graph.Uses, id, b.node(b.id("Secret", use.Secret), graph.Material, nil, nil), "secret", map[string]graph.Fact{"by": finding.Known(use.Via, "pod spec")})
			}
		}
	}
	edges, _, err := identity.Check(s)
	if err != nil {
		return err
	}
	for _, e := range edges {
		listener := b.node(cluster+"#"+e.Listener, graph.Part, nil, nil)
		b.edge(graph.Owns, cluster, listener, "listener", nil)
		facts := map[string]graph.Fact{}
		for _, name := range graph.IdentityFacts() {
			facts[name] = e.Facts[name]
		}
		b.edge(graph.Identity, listener, cluster, "identity", facts)
	}
	return nil
}
