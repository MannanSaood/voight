package access

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Collect takes a snapshot of one cluster. Whatever could not be read is marked
// in the snapshot, so Collect itself never fails.
func (c *Client) Collect(ctx context.Context, cluster string, now time.Time) *snapshot.Snapshot {
	s := &snapshot.Snapshot{}
	kafka, raw := c.kafkaResource(ctx, cluster)
	version := unknown(graph.NoEngineSignal, "strimzi version")
	if _, missing, ok := kafka.Get(); !ok {
		version = unknown(missing.Reason(), "strimzi version")
	} else if v := text(raw, "operatorLastSuccessfulVersion"); v != "" {
		version = known(v, "Kafka status.operatorLastSuccessfulVersion")
	}
	s.Cluster = snapshot.Cluster{Namespace: c.namespace, Name: cluster, StrimziVersion: version, Legacy: snapshot.Legacy(version), TakenAt: now.UTC().Truncate(time.Second)}
	s.Declared = snapshot.Declared{Kafka: kafka, Topics: c.ofCluster(ctx, "KafkaTopic", cluster), Users: c.ofCluster(ctx, "KafkaUser", cluster)}

	var expected []string
	declared, _, _ := s.Declared.Topics.Get()
	for _, r := range declared {
		expected = append(expected, topics.Name(r))
	}
	s.Observed.Topics = c.DescribeTopics(ctx, expected)
	var names []string
	seen, _, _ := s.Observed.Topics.Get()
	for _, t := range seen {
		if !t.Internal {
			names = append(names, t.Name)
		}
	}
	s.Observed.Configs = c.DescribeConfigs(ctx, names)
	s.Observed.ACLs = c.DescribeAcls(ctx)
	s.Observed.Groups = c.DescribeGroups(ctx)
	if groups, _, ok := s.Observed.Groups.Get(); ok {
		// Without the grant that shows the ACLs, the brokers also leave groups
		// out of the list and do not say so.
		if _, refused, ok := s.Observed.ACLs.Get(); !ok && refused.Reason() == graph.Permission {
			f := unknown(graph.Permission, "groups that the brokers did not list")
			s.Observed.Groups = snapshot.Got(append(groups, snapshot.Group{
				Name: "*", State: f, Members: snapshot.Not[[]snapshot.Member](f), Commits: snapshot.Not[[]snapshot.Commit](f),
			}))
		}
	}
	s.Observed.Brokers = c.DescribeCluster(ctx)
	s.Observed.Pods = c.ReadPods(ctx)
	s.Observed.Listeners = c.listeners(ctx, kafka, raw)

	// The two sides are read at different moments. If a resource changed in
	// between, take its new generation, so that its status counts as behind.
	refresh(s.Declared.Topics, c.ofCluster(ctx, "KafkaTopic", cluster))
	refresh(s.Declared.Users, c.ofCluster(ctx, "KafkaUser", cluster))
	if first, _, ok := kafka.Get(); ok {
		last, _ := c.kafkaResource(ctx, cluster)
		if l, _, ok := last.Get(); ok {
			first.Generation = l.Generation
			s.Declared.Kafka = snapshot.Got(first)
		}
	}
	return s
}

func refresh(first, last snapshot.Maybe[[]snapshot.Resource]) {
	a, _, _ := first.Get()
	b, _, _ := last.Get()
	for i := range a { // a shares its items with first
		for _, r := range b {
			if r.Name == a[i].Name {
				a[i].Generation = r.Generation
			}
		}
	}
}

func (c *Client) kafkaResource(ctx context.Context, cluster string) (snapshot.Maybe[snapshot.Resource], map[string]any) {
	all, why, ok := c.ReadStrimzi(ctx, "Kafka").Get()
	if !ok {
		return snapshot.Not[snapshot.Resource](why), nil
	}
	for _, n := range all {
		if n.Resource.Name == cluster {
			return snapshot.Got(n.Resource), n.Raw
		}
	}
	return snapshot.Not[snapshot.Resource](unknown(graph.NoEngineSignal, "a Kafka resource named "+cluster)), nil
}

func (c *Client) ofCluster(ctx context.Context, kind, cluster string) snapshot.Maybe[[]snapshot.Resource] {
	all, why, ok := c.ReadStrimzi(ctx, kind).Get()
	if !ok {
		return snapshot.Not[[]snapshot.Resource](why)
	}
	out := []snapshot.Resource{}
	for _, n := range all {
		if n.Cluster == cluster {
			out = append(out, n.Resource)
		}
	}
	return snapshot.Got(out)
}

// listeners reads each listener that the Kafka resource declares.
func (c *Client) listeners(ctx context.Context, kafka snapshot.Maybe[snapshot.Resource], raw map[string]any) snapshot.Maybe[[]snapshot.Listener] {
	k, why, ok := kafka.Get()
	if !ok {
		return snapshot.Not[[]snapshot.Listener](unknown(why.Reason(), "listeners"))
	}
	addresses := map[string]string{}
	for _, m := range maps3(raw, "listeners") {
		first, _, _ := strings.Cut(text(m, "bootstrapServers"), ",")
		addresses[text(m, "name")] = first
	}
	out := []snapshot.Listener{}
	for _, m := range maps3(k.Spec, "kafka", "listeners") {
		l := snapshot.Listener{Name: text(m, "name"), TLS: fmt.Sprint(m["tls"]) == "true", Chain: snapshot.Got([]snapshot.Certificate{})}
		if l.TLS {
			l.Chain = c.Handshake(ctx, l.Name, addresses[l.Name])
		}
		out = append(out, l)
	}
	return snapshot.Got(out)
}
