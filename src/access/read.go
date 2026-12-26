package access

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
)

const strimziGroup, strimziVersion = "kafka.strimzi.io", "v1"

var plurals = map[string]string{"Kafka": "kafkas", "KafkaTopic": "kafkatopics", "KafkaUser": "kafkausers"}

func strimziResource(kind string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: strimziGroup, Version: strimziVersion, Resource: plurals[kind]}
}

// Named is a custom resource, with the cluster that it belongs to.
type Named struct {
	Cluster  string // empty for a Kafka resource
	Resource snapshot.Resource
	// Raw is the status as it is, for what the snapshot has no field for.
	Raw map[string]any
}

// ReadStrimzi lists the resources of one kind.
func (c *Client) ReadStrimzi(ctx context.Context, kind string) snapshot.Maybe[[]Named] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	list, err := c.kube.Resource(strimziResource(kind)).Namespace(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return snapshot.Not[[]Named](why(err, kind+" resources"))
	}
	out := []Named{}
	for _, item := range list.Items {
		out = append(out, named(kind, item))
	}
	return snapshot.Got(out)
}

func named(kind string, u unstructured.Unstructured) Named {
	spec, _ := u.Object["spec"].(map[string]any)
	if spec == nil {
		spec = map[string]any{}
	}
	status, _ := u.Object["status"].(map[string]any)
	r := snapshot.Resource{
		Name:        u.GetName(),
		Generation:  known(u.GetGeneration(), kind+" metadata.generation"),
		Annotations: only(u.GetAnnotations(), "strimzi.io/"),
		Spec:        spec,
		Status:      snapshot.Status{ObservedGeneration: unknown(graph.NoEngineSignal, "status.observedGeneration"), Conditions: []snapshot.Condition{}},
	}
	if g, ok := status["observedGeneration"]; ok && g != nil {
		r.Status.ObservedGeneration = known(g, kind+" status.observedGeneration")
	}
	conditions, _ := status["conditions"].([]any)
	for _, x := range conditions {
		m, _ := x.(map[string]any)
		get := func(k string) string { v, _ := m[k].(string); return v }
		r.Status.Conditions = append(r.Status.Conditions, snapshot.Condition{
			Type: get("type"), Status: get("status"), Reason: get("reason"), LastTransitionTime: get("lastTransitionTime"),
		})
	}
	return Named{Cluster: u.GetLabels()["strimzi.io/cluster"], Resource: r, Raw: status}
}

// WatchStrimzi sends a value for each change to a resource of the kind. The
// channel closes when the watch ends, which happens in normal use.
func (c *Client) WatchStrimzi(ctx context.Context, kind string) (<-chan struct{}, error) {
	list, err := c.kube.Resource(strimziResource(kind)).Namespace(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	w, err := c.kube.Resource(strimziResource(kind)).Namespace(c.namespace).Watch(ctx, metav1.ListOptions{ResourceVersion: list.GetResourceVersion()})
	if err != nil {
		return nil, err
	}
	out := make(chan struct{})
	go func() {
		defer close(out)
		defer w.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-w.ResultChan():
				if !ok {
					return
				}
			}
			select {
			case out <- struct{}{}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// ReadPods lists the pods in the namespace.
func (c *Client) ReadPods(ctx context.Context) snapshot.Maybe[[]snapshot.Pod] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	list, err := c.kube.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).Namespace(c.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return snapshot.Not[[]snapshot.Pod](why(err, "pods"))
	}
	out := []snapshot.Pod{}
	for _, item := range list.Items {
		out = append(out, pod(item))
	}
	return snapshot.Got(out)
}

// The only environment values that are ever read. They are operator timings.
var settings = []string{"STRIMZI_FULL_RECONCILIATION_INTERVAL_MS", "STRIMZI_OPERATION_TIMEOUT_MS"}

func pod(u unstructured.Unstructured) snapshot.Pod {
	p := snapshot.Pod{
		Name: u.GetName(), Workload: u.GetName(), Containers: []snapshot.Container{},
		Labels: only(u.GetLabels(), ""), Annotations: only(u.GetAnnotations(), "strimzi.io/"),
	}
	if owners := u.GetOwnerReferences(); len(owners) > 0 {
		p.Workload = owners[0].Name
		// A Deployment's pods belong to a ReplicaSet, whose name is new after every
		// rollout. Without the hash it is the name of the Deployment.
		if hash := u.GetLabels()["pod-template-hash"]; owners[0].Kind == "ReplicaSet" && hash != "" {
			p.Workload = strings.TrimSuffix(p.Workload, "-"+hash)
		}
	}
	p.IP, _, _ = unstructured.NestedString(u.Object, "status", "podIP")
	p.GraceSeconds, _, _ = unstructured.NestedInt64(u.Object, "spec", "terminationGracePeriodSeconds")
	for _, m := range maps3(u.Object, "status", "conditions") {
		p.Ready = p.Ready || (m["type"] == "Ready" && m["status"] == "True")
	}

	started := map[string]graph.Fact{}
	for _, m := range maps3(u.Object, "status", "containerStatuses") {
		if at, ok, _ := unstructured.NestedString(m, "state", "running", "startedAt"); ok {
			started[text(m, "name")] = known(at, "pod status")
		}
	}
	volumes := map[string][]string{} // the Secrets in each volume
	for _, v := range maps3(u.Object, "spec", "volumes") {
		if s, ok, _ := unstructured.NestedString(v, "secret", "secretName"); ok {
			volumes[text(v, "name")] = append(volumes[text(v, "name")], s)
		}
		for _, source := range maps3(v, "projected", "sources") {
			if s, ok, _ := unstructured.NestedString(source, "secret", "name"); ok {
				volumes[text(v, "name")] = append(volumes[text(v, "name")], s)
			}
		}
	}
	for _, m := range maps3(u.Object, "spec", "containers") {
		c := snapshot.Container{Name: text(m, "name"), Secrets: []snapshot.SecretUse{}, Settings: map[string]string{}}
		if at, ok := started[c.Name]; ok {
			c.StartedAt = at
		} else {
			c.StartedAt = unknown(graph.NoEngineSignal, "start time of a container that is not running")
		}
		for _, mount := range maps3(m, "volumeMounts") {
			via := snapshot.ViaVolume
			if text(mount, "subPath") != "" || text(mount, "subPathExpr") != "" {
				via = snapshot.ViaSubPath
			}
			for _, s := range volumes[text(mount, "name")] {
				c.Secrets = append(c.Secrets, snapshot.SecretUse{Secret: s, Via: via})
			}
		}
		for _, env := range maps3(m, "env") {
			if s, ok, _ := unstructured.NestedString(env, "valueFrom", "secretKeyRef", "name"); ok {
				c.Secrets = append(c.Secrets, snapshot.SecretUse{Secret: s, Via: snapshot.ViaEnv})
			}
			if name := text(env, "name"); slices.Contains(settings, name) {
				c.Settings[name] = text(env, "value")
			}
		}
		for _, env := range maps3(m, "envFrom") {
			if s, ok, _ := unstructured.NestedString(env, "secretRef", "name"); ok {
				c.Secrets = append(c.Secrets, snapshot.SecretUse{Secret: s, Via: snapshot.ViaEnv})
			}
		}
		p.Containers = append(p.Containers, c)
	}
	return p
}

func maps3(m map[string]any, path ...string) []map[string]any {
	list, _, _ := unstructured.NestedSlice(m, path...)
	var out []map[string]any
	for _, x := range list {
		if m, ok := x.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

func text(m map[string]any, key string) string { s, _ := m[key].(string); return s }

func only(m map[string]string, prefix string) map[string]string {
	out := map[string]string{}
	for k, v := range m {
		if strings.HasPrefix(k, prefix) {
			out[k] = v
		}
	}
	return out
}

// DescribeCluster lists the brokers.
func (c *Client) DescribeCluster(ctx context.Context) snapshot.Maybe[[]snapshot.Broker] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	m, err := c.kafka.BrokerMetadata(ctx)
	if err != nil {
		return snapshot.Not[[]snapshot.Broker](why(err, "brokers"))
	}
	out := []snapshot.Broker{}
	for _, b := range m.Brokers {
		out = append(out, snapshot.Broker{ID: b.NodeID, Host: b.Host})
	}
	return snapshot.Got(out)
}

// DescribeTopics lists every topic, with its partitions and end offsets. The
// brokers leave out a topic that the caller may not see. The topics in expected
// are asked for by name, because then the brokers say so.
func (c *Client) DescribeTopics(ctx context.Context, expected []string) snapshot.Maybe[[]snapshot.Topic] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	m, err := c.kafka.Metadata(ctx)
	if err != nil {
		return snapshot.Not[[]snapshot.Topic](why(err, "topics"))
	}
	details := map[string]kadm.TopicDetail{}
	for name, d := range m.Topics {
		details[name] = d
	}
	var hidden []string
	for _, name := range expected {
		if _, ok := details[name]; !ok {
			hidden = append(hidden, name)
		}
	}
	if len(hidden) > 0 {
		m, err := c.kafka.Metadata(ctx, hidden...)
		for _, name := range hidden {
			if d, ok := m.Topics[name]; ok {
				details[name] = d
			} else if err != nil {
				details[name] = kadm.TopicDetail{Topic: name, Err: err}
			}
		}
	}

	var readable []string
	for name, d := range details {
		if d.Err == nil && !d.IsInternal { // kadm leaves internal topics out, without an error
			readable = append(readable, name)
		}
	}
	ends := kadm.ListedOffsets{}
	var endErr error
	if len(readable) > 0 {
		ends, endErr = c.kafka.ListEndOffsets(ctx, readable...)
	}

	out := []snapshot.Topic{}
	for _, name := range slices.Sorted(maps.Keys(details)) {
		d := details[name]
		t := snapshot.Topic{Name: name, Internal: d.IsInternal}
		if d.Err != nil {
			if !errors.Is(d.Err, kerr.UnknownTopicOrPartition) { // a topic that does not exist is not listed
				t.Partitions = snapshot.Not[[]snapshot.Partition](why(d.Err, "topic "+name))
				out = append(out, t)
			}
			continue
		}
		partitions := []snapshot.Partition{}
		for _, p := range d.Partitions.Sorted() {
			end := unknown(graph.Unreachable, "end offset")
			if d.IsInternal {
				end = unknown(graph.NotProbed, "end offset of an internal topic")
			} else if o, ok := ends.Lookup(name, p.Partition); ok && o.Err == nil && o.Offset >= 0 {
				end = known(o.Offset, "Kafka ListOffsets")
			} else if ok && o.Err != nil {
				end = why(o.Err, "end offset")
			} else if endErr != nil {
				end = why(endErr, "end offset")
			}
			partitions = append(partitions, snapshot.Partition{
				ID: p.Partition, Leader: p.Leader, End: end,
				Replicas: append([]int32{}, p.Replicas...), ISR: append([]int32{}, p.ISR...),
			})
		}
		t.Partitions = snapshot.Got(partitions)
		out = append(out, t)
	}
	return snapshot.Got(out)
}

// DescribeConfigs reads the settings of the topics.
func (c *Client) DescribeConfigs(ctx context.Context, topics []string) snapshot.Maybe[[]snapshot.TopicConfig] {
	out := []snapshot.TopicConfig{}
	if len(topics) == 0 {
		return snapshot.Got(out) // an empty request would mean every topic
	}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	configs, err := c.kafka.DescribeTopicConfigs(ctx, topics...)
	if err != nil && len(configs) == 0 {
		return snapshot.Not[[]snapshot.TopicConfig](why(err, "topic configuration"))
	}
	slices.SortFunc(configs, func(a, b kadm.ResourceConfig) int { return strings.Compare(a.Name, b.Name) })
	for _, r := range configs {
		t := snapshot.TopicConfig{Topic: r.Name}
		if r.Err != nil {
			t.Entries = snapshot.Not[[]snapshot.Config](why(r.Err, "configuration of topic "+r.Name))
			out = append(out, t)
			continue
		}
		entries := []snapshot.Config{}
		for _, e := range r.Configs {
			x := snapshot.Config{Name: e.Key, Source: e.Source.String(), Value: unknown(graph.NoEngineSignal, "a value that the broker does not show")}
			if e.Source == kmsg.ConfigSourceUnknown {
				x.Source = ""
			}
			if e.Value != nil {
				x.Value = known(*e.Value, "Kafka DescribeConfigs")
			}
			entries = append(entries, x)
		}
		slices.SortFunc(entries, func(a, b snapshot.Config) int { return strings.Compare(a.Name, b.Name) })
		t.Entries = snapshot.Got(entries)
		out = append(out, t)
	}
	return snapshot.Got(out)
}

// DescribeAcls lists every ACL.
func (c *Client) DescribeAcls(ctx context.Context) snapshot.Maybe[[]snapshot.ACL] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	every := kadm.NewACLs().AnyResource().Allow().AllowHosts().Deny().DenyHosts().Operations(kadm.OpAny).ResourcePatternType(kadm.ACLPatternAny)
	results, err := c.kafka.DescribeACLs(ctx, every)
	if err != nil {
		return snapshot.Not[[]snapshot.ACL](why(err, "ACLs"))
	}
	out := []snapshot.ACL{}
	for _, r := range results {
		if r.Err != nil {
			return snapshot.Not[[]snapshot.ACL](why(r.Err, "ACLs"))
		}
		for _, a := range r.Described {
			x := snapshot.ACL{
				Principal: a.Principal, Permission: a.Permission.String(), Operation: a.Operation.String(),
				ResourceType: a.Type.String(), PatternType: a.Pattern.String(), ResourceName: a.Name, Host: a.Host,
			}
			if !slices.Contains(out, x) { // the allow and deny filters can both match
				out = append(out, x)
			}
		}
	}
	return snapshot.Got(out)
}

// DescribeGroups lists the consumer groups with their members and commits. It
// asks for groups on the older protocol first, and then for those on the newer.
func (c *Client) DescribeGroups(ctx context.Context) snapshot.Maybe[[]snapshot.Group] {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	listed, err := c.kafka.ListGroups(ctx)
	if err != nil {
		return snapshot.Not[[]snapshot.Group](why(err, "consumer groups"))
	}
	out := []snapshot.Group{}
	names := listed.Groups()
	if len(names) == 0 {
		return snapshot.Got(out)
	}
	classic, _ := c.kafka.DescribeGroups(ctx, names...) // each group carries its own error
	offsets := c.kafka.FetchManyOffsets(ctx, names...)

	// The rest are asked for in one request. One at a time, many groups on a distant
	// cluster would not fit in the time limit.
	isClassic := func(name string) bool { d, ok := classic[name]; return ok && d.Err == nil && d.State != "Dead" }
	isRefused := func(name string) bool {
		d, ok := classic[name]
		return ok && d.Err != nil && why(d.Err, "x").Reason() == graph.Permission
	}
	var rest []string
	for _, name := range names {
		if !isClassic(name) && !isRefused(name) {
			rest = append(rest, name)
		}
	}
	newer := kadm.DescribedConsumerGroups{}
	var newerErr error
	if len(rest) > 0 { // an empty request would mean every group
		newer, newerErr = c.kafka.DescribeConsumerGroups(ctx, rest...)
	}

	slices.Sort(names)
	for _, name := range names {
		g := snapshot.Group{Name: name, State: unknown(graph.Unreachable, "state of group "+name), Members: snapshot.Not[[]snapshot.Member](unknown(graph.Unreachable, "members of group "+name))}
		assigned := kadm.TopicsSet{}
		d := classic[name]
		switch {
		case isClassic(name):
			g.State = known(d.State, "Kafka DescribeGroups")
			members := []snapshot.Member{}
			for _, m := range d.Members {
				members = append(members, snapshot.Member{ClientID: m.ClientID, Host: m.ClientHost})
			}
			g.Members = snapshot.Got(members)
			assigned = d.AssignedPartitions()
		case isRefused(name):
			g.State, g.Members = why(d.Err, "state of group "+name), snapshot.Not[[]snapshot.Member](why(d.Err, "members of group "+name))
		default:
			n, ok := newer[name]
			err := newerErr
			if ok {
				err = nil
			} else if err != nil { // one refused group can hide the others of its broker
				var one kadm.DescribedConsumerGroups
				one, err = c.kafka.DescribeConsumerGroups(ctx, name)
				n, ok = one[name]
			}
			if ok && n.Err != nil {
				err = n.Err
			}
			if ok && err == nil {
				g.State = known(n.State, "Kafka ConsumerGroupDescribe")
				members := []snapshot.Member{}
				for _, m := range n.Members {
					members = append(members, snapshot.Member{ClientID: m.ClientID, Host: m.ClientHost})
				}
				g.Members = snapshot.Got(members)
				assigned = n.AssignedPartitions()
			} else if err != nil {
				g.State, g.Members = why(err, "state of group "+name), snapshot.Not[[]snapshot.Member](why(err, "members of group "+name))
			}
		}

		fetched := offsets[name]
		if fetched.Err != nil {
			g.Commits = snapshot.Not[[]snapshot.Commit](why(fetched.Err, "offsets of group "+name))
		} else {
			commits := []snapshot.Commit{}
			for topic, partitions := range fetched.Fetched {
				for p, o := range partitions {
					offset := unknown(graph.NoEngineSignal, "committed offset")
					if o.Err != nil {
						offset = why(o.Err, "committed offset")
					} else if o.At >= 0 {
						offset = known(o.At, "Kafka OffsetFetch")
					}
					commits = append(commits, snapshot.Commit{Topic: topic, Partition: p, Offset: offset})
				}
			}
			for topic, partitions := range assigned { // in use, but never committed
				for p := range partitions {
					if _, ok := fetched.Fetched.Lookup(topic, p); !ok {
						commits = append(commits, snapshot.Commit{Topic: topic, Partition: p, Offset: unknown(graph.NoEngineSignal, "committed offset")})
					}
				}
			}
			slices.SortFunc(commits, func(a, b snapshot.Commit) int {
				if c := strings.Compare(a.Topic, b.Topic); c != 0 {
					return c
				}
				return int(a.Partition - b.Partition)
			})
			g.Commits = snapshot.Got(commits)
		}
		out = append(out, g)
	}
	return snapshot.Got(out)
}

// Handshake returns the certificates that an address presents, and nothing else
// about it.
func (c *Client) Handshake(ctx context.Context, name, address string) snapshot.Maybe[[]snapshot.Certificate] {
	if a := c.addresses[name]; a != "" {
		address = a
	}
	if address == "" {
		return snapshot.Not[[]snapshot.Certificate](unknown(graph.Unreachable, "address of listener "+name))
	}
	chain, err := presentedChain(ctx, address)
	if err != nil {
		return snapshot.Not[[]snapshot.Certificate](unknown(graph.Unreachable, "certificates of listener "+name))
	}
	out := []snapshot.Certificate{}
	for _, x := range chain {
		sans := append([]string{}, x.DNSNames...)
		for _, ip := range x.IPAddresses {
			sans = append(sans, ip.String())
		}
		out = append(out, snapshot.Certificate{
			Subject: x.Subject.String(), Issuer: x.Issuer.String(), SANs: sans, Serial: x.SerialNumber.String(),
			NotBefore: x.NotBefore.UTC().Truncate(time.Second), NotAfter: x.NotAfter.UTC().Truncate(time.Second), CA: x.IsCA,
		})
	}
	return snapshot.Got(out)
}
