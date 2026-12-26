// Package equivalence decides whether a restored cluster is the same as the one
// before the backup. It uses the checks of Verify, with the earlier observed
// state in the place of the declared state.
package equivalence

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/checks/acls"
	"github.com/MannanSaood/voight/src/checks/consumers"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/checks/replication"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

const (
	Equivalent    = "equivalent"
	NotEquivalent = "not_equivalent"
	Unknown       = "unknown"
)

// Messages lists the IDs that the drill wrote, and what it found afterwards.
type Messages struct {
	BeforeBackup []string                 `json:"before_backup"`
	AfterBackup  []string                 `json:"after_backup"`
	Found        snapshot.Maybe[[]string] `json:"found"`
}

func ReadMessages(b []byte) (Messages, error) {
	var m Messages
	return m, contract.Decode("messages.schema.json", b, &m)
}

type Accepted struct {
	What string `json:"what"`
	Why  string `json:"why"`
}

type MessageResult struct {
	Expected        int        `json:"expected"`
	Found           graph.Fact `json:"found"`
	Missing         []string   `json:"missing"`
	AfterBackupLost graph.Fact `json:"after_backup_lost"`
}

type Offset struct {
	Group     string     `json:"group"`
	Topic     string     `json:"topic"`
	Partition int32      `json:"partition"`
	Before    graph.Fact `json:"before"`
	After     graph.Fact `json:"after"`
}

type Consumer struct {
	Workload string     `json:"workload"`
	OnEdge   graph.Fact `json:"on_edge"`
}

type Edge struct {
	Listener  string     `json:"listener"`
	CAChanged graph.Fact `json:"ca_changed"`
	Owner     graph.Fact `json:"owner"` // listed, and not part of the result
	Consumers []Consumer `json:"consumers"`
}

type Result struct {
	Result      string          `json:"result"`
	Differences []record.Record `json:"differences"`
	Accepted    []Accepted      `json:"accepted"`
	Messages    MessageResult   `json:"messages"`
	Offsets     []Offset        `json:"offsets"`
	Identity    []Edge          `json:"identity"`
}

func ReadResult(b []byte) (Result, error) {
	var r Result
	return r, contract.Decode("equivalence.schema.json", b, &r)
}

type comparison struct {
	Result
	before, after *snapshot.Snapshot
	list          *finding.List // for differences that no check of Verify makes
	keys          map[string]bool
	unsure        map[string]bool // topic resource and field that were not read before the backup
}

// Compare compares the two snapshots and the messages.
func Compare(before, after *snapshot.Snapshot, m Messages) (*Result, error) {
	if before.Cluster.Namespace != after.Cluster.Namespace || before.Cluster.Name != after.Cluster.Name {
		return nil, errors.New("the two snapshots are of clusters with different names")
	}
	c := &comparison{before: before, after: after, list: finding.New(after), keys: map[string]bool{}, unsure: map[string]bool{},
		Result: Result{Differences: []record.Record{}, Accepted: []Accepted{}, Offsets: []Offset{}, Identity: []Edge{}}}
	for _, step := range []func() error{c.itself, c.topicsAndACLs, c.offsets, c.identity} {
		if err := step(); err != nil {
			return nil, err
		}
	}
	own, err := c.list.Done()
	if err != nil {
		return nil, err
	}
	c.add(own)
	c.messages(m)
	c.accept()
	c.decide()
	return &c.Result, nil
}

// add leaves out a difference that an earlier step already found.
func (c *comparison) add(found []finding.Finding) {
	for _, f := range found {
		if !c.keys[*f.Record.Key] {
			c.keys[*f.Record.Key] = true
			c.Differences = append(c.Differences, f.Record)
		}
	}
}

// itself runs Verify on the restored cluster alone. Of what Verify cannot
// check, only replicas count here. The later steps compare the rest.
func (c *comparison) itself() error {
	r, err := report.Build(c.after, report.Options{})
	if err != nil {
		return err
	}
	for _, d := range r.Divergences {
		c.add([]finding.Finding{d.Finding})
	}
	replicas, err := replication.Check(c.after)
	c.add(slices.DeleteFunc(replicas, func(f finding.Finding) bool { return f.Record.Outcome != record.Unverifiable }))
	return err
}

func (c *comparison) topicsAndACLs() error {
	asked, err := c.earlier()
	if err != nil {
		return err
	}
	t, errT := topics.Check(asked)
	a, errA := acls.Check(asked)
	if err := errors.Join(errT, errA); err != nil {
		return err
	}
	for _, f := range append(t, a...) {
		d := f.Record.Difference
		if name := f.Record.Resource.Name; strings.HasPrefix(d.Field, "config.") && (c.unsure[name+" config.*"] || c.unsure[name+" "+d.Field]) {
			continue // already listed as unknown
		}
		// The checks name the source after a resource. Here it was a cluster.
		if v, known := d.Declared.Value(); known {
			d.Declared = finding.Known(v, "before the backup")
		}
		if v, known := d.Observed.Value(); known {
			d.Observed = finding.Known(v, "after the restore")
		}
		r, err := record.New(f.Record.Resource, f.Record.Generation, f.Record.OperationID, d, f.Record.ObservedAt)
		if err != nil {
			return err
		}
		c.add([]finding.Finding{{Record: r}})
	}
	return nil
}

// earlier is the restored cluster, with declarations written from what was
// observed before the backup.
func (c *comparison) earlier() (*snapshot.Snapshot, error) {
	s := *c.after
	noGeneration := finding.Unknown(graph.NotDeclarable, "generation")
	names := map[string]string{}
	for _, side := range []*snapshot.Snapshot{c.after, c.before} {
		resources, _, _ := side.Declared.Topics.Get()
		for _, r := range resources {
			names[topics.Name(r)] = r.Name
		}
	}
	name := func(topic string) string {
		if n := names[topic]; n != "" {
			return n
		}
		return c.list.Undeclared(topic)
	}

	settings := map[string]snapshot.Maybe[[]snapshot.Config]{}
	configs, whyConfigs, configsRead := c.before.Observed.Configs.Get()
	for _, x := range configs {
		settings[x.Topic] = x.Entries
	}
	seen, why, ok := c.before.Observed.Topics.Get()
	declared := []snapshot.Resource{}
	for _, t := range seen {
		if t.Internal {
			continue // Kafka makes these itself
		}
		spec := map[string]any{"topicName": t.Name}
		partitions, whyNot, read := t.Partitions.Get()
		if !read {
			c.unread("KafkaTopic", name(t.Name), "partitions", whyNot)
		} else {
			spec["partitions"] = len(partitions)
			counts := map[int]bool{}
			for _, p := range partitions {
				counts[len(p.Replicas)] = true
				spec["replicas"] = len(p.Replicas)
			}
			if len(counts) != 1 { // one number cannot say what each partition had
				delete(spec, "replicas")
				c.unread("KafkaTopic", name(t.Name), "replicationFactor", finding.Unknown(graph.NotProbed, "partitions with different numbers of replicas"))
			}
		}
		entries, whyNot, read := settings[t.Name].Get()
		if _, listed := settings[t.Name]; !listed {
			read, whyNot = false, finding.Unknown(graph.NotProbed, "settings of topic "+t.Name)
			if !configsRead {
				whyNot = whyConfigs
			}
		}
		if !read {
			c.unread("KafkaTopic", name(t.Name), "config.*", whyNot)
		}
		config := map[string]any{}
		for _, e := range entries {
			v, known := e.Value.Value()
			switch {
			case e.Source == "" || e.Source == snapshot.SourceTopic && !known:
				c.unread("KafkaTopic", name(t.Name), "config."+e.Name, finding.Unknown(graph.NoEngineSignal, "the value or its source"))
			case e.Source == snapshot.SourceTopic:
				config[e.Name] = v
			}
		}
		spec["config"] = config
		declared = append(declared, snapshot.Resource{Name: name(t.Name), Generation: noGeneration, Spec: spec})
	}
	s.Declared.Topics = snapshot.Got(declared)
	if !ok {
		s.Declared.Topics = snapshot.Not[[]snapshot.Resource](why)
		c.unread("KafkaTopic", c.list.Undeclared("*"), "exists", why)
	}

	rules := map[string][]any{}
	before, why, ok := c.before.Observed.ACLs.Get()
	if !ok {
		s.Declared.Users = snapshot.Not[[]snapshot.Resource](why)
		return &s, nil // acls.Check reports this
	}
	for _, a := range before {
		rules[a.Principal] = append(rules[a.Principal], map[string]any{
			"type": strings.ToLower(a.Permission), "host": a.Host, "operations": []any{a.Operation},
			"resource": map[string]any{"type": strings.ToLower(a.ResourceType), "name": a.ResourceName, "patternType": a.PatternType}})
	}
	// The checks know the principals of users only.
	other := func(a snapshot.ACL) bool { return !strings.HasPrefix(a.Principal, "User:") }
	if observed, _, ok := s.Observed.ACLs.Get(); ok {
		for _, a := range observed {
			if other(a) && rules[a.Principal] == nil {
				rules[a.Principal] = []any{}
			}
		}
		s.Observed.ACLs = snapshot.Got(slices.DeleteFunc(slices.Clone(observed), other))
	}
	users := []snapshot.Resource{}
	for _, p := range slices.Sorted(maps.Keys(rules)) {
		user, isUser := strings.CutPrefix(p, "User:")
		if !isUser {
			c.unread("KafkaUser", c.list.Undeclared(p), "acl.*", finding.Unknown(graph.NotProbed, "rules of principal "+p))
			continue
		}
		kind := "scram-sha-512"
		if cut, isTLS := strings.CutPrefix(user, "CN="); isTLS {
			user, kind = cut, "tls"
		}
		users = append(users, snapshot.Resource{Name: user, Generation: noGeneration, Spec: map[string]any{
			"authentication": map[string]any{"type": kind}, "authorization": map[string]any{"type": "simple", "acls": rules[p]}}})
	}
	s.Declared.Users = snapshot.Got(users)
	s.Declared.Kafka = c.before.Declared.Kafka
	if kafka, _, ok := c.before.Declared.Kafka.Get(); ok {
		// Super users have no ACL, so the check could only list them.
		inner, _ := kafka.Spec["kafka"].(map[string]any)
		if inner["authorization"] != nil {
			kafka.Spec = map[string]any{"kafka": map[string]any{"authorization": map[string]any{"type": "simple"}}}
			s.Declared.Kafka = snapshot.Got(kafka)
		}
	}
	return &s, nil
}

// unread records a comparison that could not be made because of the snapshot
// from before the backup.
func (c *comparison) unread(kind, name, field string, why graph.Fact) {
	c.unsure[name+" "+field] = true
	c.list.Add(kind, name, nil, field, record.Application, why, finding.Unknown(graph.NotProbed, "a value to compare with"))
}

func (c *comparison) offsets() error {
	type place struct {
		group, topic string
		partition    int32
	}
	read := func(s *snapshot.Snapshot) map[place]graph.Fact {
		out := map[place]graph.Fact{}
		groups, why, ok := s.Observed.Groups.Get()
		if !ok {
			c.unread("ConsumerGroup", c.list.Undeclared("*"), "offset", why)
		}
		for _, g := range groups {
			commits, why, ok := g.Commits.Get()
			if !ok {
				c.unread("ConsumerGroup", c.list.Undeclared(g.Name), "offset", why)
			}
			for _, x := range commits {
				out[place{g.Name, x.Topic, x.Partition}] = x.Offset
			}
		}
		return out
	}
	unread := func(s *snapshot.Snapshot, group string) bool {
		groups, _, ok := s.Observed.Groups.Get()
		for _, g := range groups {
			if _, _, read := g.Commits.Get(); !read && (g.Name == group || g.Name == "*") {
				return true
			}
		}
		return !ok
	}
	before, after := read(c.before), read(c.after)
	all := maps.Clone(before)
	maps.Copy(all, after)
	places := slices.SortedFunc(maps.Keys(all), func(a, b place) int {
		return strings.Compare(fmt.Sprintf("%s|%s|%09d", a.group, a.topic, a.partition), fmt.Sprintf("%s|%s|%09d", b.group, b.topic, b.partition))
	})
	for _, p := range places {
		value := func(m map[place]graph.Fact, s *snapshot.Snapshot, source string) graph.Fact {
			f, found := m[p]
			switch {
			case !found && unread(s, p.group):
				return finding.Unknown(graph.Permission, "committed offset "+source)
			case !found:
				return finding.Absent(source)
			}
			if v, known := f.Value(); known {
				return finding.Known(v, source)
			}
			return f
		}
		o := Offset{p.group, p.topic, p.partition, value(before, c.before, "before the backup"), value(after, c.after, "after the restore")}
		c.Offsets = append(c.Offsets, o)
		a, okA := o.Before.Value()
		b, okB := o.After.Value()
		if !okA || !okB || fmt.Sprint(a) != fmt.Sprint(b) {
			c.list.Add("ConsumerGroup", c.list.Undeclared(p.group), nil, fmt.Sprintf("offset.%s.%d", p.topic, p.partition), record.Application, o.Before, o.After)
		}
	}
	return nil
}

func (c *comparison) identity() error {
	edges := func(s *snapshot.Snapshot) ([]identity.Edge, []finding.Finding, error) {
		e, _, err := identity.Check(s)
		if err != nil {
			return nil, nil, err
		}
		found, err := consumers.Check(s, e)
		return e, found, err
	}
	before, _, errB := edges(c.before)
	after, found, errA := edges(c.after)
	if err := errors.Join(errB, errA); err != nil {
		return err
	}
	// Pods in other namespaces are not part of a disposable cluster.
	everywhere := record.Consumer("*", "*")
	c.add(slices.DeleteFunc(found, func(f finding.Finding) bool { return f.Record.Difference.Side == everywhere }))

	_, why, ok := c.before.Observed.Listeners.Get()
	if !ok {
		c.unread("Kafka", c.after.Cluster.Name, "identity.*", why)
	}
	if _, why, ok := c.after.Observed.Listeners.Get(); !ok {
		c.list.Add("Kafka", c.after.Cluster.Name, nil, "identity.*", record.Operator, finding.Unknown(graph.NotProbed, "a value to compare with"), why)
	}
	now := map[string]identity.Edge{}
	for _, e := range after {
		now[e.Listener] = e
	}
	was := map[string]bool{}
	for _, old := range before {
		was[old.Listener] = true
		e, found := now[old.Listener]
		if !found {
			if _, _, ok := c.after.Observed.Listeners.Get(); ok {
				c.list.Add("Kafka", c.after.Cluster.Name, nil, "identity."+old.Listener, record.Listener(old.Listener),
					finding.Known("present", "before the backup"), finding.Absent("after the restore"))
			}
			continue
		}
		here := map[string]bool{}
		for _, x := range e.Consumers {
			here[x.Workload] = true
		}
		_, _, podsRead := c.after.Observed.Pods.Get()
		for _, x := range old.Consumers {
			if namespace, workload, _ := strings.Cut(x.Workload, "/"); !here[x.Workload] && podsRead {
				c.list.Add("Kafka", c.after.Cluster.Name, nil, "identity."+old.Listener+".consumer", record.Consumer(namespace, workload),
					finding.Known("present", "before the backup"), finding.Absent("after the restore"))
			}
		}
		c.edge(e, changed(c.before, c.after, old.Listener))
	}
	for _, e := range after {
		if !was[e.Listener] && ok {
			c.edge(e, finding.Known(true, "no such listener before the backup"))
			c.list.Add("Kafka", c.after.Cluster.Name, nil, "identity."+e.Listener, record.Listener(e.Listener),
				finding.Absent("before the backup"), finding.Known("present", "after the restore"))
		}
	}
	return nil
}

func (c *comparison) edge(e identity.Edge, caChanged graph.Fact) {
	out := Edge{Listener: e.Listener, CAChanged: caChanged, Owner: e.Facts["owner"], Consumers: []Consumer{}}
	all := true
	for _, x := range e.Consumers {
		out.Consumers = append(out.Consumers, Consumer{x.Workload, x.OnEdge})
		v, _ := x.OnEdge.Value()
		all = all && v == true
	}
	c.Identity = append(c.Identity, out)
	v, known := caChanged.Value()
	if !known {
		c.list.Add("Kafka", c.after.Cluster.Name, nil, "identity."+e.Listener+".ca", record.Listener(e.Listener), caChanged, caChanged)
	}
	if v == true && all {
		c.Accepted = append(c.Accepted, Accepted{"CA of listener " + e.Listener, fmt.Sprintf("a restore can make a new CA, and all %d consumers are on the new edge", len(out.Consumers))})
	}
}

// changed compares the CA certificates that a listener presented.
func changed(before, after *snapshot.Snapshot, listener string) graph.Fact {
	ca := func(s *snapshot.Snapshot) (string, graph.Fact, bool) {
		for _, l := range chains(s) {
			if l.Name != listener {
				continue
			}
			chain, why, ok := l.Chain.Get()
			if !ok {
				return "", why, false
			}
			for _, x := range chain {
				if x.CA && x.Subject == chain[0].Issuer {
					return x.Subject + " " + x.Serial + " " + x.NotBefore.String(), graph.Fact{}, true
				}
			}
		}
		return "", finding.Unknown(graph.NoEngineSignal, "the CA of listener "+listener), false
	}
	a, why, ok := ca(before)
	if !ok {
		return why
	}
	b, why, ok := ca(after)
	if !ok {
		return why
	}
	return finding.Known(a != b, "TLS handshake")
}

func chains(s *snapshot.Snapshot) []snapshot.Listener {
	l, _, _ := s.Observed.Listeners.Get()
	return l
}

func (c *comparison) messages(m Messages) {
	c.Messages = MessageResult{Expected: len(m.BeforeBackup), Missing: []string{}}
	found, why, ok := m.Found.Get()
	if !ok {
		c.Messages.Found, c.Messages.AfterBackupLost = why, why
		return
	}
	have := map[string]bool{}
	for _, id := range found {
		have[id] = true
	}
	for _, id := range m.BeforeBackup {
		if !have[id] {
			c.Messages.Missing = append(c.Messages.Missing, id)
		}
	}
	lost := 0
	for _, id := range m.AfterBackup {
		if !have[id] {
			lost++
		}
	}
	const source = "the drill's own reader"
	c.Messages.Found = finding.Known(len(m.BeforeBackup)-len(c.Messages.Missing), source)
	c.Messages.AfterBackupLost = finding.Known(lost, source)
}

// accept lists the changes that a restore may make. The list is fixed by the
// spec, and only what did change is on it.
func (c *comparison) accept() {
	generations := func(s *snapshot.Snapshot) any {
		out := map[string]string{}
		t, _, _ := s.Declared.Topics.Get()
		u, _, _ := s.Declared.Users.Get()
		k, _, _ := s.Declared.Kafka.Get()
		for _, r := range append(append([]snapshot.Resource{k}, t...), u...) {
			v, _ := r.Generation.Value()
			out[r.Name] = fmt.Sprint(v)
		}
		return out
	}
	pods := func(s *snapshot.Snapshot) any {
		var out []string
		p, _, _ := s.Observed.Pods.Get()
		for _, x := range p {
			out = append(out, x.Name)
		}
		slices.Sort(out)
		return out
	}
	serials := func(s *snapshot.Snapshot) any {
		var out []string
		for _, l := range chains(s) {
			chain, _, _ := l.Chain.Get()
			for _, x := range chain {
				out = append(out, l.Name+x.Serial)
			}
		}
		return out
	}
	// Counts of replicas are compared elsewhere, so only the brokers can differ.
	assignment := func(s *snapshot.Snapshot) any {
		out := map[string][]int32{}
		t, _, _ := s.Observed.Topics.Get()
		for _, x := range t {
			partitions, _, _ := x.Partitions.Get()
			for _, p := range partitions {
				ids := slices.Sorted(slices.Values(p.Replicas))
				out[fmt.Sprintf("%s/%d", x.Name, p.ID)] = ids
			}
		}
		return out
	}
	for _, x := range []struct {
		of        func(*snapshot.Snapshot) any
		what, why string
	}{
		{func(s *snapshot.Snapshot) any { return s.Cluster.TakenAt }, "timestamps", "the snapshots were taken at different times"},
		{generations, "generations", "new resources count their generations again"},
		{pods, "pod names", "a new cluster can name its pods in another way"},
		{serials, "certificate serials", "a restore normally issues new certificates"},
		{assignment, "partition assignment", "which brokers hold a replica may change. Missing replicas are reported as differences"},
	} {
		if !reflect.DeepEqual(x.of(c.before), x.of(c.after)) {
			c.Accepted = append(c.Accepted, Accepted{x.what, x.why})
		}
	}
}

func (c *comparison) decide() {
	c.Result.Result = Equivalent
	if !c.Messages.Found.IsKnown() {
		c.Result.Result = Unknown
	}
	for _, d := range c.Differences {
		if d.Outcome == record.Unverifiable {
			c.Result.Result = Unknown
		}
	}
	if len(c.Messages.Missing) > 0 || slices.ContainsFunc(c.Differences, func(d record.Record) bool { return d.Outcome == record.Diverged }) {
		c.Result.Result = NotEquivalent
	}
}
