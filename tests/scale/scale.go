// Package scale tests the verifier on clusters that are larger than those of the
// feature tests. The differences are made on purpose, so the right answer is
// known, and the verifier must give exactly that.
package scale

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/MannanSaood/voight/src/join"
	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/live"
)

// Size says how large a cluster is, and how many differences of each kind it
// gets.
type Size struct {
	Brokers, Controllers int
	Topics, Partitions   int // partitions of each topic
	Users                int
	Groups               int    // consumer groups with commits and no members
	Heap                 string // of a broker
	Each                 int
	Spread               bool // the cluster has several machines
}

// Start returns the resources of a cluster of this size.
func Start(s Size) []map[string]any {
	out := lab.DefaultStart()
	for _, r := range out {
		spec := r["spec"].(map[string]any)
		switch r["kind"] {
		case "KafkaNodePool":
			spec["resources"] = map[string]any{"requests": map[string]any{"memory": "400Mi", "cpu": "50m"}}
			spec["storage"] = map[string]any{"type": "jbod", "volumes": []any{map[string]any{"id": 0, "type": "persistent-claim", "size": "5Gi", "deleteClaim": true, "kraftMetadata": "shared"}}}
			spec["replicas"] = s.Controllers
			ids := "[100-109]"
			if spec["roles"].([]any)[0] == "broker" {
				ids = "[0-99]"
			}
			r["metadata"].(map[string]any)["annotations"] = map[string]any{"strimzi.io/next-node-ids": ids}
			if s.Spread { // the controllers hold the state of every partition
				if ids != "[0-99]" {
					spec["jvmOptions"] = map[string]any{"-Xms": "256m", "-Xmx": "1024m"}
				}
				pool := r["metadata"].(map[string]any)["name"]
				pod := map[string]any{"topologySpreadConstraints": []any{map[string]any{"maxSkew": 1, "topologyKey": "kubernetes.io/hostname",
					"whenUnsatisfiable": "ScheduleAnyway", "labelSelector": map[string]any{"matchLabels": map[string]any{"strimzi.io/pool-name": pool}}}}}
				if ids == "[0-99]" { // one machine takes brokers only, see mesh.py
					pod["tolerations"] = []any{map[string]any{"key": "github.com/MannanSaood/voight/brokers", "operator": "Exists", "effect": "NoSchedule"}}
				}
				spec["template"] = map[string]any{"pod": pod}
			}
			if spec["roles"].([]any)[0] == "broker" {
				spec["replicas"] = s.Brokers
				spec["jvmOptions"] = map[string]any{"-Xms": "256m", "-Xmx": s.Heap}
			}
		case "Kafka":
			// The Topic Operator stops when more changes wait than fit in its queue.
			// The default is 1024. Its documentation says to raise it.
			spec["entityOperator"].(map[string]any)["template"] = map[string]any{"topicOperatorContainer": map[string]any{
				"env": []any{map[string]any{"name": "STRIMZI_MAX_QUEUE_SIZE", "value": "20000"}}}}
		}
	}
	add := func(kind, name string, spec map[string]any) {
		out = append(out, map[string]any{"apiVersion": "kafka.strimzi.io/v1", "kind": kind, "spec": spec,
			"metadata": map[string]any{"name": name, "labels": map[string]any{"strimzi.io/cluster": "my-cluster"}}})
	}
	for i := range s.Topics {
		add("KafkaTopic", topic(i), map[string]any{"partitions": s.Partitions, "replicas": 3, "config": map[string]any{"retention.ms": 604800000 + i}})
	}
	for i := range s.Users {
		rule := func(kind, name string, operations ...string) map[string]any {
			return map[string]any{"resource": map[string]any{"type": kind, "name": name}, "operations": operations}
		}
		add("KafkaUser", user(i), map[string]any{"authentication": map[string]any{"type": "tls"}, "authorization": map[string]any{"type": "simple",
			"acls": []any{rule("topic", topic(i%s.Topics), "Read", "Describe"), rule("topic", topic((i+1)%s.Topics), "Read", "Describe"), rule("group", user(i), "Read")}}})
	}
	return out
}

func topic(i int) string { return fmt.Sprintf("topic-%04d", i) }
func user(i int) string  { return fmt.Sprintf("user-%04d", i) }

type run struct {
	exit     int
	took     time.Duration
	report   *report.Report
	snapshot *snapshot.Snapshot
	listed   []string // what the command could not verify
	printed  int      // the number of divergences that the command printed
}

func (r run) keys() []string {
	var out []string
	for _, d := range r.report.Divergences {
		out = append(out, *d.Record.Key)
	}
	slices.Sort(out)
	return out
}

// verify runs the real command with the verifier's own credentials.
func verify(t *testing.T, bin live.Command, l *lab.Lab, name string) run {
	t.Helper()
	file := filepath.Join(live.Dir(t, name), "snapshot.json")
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	from := time.Now()
	code, stdout, stderr := bin.Quiet(t, "--ci", "--namespace", lab.Namespace, "--cluster", l.Name, "--kube-config", l.Path("verifier"), "--kafka-config", l.Path("kafka.json"), "--save-snapshot", file)
	r := run{exit: code, took: time.Since(from)}
	if code == 2 {
		t.Fatalf("verify gave no result: %s", tail(stderr))
	}
	var printed struct {
		Divergences  []json.RawMessage      `json:"divergences"`
		Unverifiable []struct{ Key string } `json:"unverifiable"`
	}
	if err := json.Unmarshal(stdout, &printed); err != nil {
		t.Fatal(err)
	}
	r.printed = len(printed.Divergences)
	for _, x := range printed.Unverifiable {
		r.listed = append(r.listed, x.Key)
	}
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if r.snapshot, err = snapshot.Read(f); err != nil {
		t.Fatal(err)
	}
	if r.report, err = report.Build(r.snapshot, report.Options{}); err != nil {
		t.Fatal(err)
	}
	info, _ := f.Stat()
	topics, _, _ := r.snapshot.Observed.Topics.Get()
	partitions := 0
	for _, x := range topics {
		p, _, _ := x.Partitions.Get()
		partitions += len(p)
	}
	acls, _, _ := r.snapshot.Observed.ACLs.Get()
	groups, _, _ := r.snapshot.Observed.Groups.Get()
	brokers, _, _ := r.snapshot.Observed.Brokers.Get()
	say("%s: %d brokers, %d topics, %d partitions, %d ACLs, %d groups, %.1f seconds, snapshot of %d KB, exit %d, %d differences",
		name, len(brokers), len(topics), partitions, len(acls), len(groups), r.took.Seconds(), info.Size()/1024, code, r.printed)
	return r
}

// say prints a line, and keeps it with the results. ./check prints nothing of a
// test that passes.
func say(format string, a ...any) {
	line := fmt.Sprintf(format+"\n", a...)
	fmt.Print(line)
	if dir := os.Getenv("VOIGHT_LAB_OUT"); dir != "" {
		os.MkdirAll(dir, 0o755)
		if f, err := os.OpenFile(filepath.Join(dir, "numbers.txt"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
			f.WriteString(line)
			f.Close()
		}
	}
}

func tail(b []byte) string { return string(b[max(0, len(b)-1500):]) }

// Survey makes one cluster and runs the cases on it, in this order.
func Survey(t *testing.T, size Size, o lab.Options) {
	names := []string{"healthy-zero", "exactly-the-made-differences", "each-joins-its-own-trace", "zero-after-repair", "slow-network-reads-everything"}
	if size.Spread {
		names = append(names, "lost-machine-is-seen")
	}
	if !live.On() {
		for _, name := range names {
			t.Run(name, live.Needed)
		}
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), 80*time.Minute)
	defer stop()
	bin := live.Build(t, "verify")
	o.Start, o.Log = Start(size), os.Stdout
	from := time.Now()
	l, err := lab.New(ctx, o)
	if err != nil {
		for _, name := range names {
			t.Run(name, func(t *testing.T) { t.Fatal(err) })
		}
		return
	}
	defer func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	}()
	say("the cluster was ready after %.0f seconds", time.Since(from).Seconds())
	if err := groups(ctx, l, size); err != nil {
		t.Fatal(err)
	}

	var usual time.Duration
	t.Run(names[0], func(t *testing.T) {
		r := verify(t, bin, l, "healthy")
		topics, _, _ := r.snapshot.Declared.Topics.Get()
		users, _, _ := r.snapshot.Declared.Users.Get()
		if r.exit != 0 || r.printed != 0 || len(r.keys()) != 0 {
			t.Errorf("exit %d, %v", r.exit, r.keys())
		}
		if len(topics) < size.Topics || len(users) < size.Users {
			t.Errorf("%d topics and %d users were read", len(topics), len(users))
		}
		everything(t, r, size)
	})

	d := damage{Lab: l, size: size}
	var found run
	t.Run(names[1], func(t *testing.T) {
		if err := d.make(ctx); err != nil {
			t.Fatal(err)
		}
		// New partitions need a moment until their replicas are in sync. After that
		// the answer has to stay the same.
		if err := until(5*time.Minute, func() bool { return slices.Equal(now(ctx, l), d.keys()) }); err != nil {
			t.Error(err)
		}
		found = verify(t, bin, l, "damaged")
		got, want := found.keys(), d.keys()
		if found.exit != 1 || found.printed != len(want) {
			t.Errorf("exit %d with %d differences, want 1 and %d", found.exit, found.printed, len(want))
		}
		missing, extra := without(want, got), without(got, want)
		if len(missing)+len(extra) > 0 {
			t.Errorf("not found: %v\nnot made by the test: %v", missing, extra)
		}
		// A topic that nobody declares is not a difference. It is listed, because a
		// team may make topics without the operator. See P2-F03.
		if gone := without(d.undeclared(), found.listed); len(gone) > 0 {
			t.Errorf("not listed: %v", gone)
		}
	})

	t.Run(names[2], func(t *testing.T) {
		if found.report == nil || len(found.report.Divergences) == 0 {
			t.Fatal("there are no records to join")
		}
		file, all := traces(t, found)
		matched := map[string]bool{}
		for _, x := range found.report.Divergences {
			got, err := join.Match(x.Record, bytes.NewReader(file))
			if err != nil {
				t.Fatal(err)
			}
			if len(got.Traces) != 1 || got.NoKey != 1 || matched[got.Traces[0]] {
				t.Errorf("%s: %+v", *x.Record.Key, got)
				continue
			}
			matched[got.Traces[0]] = true
		}
		say("%d records from a live cluster matched %d of %d traces", len(found.report.Divergences), len(matched), all)
	})

	t.Run(names[3], func(t *testing.T) {
		if err := d.repair(ctx); err != nil {
			t.Fatal(err)
		}
		if err := l.WaitClean(ctx, 10*time.Minute); err != nil {
			t.Error(err)
		}
		r := verify(t, bin, l, "repaired")
		usual = r.took // the first read of a new cluster takes longer, so it is no measure
		if r.exit != 0 || r.printed != 0 {
			t.Errorf("exit %d, %v", r.exit, r.keys())
		}
	})

	t.Run(names[4], func(t *testing.T) {
		defer slowly(t, o.K3s)()
		r := verify(t, bin, l, "slow-network")
		if r.took < usual+time.Second {
			t.Errorf("%s, and %s without the delay, so the delay had no effect", r.took, usual)
		}
		if r.exit != 0 || r.printed != 0 {
			t.Errorf("exit %d, %v", r.exit, r.keys())
		}
		everything(t, r, size)
	})

	if size.Spread {
		t.Run(names[5], func(t *testing.T) { lose(ctx, t, bin, l) })
	}
}

// lose cuts one whole machine off, and expects the verifier to name exactly the
// partitions that its brokers held, and nothing once the machine is back.
func lose(ctx context.Context, t *testing.T, bin live.Command, l *lab.Lab) {
	var pods struct {
		Items []struct {
			Metadata struct {
				Name   string
				Labels map[string]string
			}
			Spec struct{ NodeName string }
		}
	}
	if err := l.Get(ctx, &pods, "pods"); err != nil {
		t.Fatal(err)
	}
	brokers, other := map[string][]int32{}, map[string]bool{}
	for _, p := range pods.Items {
		if p.Metadata.Labels["strimzi.io/broker-role"] != "true" {
			other[p.Spec.NodeName] = true // the operators and controllers stay
			continue
		}
		id, err := strconv.Atoi(p.Metadata.Name[strings.LastIndex(p.Metadata.Name, "-")+1:])
		if err != nil {
			t.Fatal(err)
		}
		brokers[p.Spec.NodeName] = append(brokers[p.Spec.NodeName], int32(id))
	}
	server := os.Getenv("VOIGHT_K3S_ARGS")
	target := ""
	for node := range brokers {
		if !other[node] && !strings.Contains(server+" ", " "+node+" ") && (target == "" || node < target) {
			target = node
		}
	}
	if target == "" {
		t.Fatal("no machine holds brokers and nothing else")
	}
	say("machine %s with brokers %v is cut off", target, brokers[target])
	if err := os.WriteFile(filepath.Join(os.Getenv("VOIGHT_SIGNAL"), "cut-"+target), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// The brokers leave the in-sync replicas after 30 seconds without contact.
	s, err := (*snapshot.Snapshot)(nil), error(nil)
	var want, got []string
	if err := until(4*time.Minute, func() bool {
		if s, err = l.Snapshot(ctx); err != nil {
			return false
		}
		want, got = nil, nil
		all, _, _ := s.Observed.Topics.Get()
		for _, x := range all {
			partitions, _, _ := x.Partitions.Get()
			for _, p := range partitions {
				held := slices.ContainsFunc(p.Replicas, func(id int32) bool { return slices.Contains(brokers[target], id) })
				if held {
					want = append(want, fmt.Sprintf("%s/%d", x.Name, p.ID))
				}
			}
		}
		r, err := report.Build(s, report.Options{})
		if err != nil {
			return false
		}
		for _, d := range r.Divergences {
			f := d.Record.Difference.Field
			if strings.HasPrefix(f, "partition.") && strings.HasSuffix(f, ".isr") {
				name := d.Record.Resource.Name
				got = append(got, name[strings.LastIndex(name, ":")+1:]+"/"+strings.TrimSuffix(strings.TrimPrefix(f, "partition."), ".isr"))
			} else {
				got = append(got, *d.Record.Key)
			}
		}
		slices.Sort(want)
		slices.Sort(got)
		return len(want) > 0 && slices.Equal(want, got)
	}); err != nil {
		missing, extra := without(want, got), without(got, want)
		t.Errorf("%v: %d partitions were on the machine, %d were reported, missing %v, extra %v", err, len(want), len(got), missing[:min(5, len(missing))], extra[:min(5, len(extra))])
	}
	say("%d partitions were on the machine, and %d were reported", len(want), len(got))
	if err := l.WaitClean(ctx, 15*time.Minute); err != nil {
		t.Error(err)
	}
	if r := verify(t, bin, l, "machine-back"); r.exit != 0 || r.printed != 0 {
		t.Errorf("exit %d, %v", r.exit, r.keys())
	}
}

// everything fails the test if a part of the cluster was not read.
func everything(t *testing.T, r run, size Size) {
	t.Helper()
	if gaps := lab.Unread(r.snapshot); len(gaps) > 0 {
		t.Errorf("%d parts were not read: %v", len(gaps), gaps[:min(5, len(gaps))])
	}
	all, _, _ := r.snapshot.Observed.Groups.Get()
	if len(all) < size.Groups {
		t.Errorf("%d groups were read", len(all))
	}
	for _, g := range all {
		if !g.State.IsKnown() {
			t.Errorf("the state of group %s was not read", g.Name)
			break
		}
	}
}

// groups makes consumer groups that have committed, and have no member.
func groups(ctx context.Context, l *lab.Lab, size Size) error {
	a, err := l.Admin.Direct(ctx)
	if err != nil || size.Groups == 0 {
		return err
	}
	var names []string
	for i := range size.Topics {
		names = append(names, topic(i))
	}
	ends, err := a.ListEndOffsets(ctx, names...)
	if err != nil {
		return err
	}
	for i := range size.Groups {
		one := kadm.Offsets{}
		for p := range int32(size.Partitions) {
			if o, ok := ends.Lookup(topic(i%size.Topics), p); ok {
				one.AddOffset(o.Topic, o.Partition, o.Offset, -1)
			}
		}
		if err := a.CommitAllOffsets(ctx, fmt.Sprintf("group-%04d", i), one); err != nil {
			return err
		}
	}
	return nil
}

// slowly delays everything that is sent to Kafka by 100 milliseconds, as if the
// cluster were on another continent. It returns what takes the delay away. With
// kind the way leads through a port of this machine, and with k3s straight to the
// network of the pods.
func slowly(t *testing.T, k3s bool) func() {
	t.Helper()
	ways := map[string]string{"lo": "32192 0xffc0"}
	if k3s {
		ways = map[string]string{"cni0": "9093 0xffff", "flannel.1": "9093 0xffff"}
	}
	for dev, port := range ways {
		for _, args := range []string{
			"qdisc add dev " + dev + " root handle 1: prio bands 4",
			"qdisc add dev " + dev + " parent 1:4 handle 40: netem delay 100ms limit 100000",
			"filter add dev " + dev + " protocol ip parent 1:0 prio 1 u32 match ip dport " + port + " flowid 1:4",
		} {
			if out, err := exec.Command("sudo", append([]string{"tc"}, strings.Fields(args)...)...).CombinedOutput(); err != nil {
				t.Fatalf("tc %s: %v: %s", args, err, out)
			}
		}
	}
	return func() {
		for dev := range ways {
			exec.Command("sudo", "tc", "qdisc", "del", "dev", dev, "root").Run()
		}
	}
}

func until(limit time.Duration, done func() bool) error {
	for end := time.Now().Add(limit); !done(); time.Sleep(3 * time.Second) {
		if time.Now().After(end) {
			return fmt.Errorf("the answer was not right within %s", limit)
		}
	}
	return nil
}

func now(ctx context.Context, l *lab.Lab) []string {
	s, err := l.Snapshot(ctx)
	if err != nil {
		return nil
	}
	r, err := report.Build(s, report.Options{})
	if err != nil {
		return nil
	}
	return run{report: r}.keys()
}

func without(a, b []string) []string {
	return slices.DeleteFunc(slices.Clone(a), func(x string) bool { return slices.Contains(b, x) })
}

// traces runs the fixture's client once for each resource, and once without a
// key. The client is the application here: Strimzi does not emit the key.
func traces(t *testing.T, r run) ([]byte, int) {
	t.Helper()
	dir := t.TempDir()
	client, file := filepath.Join(dir, "trace"), filepath.Join(dir, "traces.jsonl")
	if out, err := exec.Command("go", "build", "-o", client, "github.com/MannanSaood/voight/fixtures/trace").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	keys := map[string]bool{"": true}
	for kind, list := range map[string]snapshot.Maybe[[]snapshot.Resource]{"KafkaTopic": r.snapshot.Declared.Topics, "KafkaUser": r.snapshot.Declared.Users} {
		all, _, _ := list.Get()
		for _, x := range all {
			keys[record.Resource{Engine: "strimzi", Kind: kind, Namespace: lab.Namespace, Name: x.Name}.Key()] = true
		}
	}
	for _, d := range r.report.Divergences { // also what no resource declares
		keys[d.Record.Resource.Key()] = true
	}
	for key := range keys {
		cmd := exec.Command(client, file)
		cmd.Env = append(os.Environ(), "OTEL_RESOURCE_ATTRIBUTES=deployment.environment=test")
		if key != "" {
			cmd.Env = append(cmd.Env, "OTEL_RESOURCE_ATTRIBUTES="+record.AttributeName+"="+strings.ReplaceAll(key, "%", "%25"))
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return b, len(keys)
}

// damage changes the brokers behind the operators' back. The resources are
// paused, because the operators would undo it.
type damage struct {
	*lab.Lab
	size Size
}

// The four kinds use different resources: topics from 0, topics from Each, users
// from 0, and topics that nobody declares.
func (d damage) config(i int) string  { return topic(i) }
func (d damage) grown(i int) string   { return topic(d.size.Each + i) }
func (d damage) foreign(i int) string { return fmt.Sprintf("undeclared-%04d", i) }

func (d damage) names(kind string, f ...func(int) string) []string {
	var out []string
	for _, name := range f {
		for i := range d.size.Each {
			out = append(out, kind+"/"+name(i))
		}
	}
	return out
}

func (d damage) keys() []string {
	var out []string
	for i := range d.size.Each {
		out = append(out,
			"strimzi|KafkaTopic|kafka|"+d.config(i)+"|config.retention.ms|application",
			"strimzi|KafkaTopic|kafka|"+d.grown(i)+"|partitions|application",
			"strimzi|KafkaUser|kafka|"+user(i)+"|acl.allow:write:topic:literal:"+topic(i)+":*|application")
	}
	slices.Sort(out)
	return out
}

func (d damage) undeclared() []string {
	var out []string
	for i := range d.size.Each {
		out = append(out, "strimzi|KafkaTopic|kafka|my-cluster:"+d.foreign(i)+"|exists|application")
	}
	return out
}

func (d damage) make(ctx context.Context) error {
	paused := append(d.names("kafkatopic", d.config, d.grown), d.names("kafkauser", user)...)
	if _, err := d.Kubectl(ctx, nil, append(append([]string{"annotate"}, paused...), "strimzi.io/pause-reconciliation=true", "--overwrite")...); err != nil {
		return err
	}
	if _, err := d.Kubectl(ctx, nil, append(append([]string{"wait"}, paused...), "--for=condition=ReconciliationPaused", "--timeout=10m")...); err != nil {
		return err
	}
	a, err := d.Admin.Direct(ctx)
	if err != nil {
		return err
	}
	var config, grown, foreign []string
	for i := range d.size.Each {
		config, grown, foreign = append(config, d.config(i)), append(grown, d.grown(i)), append(foreign, d.foreign(i))
		rule := kadm.NewACLs().Allow("User:CN=" + user(i)).AllowHosts("*").Operations(kadm.OpWrite).Topics(topic(i)).ResourcePatternType(kadm.ACLPatternLiteral)
		made, err := a.CreateACLs(ctx, rule)
		if err != nil {
			return err
		}
		for _, x := range made {
			if x.Err != nil {
				return x.Err
			}
		}
	}
	value := "1000"
	changed, err := a.AlterTopicConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "retention.ms", Value: &value}}, config...)
	if err != nil {
		return err
	}
	for _, x := range changed {
		if x.Err != nil {
			return x.Err
		}
	}
	more, err := a.CreatePartitions(ctx, 1, grown...)
	if err != nil {
		return err
	}
	if err := more.Error(); err != nil {
		return err
	}
	made, err := a.CreateTopics(ctx, 1, 3, nil, foreign...)
	if err != nil {
		return err
	}
	return made.Error()
}

// repair gives the resources back to the operators. Kafka cannot take partitions
// away, so there the resource follows the topic.
func (d damage) repair(ctx context.Context) error {
	a, err := d.Admin.Direct(ctx)
	if err != nil {
		return err
	}
	var foreign []string
	for i := range d.size.Each {
		foreign = append(foreign, d.foreign(i))
		if _, err := d.Kubectl(ctx, nil, "patch", "kafkatopic", d.grown(i), "--type=merge", "--patch", fmt.Sprintf(`{"spec":{"partitions":%d}}`, d.size.Partitions+1)); err != nil {
			return err
		}
	}
	gone, err := a.DeleteTopics(ctx, foreign...)
	if err != nil {
		return err
	}
	if err := gone.Error(); err != nil {
		return err
	}
	_, err = d.Kubectl(ctx, nil, append(append([]string{"annotate"}, append(d.names("kafkatopic", d.config, d.grown), d.names("kafkauser", user)...)...), "strimzi.io/pause-reconciliation-")...)
	return err
}
