// Package fixture gives tests a snapshot to work on. Healthy is written by hand
// from the Strimzi 1.4.0 definitions and source. It is not a recording, so a
// test that uses it proves our logic and proves nothing about a real cluster.
// Recorded loads a recording, and skips the test if there is none. ./check
// counts a skipped case as FAIL.
package fixture

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// At is when the handwritten snapshot was "taken".
var At = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

// CAStart is when its cluster CA certificate was made.
var CAStart = At.AddDate(0, -2, 0)

// Known and Unknown make Facts.
func Known(v any) graph.Fact                            { return finding.Known(v, "test") }
func Unknown(r graph.Reason, missing string) graph.Fact { return finding.Unknown(r, missing) }

// Refused is a list that the verifier may not read.
func Refused[T any](what string) snapshot.Maybe[T] {
	return snapshot.Not[T](Unknown(graph.Permission, what))
}

func root() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..")
}

// Path returns a path inside the repository.
func Path(parts ...string) string { return filepath.Join(append([]string{root()}, parts...)...) }

// NeedsCluster skips a case that can only be shown on the live fixture.
func NeedsCluster(t *testing.T) {
	t.Helper()
	if os.Getenv("VOIGHT_FIXTURE") == "" {
		t.Skip("NOT RUN: this case needs the live cluster from fixtures/cluster/up")
	}
}

// State returns the path of a file that fixtures/cluster/up wrote.
func State(name string) string { return Path("fixtures", "cluster", ".state", name) }

// Options are what bin/verify needs in order to read the live cluster.
func Options() []string {
	return []string{"--namespace", "kafka", "--cluster", "my-cluster", "--kube-config", State("verifier.kubeconfig"), "--kafka-config", State("kafka.json")}
}

// Take takes a snapshot of the live cluster with the verifier's own credentials.
func Take(t *testing.T) *snapshot.Snapshot {
	t.Helper()
	return TakeWith(t, State("kafka.json"))
}

// TakeUntil takes snapshots until one is as the case needs it, for up to ten
// minutes, and returns the last. A busy machine makes brokers answer too late.
func TakeUntil(t *testing.T, ready func(*snapshot.Snapshot) bool) *snapshot.Snapshot {
	t.Helper()
	s := Take(t)
	for end := time.Now().Add(10 * time.Minute); !ready(s) && time.Now().Before(end); s = Take(t) {
		time.Sleep(5 * time.Second)
	}
	return s
}

// TakeWith does so with another --kafka-config file.
func TakeWith(t *testing.T, kafkaConfig string) *snapshot.Snapshot {
	t.Helper()
	c, err := access.New("kafka", State("verifier.kubeconfig"), kafkaConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
	defer stop()
	return c.Collect(ctx, "my-cluster", time.Now())
}

// Recording says whether the recorded snapshots are being made again.
func Recording() bool { return os.Getenv("VOIGHT_FIXTURE") != "" && os.Getenv("VOIGHT_RECORD") != "" }

// Record writes a snapshot of the live cluster into the repository, if the
// snapshots are being made again.
func Record(t *testing.T, s *snapshot.Snapshot, path ...string) {
	t.Helper()
	if !Recording() {
		return
	}
	var b bytes.Buffer
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
	file := Path(path...)
	if err := errors.Join(os.MkdirAll(filepath.Dir(file), 0o755), os.WriteFile(file, b.Bytes(), 0o644)); err != nil {
		t.Fatal(err)
	}
}

// Script runs a script of the repository as the administrator of the live cluster,
// and returns what it prints. On Windows the cluster runs in WSL.
func Script(t *testing.T, name string, args ...string) string {
	t.Helper()
	args = append([]string{"bash", "-l", name}, args...)
	if runtime.GOOS == "windows" {
		args = append([]string{"wsl.exe", "--"}, args...)
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = Path()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v\n%s%s", name, err, out, stderr.Bytes())
	}
	return string(out)
}

// Recorded loads a snapshot that was recorded on a live cluster, such as
// fixtures/seeds/seed-1/snapshot.json.
func Recorded(t *testing.T, parts ...string) *snapshot.Snapshot {
	t.Helper()
	f, err := os.Open(Path(parts...))
	if os.IsNotExist(err) {
		t.Skipf("NOT RUN: %s has not been recorded on a live cluster", filepath.Join(parts...))
	}
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s, err := snapshot.Read(f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Copy returns a deep copy, by way of JSON.
func Copy(s *snapshot.Snapshot) *snapshot.Snapshot {
	var b bytes.Buffer
	if err := s.Write(&b); err != nil {
		panic(err)
	}
	out, err := snapshot.Read(&b)
	if err != nil {
		panic(err)
	}
	return out
}

func spec(text string) map[string]any {
	d := json.NewDecoder(bytes.NewReader([]byte(text)))
	d.UseNumber()
	var out map[string]any
	if err := d.Decode(&out); err != nil {
		panic(err)
	}
	return out
}

func resource(name, body string) snapshot.Resource {
	return snapshot.Resource{
		Name: name, Generation: Known(1), Annotations: map[string]string{}, Spec: spec(body),
		Status: snapshot.Status{ObservedGeneration: Known(1), Conditions: []snapshot.Condition{
			{Type: "Ready", Status: "True", LastTransitionTime: At.AddDate(0, -1, 0).Format(time.RFC3339)},
		}},
	}
}

// Healthy is a cluster with three brokers, two topics, two users and one
// consumer, in which nothing is wrong.
func Healthy() *snapshot.Snapshot {
	brokerLabels := map[string]string{
		"strimzi.io/cluster": "my-cluster", "strimzi.io/kind": "Kafka", "strimzi.io/broker-role": "true",
		"app.kubernetes.io/managed-by": "strimzi-cluster-operator",
	}
	s := &snapshot.Snapshot{
		Cluster: snapshot.Cluster{Namespace: "kafka", Name: "my-cluster", StrimziVersion: Known("1.4.0"), Legacy: Known(false), TakenAt: At},
		Declared: snapshot.Declared{
			Kafka: snapshot.Got(resource("my-cluster", `{"kafka":{"version":"4.4.0","authorization":{"type":"simple"},
				"listeners":[{"name":"plain","port":9092,"type":"internal","tls":false},{"name":"tls","port":9093,"type":"internal","tls":true}],
				"config":{"default.replication.factor":3,"min.insync.replicas":2}},"entityOperator":{"topicOperator":{},"userOperator":{}}}`)),
			Topics: snapshot.Got([]snapshot.Resource{
				resource("orders", `{"partitions":3,"replicas":3,"config":{"retention.ms":604800000}}`),
				resource("payments", `{"topicName":"Payments_v1","partitions":1,"replicas":3}`),
			}),
			Users: snapshot.Got([]snapshot.Resource{
				resource("orders-app", `{"authentication":{"type":"tls"},"authorization":{"type":"simple","acls":[
					{"resource":{"type":"topic","name":"orders"},"operations":["Read","Describe"]},
					{"resource":{"type":"group","name":"orders-","patternType":"prefix"},"operations":["Read"]}]}}`),
				resource("verifier", `{"authentication":{"type":"scram-sha-512"},"authorization":{"type":"simple","acls":[
					{"resource":{"type":"cluster"},"operations":["Describe","DescribeConfigs"]}]}}`),
			}),
		},
	}
	partition := func(id, leader int32) snapshot.Partition {
		return snapshot.Partition{ID: id, Leader: leader, Replicas: []int32{leader, (leader + 1) % 3, (leader + 2) % 3}, ISR: []int32{0, 1, 2}, End: Known(100)}
	}
	config := func(name, value, source string) snapshot.Config {
		return snapshot.Config{Name: name, Value: Known(value), Source: source}
	}
	acl := func(principal, operation, resourceType, pattern, name string) snapshot.ACL {
		return snapshot.ACL{Principal: principal, Permission: "ALLOW", Operation: operation, ResourceType: resourceType, PatternType: pattern, ResourceName: name, Host: "*"}
	}
	var pods []snapshot.Pod
	for _, name := range []string{"my-cluster-broker-0", "my-cluster-broker-1", "my-cluster-broker-2"} {
		pods = append(pods, snapshot.Pod{
			Name: name, Workload: "my-cluster-broker", IP: "10.0.0.1" + name[len(name)-1:], Ready: true, GraceSeconds: 30, Labels: brokerLabels,
			Annotations: map[string]string{"strimzi.io/cluster-ca-cert-generation": "0"},
			Containers:  []snapshot.Container{{Name: "kafka", StartedAt: Known(At.AddDate(0, -1, 0).Format(time.RFC3339)), Secrets: []snapshot.SecretUse{}, Settings: map[string]string{}}},
		})
	}
	pods = append(pods, snapshot.Pod{
		Name: "strimzi-cluster-operator-0", Workload: "strimzi-cluster-operator", IP: "10.0.0.9", Ready: true, GraceSeconds: 30,
		Labels: map[string]string{"strimzi.io/kind": "cluster-operator"}, Annotations: map[string]string{},
		Containers: []snapshot.Container{{Name: "strimzi-cluster-operator", StartedAt: Known(At.AddDate(0, -1, 0).Format(time.RFC3339)), Secrets: []snapshot.SecretUse{},
			Settings: map[string]string{"STRIMZI_FULL_RECONCILIATION_INTERVAL_MS": "120000", "STRIMZI_OPERATION_TIMEOUT_MS": "300000"}}},
	}, Consumer("orders-app", "10.0.0.20", snapshot.ViaVolume, At.AddDate(0, -1, 0)))

	s.Observed = snapshot.Observed{
		Topics: snapshot.Got([]snapshot.Topic{
			{Name: "Payments_v1", Partitions: snapshot.Got([]snapshot.Partition{partition(0, 0)})},
			{Name: "__consumer_offsets", Internal: true, Partitions: snapshot.Got([]snapshot.Partition{partition(0, 1)})},
			{Name: "orders", Partitions: snapshot.Got([]snapshot.Partition{partition(0, 0), partition(1, 1), partition(2, 2)})},
		}),
		Configs: snapshot.Got([]snapshot.TopicConfig{
			{Topic: "Payments_v1", Entries: snapshot.Got([]snapshot.Config{config("retention.ms", "604800000", "DEFAULT_CONFIG")})},
			{Topic: "orders", Entries: snapshot.Got([]snapshot.Config{
				config("cleanup.policy", "delete", "DEFAULT_CONFIG"), config("min.insync.replicas", "2", "STATIC_BROKER_CONFIG"), config("retention.ms", "604800000", snapshot.SourceTopic)})},
		}),
		ACLs: snapshot.Got([]snapshot.ACL{
			acl("User:CN=orders-app", "READ", "TOPIC", "LITERAL", "orders"), acl("User:CN=orders-app", "DESCRIBE", "TOPIC", "LITERAL", "orders"),
			acl("User:CN=orders-app", "READ", "GROUP", "PREFIXED", "orders-"),
			acl("User:verifier", "DESCRIBE", "CLUSTER", "LITERAL", "kafka-cluster"), acl("User:verifier", "DESCRIBE_CONFIGS", "CLUSTER", "LITERAL", "kafka-cluster"),
		}),
		Groups: snapshot.Got([]snapshot.Group{{
			Name: "orders-1", State: Known("Stable"), Members: snapshot.Got([]snapshot.Member{{ClientID: "orders-app", Host: "/10.0.0.20"}}),
			Commits: snapshot.Got([]snapshot.Commit{{Topic: "orders", Partition: 0, Offset: Known(100)}, {Topic: "orders", Partition: 1, Offset: Known(100)}, {Topic: "orders", Partition: 2, Offset: Known(100)}}),
		}}),
		Brokers: snapshot.Got([]snapshot.Broker{{ID: 0, Host: "b0"}, {ID: 1, Host: "b1"}, {ID: 2, Host: "b2"}}),
		Pods:    snapshot.Got(pods),
		Listeners: snapshot.Got([]snapshot.Listener{
			{Name: "plain", Chain: snapshot.Got([]snapshot.Certificate{})},
			{Name: "tls", TLS: true, Chain: snapshot.Got(Chain(CAStart, At.AddDate(1, 0, 0)))},
		}),
	}
	return Copy(s)
}

// Chain is what a Strimzi listener presents: its own certificate, then the CA.
func Chain(caStart, expiry time.Time) []snapshot.Certificate {
	return []snapshot.Certificate{
		{Subject: "CN=my-cluster-kafka,O=io.strimzi", Issuer: "CN=cluster-ca v0,O=io.strimzi", SANs: []string{"my-cluster-kafka-bootstrap"}, NotBefore: caStart, NotAfter: expiry, Serial: "2"},
		{Subject: "CN=cluster-ca v0,O=io.strimzi", Issuer: "CN=cluster-ca v0,O=io.strimzi", SANs: []string{}, NotBefore: caStart, NotAfter: expiry.AddDate(0, 0, 1), Serial: "1", CA: true},
	}
}

// Consumer is a pod that receives the cluster CA certificate.
func Consumer(name, ip, via string, started time.Time) snapshot.Pod {
	return snapshot.Pod{
		Name: name + "-0", Workload: name, IP: ip, Ready: true, GraceSeconds: 30, Labels: map[string]string{}, Annotations: map[string]string{},
		Containers: []snapshot.Container{{Name: "app", StartedAt: Known(started.UTC().Format(time.RFC3339)), Settings: map[string]string{},
			Secrets: []snapshot.SecretUse{{Secret: "my-cluster-cluster-ca-cert", Via: via}}}},
	}
}

// The setters below change one part of a snapshot, in place.

func EditTopics(s *snapshot.Snapshot, f func([]snapshot.Topic) []snapshot.Topic) {
	v, _, _ := s.Observed.Topics.Get()
	s.Observed.Topics = snapshot.Got(f(v))
}

func EditPods(s *snapshot.Snapshot, f func([]snapshot.Pod) []snapshot.Pod) {
	v, _, _ := s.Observed.Pods.Get()
	s.Observed.Pods = snapshot.Got(f(v))
}

func EditACLs(s *snapshot.Snapshot, f func([]snapshot.ACL) []snapshot.ACL) {
	v, _, _ := s.Observed.ACLs.Get()
	s.Observed.ACLs = snapshot.Got(f(v))
}

// SetConfig sets one setting of topic orders on the broker.
func SetConfig(s *snapshot.Snapshot, name, value, source string) {
	configs, _, _ := s.Observed.Configs.Get()
	for i, c := range configs {
		if c.Topic != "orders" {
			continue
		}
		entries, _, _ := c.Entries.Get()
		out := []snapshot.Config{{Name: name, Value: Known(value), Source: source}}
		for _, e := range entries {
			if e.Name != name {
				out = append(out, e)
			}
		}
		configs[i].Entries = snapshot.Got(out)
	}
}

// SetChain sets what the TLS listener presents.
func SetChain(s *snapshot.Snapshot, chain snapshot.Maybe[[]snapshot.Certificate]) {
	listeners, _, _ := s.Observed.Listeners.Get()
	listeners[1].Chain = chain
}

// Seed applies the change that one seed makes, by hand.
func Seed(s *snapshot.Snapshot, n int) *snapshot.Snapshot {
	switch n {
	case 1:
		SetConfig(s, "retention.ms", "1000", snapshot.SourceTopic)
	case 2:
		EditACLs(s, func(a []snapshot.ACL) []snapshot.ACL {
			return append(a, snapshot.ACL{Principal: "User:CN=ghost", Permission: "ALLOW", Operation: "WRITE", ResourceType: "TOPIC", PatternType: "LITERAL", ResourceName: "orders", Host: "*"})
		})
	case 3:
		rotated := At.Add(-24 * time.Hour)
		SetChain(s, snapshot.Got(Chain(rotated, At.AddDate(1, 0, 0))))
		EditPods(s, func(p []snapshot.Pod) []snapshot.Pod {
			return append(p[:len(p)-1], // without the usual consumer
				Consumer("stale", "10.0.0.31", snapshot.ViaSubPath, rotated.Add(-time.Hour)),
				Consumer("restarted", "10.0.0.32", snapshot.ViaSubPath, rotated.Add(time.Hour)),
				Consumer("reloading", "10.0.0.33", snapshot.ViaVolume, rotated.Add(-time.Hour)),
				Consumer("stale-mounted", "10.0.0.34", snapshot.ViaVolume, rotated.Add(-time.Hour)))
		})
	case 4:
		SetChain(s, snapshot.Got(Chain(CAStart, At.AddDate(0, 0, 10))))
	}
	return s
}

// Live names the cases of a feature that only a live cluster can show. None of
// them has been run, and the steps for them are not written. ./check counts each
// as FAIL.
func Live(t *testing.T, cases ...string) {
	t.Helper()
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			NeedsCluster(t)
			t.Fatal("the steps of this case are not written")
		})
	}
}

// Find returns the findings that have a field.
func Find(found []finding.Finding, field string) []finding.Finding {
	var out []finding.Finding
	for _, f := range found {
		if f.Record.Difference.Field == field {
			out = append(out, f)
		}
	}
	return out
}

// Diverged returns the findings that are differences, and not unknowns.
func Diverged(found []finding.Finding) []finding.Finding {
	var out []finding.Finding
	for _, f := range found {
		if f.Record.Outcome == record.Diverged {
			out = append(out, f)
		}
	}
	return out
}

// One returns the only divergence among the findings, and fails if there is not
// exactly one.
func One(t *testing.T, found []finding.Finding) finding.Finding {
	t.Helper()
	d := Diverged(found)
	if len(d) != 1 {
		for _, f := range d {
			t.Log(*f.Record.Key)
		}
		t.Fatalf("%d divergences, want 1", len(d))
	}
	return d[0]
}

// Must returns a check's findings, and fails on an error.
func Must(t *testing.T) func([]finding.Finding, error) []finding.Finding {
	return func(f []finding.Finding, err error) []finding.Finding {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
}

// Expected is the expected.json of a seed.
type Expected struct {
	Kind           string `json:"kind"`
	Field          string `json:"field"`
	Side           string `json:"side"`
	Classification string `json:"classification"`
	Before         string `json:"before"`
	Paused         bool   `json:"paused"`
}

// Seeded loads a recorded seed with what it should give.
func Seeded(t *testing.T, name string) (*snapshot.Snapshot, Expected) {
	t.Helper()
	s := Recorded(t, "fixtures", "seeds", name, "snapshot.json")
	b, err := os.ReadFile(Path("fixtures", "seeds", name, "expected.json"))
	if err != nil {
		t.Fatal(err)
	}
	var e Expected
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	return s, e
}

// Matches checks a finding against what a seed should give.
func (e Expected) Matches(t *testing.T, f finding.Finding) {
	t.Helper()
	d := f.Record.Difference
	if f.Record.Resource.Kind != e.Kind || d.Field != e.Field || string(d.Side) != e.Side || !d.Declared.IsKnown() || !d.Observed.IsKnown() {
		t.Errorf("got %s, want %+v", *f.Record.Key, e)
	}
}

// HealthyZero is the healthy case of a check. It needs a recorded cluster.
func HealthyZero(t *testing.T, check func(*snapshot.Snapshot) ([]finding.Finding, error)) {
	t.Run("healthy-zero", func(t *testing.T) {
		s := Recorded(t, "fixtures", "healthy", "snapshot.json")
		if d := Diverged(Must(t)(check(s))); len(d) != 0 {
			t.Errorf("%d divergences on a healthy cluster, first %s", len(d), *d[0].Record.Key)
		}
	})
}
