// Package p1f05 holds the acceptance cases for P1-F05. They run against the
// cluster from fixtures/cluster/up, with the verifier's own credentials. The
// administrator's credential only changes the fixture, and never reads for the
// verifier.
package p1f05

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

const (
	core    = "/api/v1/namespaces/kafka/"
	strimzi = "/apis/kafka.strimzi.io/v1/namespaces/kafka/"
)

func TestCases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	state := func(name string) string { return fixture.Path("fixtures", "cluster", ".state", name) }
	// live runs a case with the verifier's client.
	live := func(name string, f func(t *testing.T, c *access.Client)) {
		t.Run(name, func(t *testing.T) {
			fixture.NeedsCluster(t)
			c, err := access.New("kafka", state("verifier.kubeconfig"), state("kafka.json"))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			f(t, c)
		})
	}

	live("read-strimzi", func(t *testing.T, c *access.Client) {
		for kind, want := range map[string]string{"Kafka": "my-cluster", "KafkaTopic": "orders", "KafkaUser": "consumer"} {
			list := got(t, c.ReadStrimzi(ctx, kind))
			if !slices.ContainsFunc(list, func(n access.Named) bool {
				return n.Resource.Name == want && n.Resource.Status.ObservedGeneration.IsKnown()
			}) {
				t.Errorf("%s: no %s among %d", kind, want, len(list))
			}
		}
	})

	live("watch-strimzi", func(t *testing.T, c *access.Client) {
		changes, err := c.WatchStrimzi(ctx, "KafkaTopic")
		if err != nil {
			t.Fatal(err)
		}
		mark := fmt.Sprintf(`{"metadata":{"annotations":{"voight.test/touched":"%d"}}}`, time.Now().UnixNano())
		if code, body := call(t, state("admin.kubeconfig"), http.MethodPatch, strimzi+"kafkatopics/payments", mark); code != 200 {
			t.Fatalf("the fixture could not be changed: %d %s", code, body)
		}
		select {
		case _, ok := <-changes:
			if !ok {
				t.Error("the watch ended")
			}
		case <-time.After(20 * time.Second):
			t.Error("no change was seen")
		}
	})

	live("read-pods", func(t *testing.T, c *access.Client) {
		pods := got(t, c.ReadPods(ctx))
		i := slices.IndexFunc(pods, func(p snapshot.Pod) bool { return p.Labels["app"] == "consumer" && p.Ready })
		if i < 0 {
			t.Fatalf("no ready consumer among %d pods", len(pods))
		}
		x := pods[i].Containers[0]
		if !x.StartedAt.IsKnown() || !slices.Contains(x.Secrets, snapshot.SecretUse{Secret: "my-cluster-cluster-ca-cert", Via: snapshot.ViaSubPath}) {
			t.Errorf("%+v", x)
		}
	})

	live("describe-cluster", func(t *testing.T, c *access.Client) {
		if b := got(t, c.DescribeCluster(ctx)); len(b) != 3 {
			t.Errorf("%d brokers", len(b))
		}
	})

	live("describe-topics", func(t *testing.T, c *access.Client) {
		want := map[string]int{"orders": 3, "payments": 1}
		for _, x := range got(t, c.DescribeTopics(ctx, []string{"orders", "payments"})) {
			partitions := got(t, x.Partitions)
			if n, ok := want[x.Name]; ok && n == len(partitions) {
				delete(want, x.Name)
			}
			for _, p := range partitions {
				if len(p.Replicas) == 0 || len(p.ISR) == 0 || p.End.IsKnown() == x.Internal {
					t.Errorf("%s: %+v", x.Name, p)
				}
			}
		}
		if len(want) > 0 {
			t.Errorf("not read as declared: %v", want)
		}
	})

	live("describe-configs", func(t *testing.T, c *access.Client) {
		for _, x := range got(t, c.DescribeConfigs(ctx, []string{"orders"})) {
			for _, e := range got(t, x.Entries) {
				if v, _ := e.Value.Value(); e.Name == "retention.ms" && v == "604800000" && e.Source == snapshot.SourceTopic {
					return
				}
			}
		}
		t.Error("the retention of orders was not read")
	})

	live("describe-acls", func(t *testing.T, c *access.Client) {
		want := snapshot.ACL{Principal: "User:CN=consumer", Permission: "ALLOW", Operation: "READ", ResourceType: "TOPIC", PatternType: "LITERAL", ResourceName: "orders", Host: "*"}
		if a := got(t, c.DescribeAcls(ctx)); !slices.Contains(a, want) {
			t.Errorf("%+v", a)
		}
	})

	live("describe-groups", func(t *testing.T, c *access.Client) {
		for _, g := range got(t, c.DescribeGroups(ctx)) {
			if g.Name != "orders" {
				continue
			}
			commits := got(t, g.Commits)
			if m := got(t, g.Members); len(m) != 1 || m[0].Host == "" || !g.State.IsKnown() || len(commits) != 3 {
				t.Errorf("%+v, %d commits", m, len(commits))
			}
			for _, x := range commits {
				if !x.Offset.IsKnown() {
					t.Errorf("%+v", x)
				}
			}
			return
		}
		t.Error("the group orders was not read")
	})

	live("handshake", func(t *testing.T, c *access.Client) {
		chain := got(t, c.Handshake(ctx, "tls", ""))
		if len(chain) != 2 || chain[0].CA || !chain[1].CA || chain[0].Issuer != chain[1].Subject || chain[1].NotAfter.Before(time.Now()) {
			t.Errorf("%+v", chain)
		}
	})

	// The cluster has to refuse these. Our code would not ask.
	for name, r := range map[string]struct{ method, path, body string }{
		"secret-get-refused":      {http.MethodGet, core + "secrets/my-cluster-cluster-ca-cert", ""},
		"secret-list-refused":     {http.MethodGet, core + "secrets", ""},
		"strimzi-patch-refused":   {http.MethodPatch, strimzi + "kafkatopics/orders", `{"metadata":{"annotations":{"voight.test/refused":"no"}}}`},
		"other-namespace-refused": {http.MethodGet, "/api/v1/namespaces/kube-system/pods", ""},
	} {
		live(name, func(t *testing.T, _ *access.Client) {
			if code, _ := call(t, state("verifier.kubeconfig"), r.method, r.path, r.body); code != http.StatusForbidden {
				t.Errorf("the cluster answered %d", code)
			}
		})
	}

	live("pod-logs-refused", func(t *testing.T, c *access.Client) {
		pods := got(t, c.ReadPods(ctx))
		if len(pods) == 0 {
			t.Fatal("no pods")
		}
		if code, _ := call(t, state("verifier.kubeconfig"), http.MethodGet, core+"pods/"+pods[0].Name+"/log", ""); code != http.StatusForbidden {
			t.Errorf("the cluster answered %d", code)
		}
	})

	live("topic-data-refused", func(t *testing.T, _ *access.Client) {
		k := kafka(t, state("kafka.json"), kgo.ConsumeTopics("orders"))
		short, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		for short.Err() == nil {
			f := k.PollFetches(short)
			if f.NumRecords() > 0 {
				t.Fatal("the verifier could read topic data")
			}
			for _, e := range f.Errors() {
				if errors.Is(e.Err, kerr.TopicAuthorizationFailed) {
					return
				}
			}
		}
		t.Error("the broker did not refuse")
	})

	live("topic-alter-refused", func(t *testing.T, _ *access.Client) {
		same := "604800000" // the value it has, so a success would change nothing
		r, err := kadm.NewClient(kafka(t, state("kafka.json"))).AlterTopicConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "retention.ms", Value: &same}}, "orders")
		if err != nil || len(r) != 1 || !errors.Is(r[0].Err, kerr.TopicAuthorizationFailed) {
			t.Errorf("%v, %+v", err, r)
		}
	})

	live("removed-grant-gives-permission-unknown", func(t *testing.T, c *access.Client) {
		admin, path := state("admin.kubeconfig"), strimzi+"kafkausers/voight-verifier"
		_, before := call(t, admin, http.MethodGet, path, "")
		var user struct {
			Spec struct {
				Authorization struct {
					ACLs []map[string]any `json:"acls"`
				} `json:"authorization"`
			} `json:"spec"`
		}
		if err := json.Unmarshal([]byte(before), &user); err != nil {
			t.Fatal(err)
		}
		all := user.Spec.Authorization.ACLs
		put := func(acls []map[string]any) {
			b, err := json.Marshal(map[string]any{"spec": map[string]any{"authorization": map[string]any{"acls": acls}}})
			if err != nil {
				t.Fatal(err)
			}
			if code, body := call(t, admin, http.MethodPatch, path, string(b)); code != 200 {
				t.Fatalf("%d %s", code, body)
			}
		}
		// refused waits until the settings are refused, or are not.
		refused := func(want bool) bool {
			for end := time.Now().Add(90 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Second) {
				x, why, ok := c.DescribeConfigs(ctx, []string{"orders"}).Get()
				if ok && len(x) == 1 {
					_, why, ok = x[0].Entries.Get()
				}
				if !ok && want && why.Reason() == graph.Permission || ok && !want {
					return true
				}
			}
			return false
		}
		fewer := []map[string]any{}
		for _, a := range all {
			if r, _ := a["resource"].(map[string]any); r["type"] == "topic" {
				a = map[string]any{"resource": r, "operations": []string{"Describe"}}
			}
			fewer = append(fewer, a)
		}
		defer func() {
			put(all)
			if !refused(false) {
				t.Error("the grant did not come back")
			}
		}()
		put(fewer)
		if !refused(true) {
			t.Fatal("the settings are still read")
		}
		s := c.Collect(ctx, "my-cluster", time.Now())
		got(t, s.Observed.ACLs)
		got(t, s.Observed.Groups)
		for _, x := range got(t, s.Observed.Topics) {
			got(t, x.Partitions)
		}
	})
}

func got[T any](t *testing.T, m snapshot.Maybe[T]) T {
	t.Helper()
	v, why, ok := m.Get()
	if !ok {
		t.Fatalf("not read: %s, %s", why.Missing(), why.Reason())
	}
	return v
}

// call sends one request to the API server.
func call(t *testing.T, kubeconfig, method, path, body string) (int, string) {
	t.Helper()
	conf, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	client, err := rest.HTTPClientFor(conf)
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 30 * time.Second
	r, err := http.NewRequest(method, conf.Host+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if method == http.MethodPatch {
		r.Header.Set("Content-Type", "application/merge-patch+json")
	}
	resp, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

// kafka connects as the verifier, for what the access layer has no call for.
func kafka(t *testing.T, config string, more ...kgo.Opt) *kgo.Client {
	t.Helper()
	b, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	var c access.KafkaConfig
	if err := json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(c.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	k, err := kgo.NewClient(append(more, kgo.SeedBrokers(c.Bootstrap...),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}}))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(k.Close)
	return k
}
