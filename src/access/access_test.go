package access_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

// These tests use a fake broker and a fake Kubernetes API, over real network
// connections. They prove our client code. They prove nothing about what a real
// cluster permits: P1-F05's own cases do that.

type kube struct {
	*httptest.Server
	mu      sync.Mutex
	verbs   []string
	refused string // a path ending that is answered with 403
}

const kafkaList = `{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaList","metadata":{"resourceVersion":"5"},"items":[{"apiVersion":"kafka.strimzi.io/v1","kind":"Kafka",
"metadata":{"name":"my-cluster","namespace":"kafka","generation":2},"spec":{"kafka":{"authorization":{"type":"simple"},"listeners":[{"name":"tls","port":9093,"tls":true}]}},
"status":{"observedGeneration":2,"operatorLastSuccessfulVersion":"1.4.0","conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2026-12-01T00:00:00Z"}],
"listeners":[{"name":"tls","bootstrapServers":"%s"}]}}]}`

const topicList = `{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaTopicList","metadata":{"resourceVersion":"5"},"items":[
{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaTopic","metadata":{"name":"orders","namespace":"kafka","generation":1,"labels":{"strimzi.io/cluster":"my-cluster"}},"spec":{"partitions":3,"replicas":1},"status":{"observedGeneration":1}},
{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaTopic","metadata":{"name":"elsewhere","namespace":"kafka","generation":1,"labels":{"strimzi.io/cluster":"other"}},"spec":{}}]}`

const podList = `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"5"},"items":[{"apiVersion":"v1","kind":"Pod",
"metadata":{"name":"app-5d9f-x","namespace":"kafka","labels":{"pod-template-hash":"5d9f"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"app-5d9f","uid":"u"}],"annotations":{"other/secret":"hunter2"}},
"spec":{"terminationGracePeriodSeconds":45,"volumes":[{"name":"ca","secret":{"secretName":"my-cluster-cluster-ca-cert"}},{"name":"both","projected":{"sources":[{"secret":{"name":"mixed"}}]}}],
"containers":[{"name":"app","volumeMounts":[{"name":"ca","mountPath":"/a","subPath":"ca.crt"},{"name":"both","mountPath":"/b"}],
"env":[{"name":"PASSWORD","value":"hunter2"},{"name":"X","valueFrom":{"secretKeyRef":{"name":"from-env","key":"k"}}},{"name":"STRIMZI_OPERATION_TIMEOUT_MS","value":"300000"}],"envFrom":[{"secretRef":{"name":"from-all"}}]}]},
"status":{"podIP":"10.0.0.7","conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"name":"app","state":{"running":{"startedAt":"2026-12-02T00:00:00Z"}}}]}}]}`

func newKube(t *testing.T, listener string) *kube {
	k := &kube{}
	k.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k.mu.Lock()
		k.verbs = append(k.verbs, r.Method+" "+r.URL.Path)
		refused := k.refused
		k.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if refused != "" && strings.HasSuffix(r.URL.Path, refused) {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`)
			return
		}
		if r.URL.Query().Get("watch") != "" {
			fmt.Fprint(w, `{"type":"MODIFIED","object":{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaTopic","metadata":{"name":"orders"}}}`+"\n")
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/kafkas"):
			fmt.Fprintf(w, kafkaList, listener)
		case strings.HasSuffix(r.URL.Path, "/kafkatopics"):
			fmt.Fprint(w, topicList)
		case strings.HasSuffix(r.URL.Path, "/kafkausers"):
			fmt.Fprint(w, `{"apiVersion":"kafka.strimzi.io/v1","kind":"KafkaUserList","metadata":{"resourceVersion":"5"},"items":[]}`)
		case strings.HasSuffix(r.URL.Path, "/pods"):
			fmt.Fprint(w, podList)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(k.Close)
	return k
}

type setup struct {
	*access.Client
	kube     *kube
	broker   *kfake.Cluster
	producer *kgo.Client
	keys     func() []int16 // the kinds of request that the verifier's client sent

	refuseACLs *atomic.Bool
}

func newSetup(t *testing.T) setup {
	t.Helper()
	listener := tlsListener(t)
	k := newKube(t, listener)
	broker, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	advertiseACLs(t, broker)
	refuseACLs := new(atomic.Bool)
	// The fake broker has no ACLs of its own.
	broker.ControlKey(int16(kmsg.DescribeACLs), func(r kmsg.Request) (kmsg.Response, error, bool) {
		broker.KeepControl()
		resp := r.ResponseKind().(*kmsg.DescribeACLsResponse)
		if refuseACLs.Load() {
			resp.ErrorCode = kerr.ClusterAuthorizationFailed.Code
			return resp, nil, true
		}
		resource := kmsg.NewDescribeACLsResponseResource()
		resource.ResourceType, resource.ResourceName, resource.ResourcePatternType = kmsg.ACLResourceTypeTopic, "orders", kmsg.ACLResourcePatternTypePrefixed
		acl := kmsg.NewDescribeACLsResponseResourceACL()
		acl.Principal, acl.Host, acl.Operation, acl.PermissionType = "User:CN=ghost", "*", kmsg.ACLOperationDescribeConfigs, kmsg.ACLPermissionTypeAllow
		resource.ACLs = append(resource.ACLs, acl)
		resp.Resources = append(resp.Resources, resource)
		return resp, nil, true
	})

	var mu sync.Mutex
	var keys []int16
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.ListenAddrs()...), kgo.RequestRetries(1), kgo.WithHooks(hook(func(key int16) {
		mu.Lock()
		defer mu.Unlock()
		keys = append(keys, key)
	})))
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	dyn, err := dynamic.NewForConfig(&rest.Config{Host: k.URL})
	if err != nil {
		t.Fatal(err)
	}
	c := access.Wrap("kafka", dyn, kadm.NewClient(client), nil)
	t.Cleanup(c.Close)
	return setup{Client: c, kube: k, broker: broker, producer: producer, refuseACLs: refuseACLs, keys: func() []int16 { mu.Lock(); defer mu.Unlock(); return slices.Clone(keys) }}
}

// advertiseACLs adds the ACL request to the list of requests that the fake
// broker says it knows. A client does not send a request that is not listed.
func advertiseACLs(t *testing.T, broker *kfake.Cluster) {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers(broker.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	req := kmsg.NewPtrApiVersionsRequest()
	req.ClientSoftwareName, req.ClientSoftwareVersion = "test", "1"
	known, err := req.RequestWith(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	acls := kmsg.NewApiVersionsResponseApiKey()
	acls.ApiKey, acls.MinVersion, acls.MaxVersion = int16(kmsg.DescribeACLs), 1, 3
	keys := append(slices.Clone(known.ApiKeys), acls)
	broker.ControlKey(int16(kmsg.ApiVersions), func(r kmsg.Request) (kmsg.Response, error, bool) {
		broker.KeepControl()
		resp := r.ResponseKind().(*kmsg.ApiVersionsResponse)
		resp.ApiKeys = keys
		return resp, nil, true
	})
}

type hook func(int16)

func (h hook) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	h(key)
}

// tlsListener presents its own certificate and its CA, and asks for a client
// certificate, as a Strimzi listener does.
func tlsListener(t *testing.T) string {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "cluster-ca v0"}, NotBefore: time.Unix(1000, 0), NotAfter: time.Now().AddDate(1, 0, 0), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "my-cluster-kafka"}, DNSNames: []string{"bootstrap"}, NotBefore: time.Unix(1000, 0), NotAfter: time.Now().AddDate(1, 0, 0)}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	l, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{ClientAuth: tls.RequireAnyClientCert, Certificates: []tls.Certificate{{Certificate: [][]byte{leafDER, caDER}, PrivateKey: key}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) { _ = c.(*tls.Conn).Handshake(); c.Close() }(conn)
		}
	}()
	return l.Addr().String()
}

func collect(t *testing.T, s setup) *snapshot.Snapshot {
	t.Helper()
	return s.Collect(context.Background(), "my-cluster", time.Now())
}

func TestCollect(t *testing.T) {
	s := newSetup(t)
	ctx := context.Background()
	for range 7 {
		if err := s.producer.ProduceSync(ctx, &kgo.Record{Topic: "orders", Partition: 0, Value: []byte("x")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	got := collect(t, s)
	var b strings.Builder
	if err := got.Write(&b); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(b.String(), "hunter2") {
		t.Error("a password from an environment variable or an annotation is in the snapshot")
	}

	topics, _, _ := got.Observed.Topics.Get()
	if len(topics) != 1 {
		t.Fatalf("topics = %+v", topics)
	}
	total := 0
	partitions, _, _ := topics[0].Partitions.Get()
	for _, p := range partitions {
		v, _ := p.End.Value()
		n := 0
		fmt.Sscan(fmt.Sprint(v), &n)
		total += n
	}
	if len(partitions) != 3 || total != 7 {
		t.Errorf("%d partitions, %d messages", len(partitions), total)
	}
	if declared, _, _ := got.Declared.Topics.Get(); len(declared) != 1 || declared[0].Name != "orders" {
		t.Errorf("a topic of another cluster was taken: %+v", declared)
	}
	acls, _, _ := got.Observed.ACLs.Get()
	if len(acls) != 1 || acls[0].Operation != "DESCRIBE_CONFIGS" || acls[0].PatternType != "PREFIXED" || acls[0].Permission != "ALLOW" || acls[0].ResourceType != "TOPIC" {
		t.Errorf("acls = %+v", acls)
	}
	listeners, _, _ := got.Observed.Listeners.Get()
	chain, why, ok := listeners[0].Chain.Get()
	if !ok || len(chain) != 2 || !chain[1].CA || chain[1].NotBefore.Unix() != 1000 {
		t.Errorf("chain = %+v, %v", chain, why)
	}
	pods, _, _ := got.Observed.Pods.Get()
	uses := pods[0].Containers[0].Secrets
	want := []snapshot.SecretUse{{Secret: "my-cluster-cluster-ca-cert", Via: "subPath"}, {Secret: "mixed", Via: "volume"}, {Secret: "from-env", Via: "env"}, {Secret: "from-all", Via: "env"}}
	if !slices.Equal(uses, want) || pods[0].Workload != "app" || pods[0].GraceSeconds != 45 || !pods[0].Ready {
		t.Errorf("pod = %+v", pods[0])
	}
	if side := report.SideUnread(got); side != "" {
		t.Errorf("%s side unread", side)
	}
	if _, err := report.Build(got, report.Options{}); err != nil {
		t.Error(err)
	}
	if v, _ := got.Cluster.StrimziVersion.Value(); v != "1.4.0" {
		t.Errorf("version = %v", v)
	}
}

// The client asks to read, and for nothing else.
func TestOnlyReadsAreSent(t *testing.T) {
	s := newSetup(t)
	group(t, s)
	collect(t, s)
	reads := []int16{int16(kmsg.ListOffsets), int16(kmsg.Metadata), int16(kmsg.OffsetFetch), int16(kmsg.FindCoordinator), int16(kmsg.DescribeGroups),
		int16(kmsg.ListGroups), int16(kmsg.ApiVersions), int16(kmsg.DescribeACLs), int16(kmsg.DescribeConfigs), int16(kmsg.ConsumerGroupDescribe)}
	sent := s.keys()
	for _, k := range sent {
		if !slices.Contains(reads, k) {
			t.Errorf("sent %s", kmsg.NameForKey(k))
		}
	}
	if len(sent) == 0 {
		t.Error("the hook saw no request")
	}
	for _, v := range s.kube.verbs {
		if !strings.HasPrefix(v, "GET ") || strings.Contains(v, "secrets") || strings.Contains(v, "/log") || !strings.Contains(v, "/namespaces/kafka/") {
			t.Errorf("sent %s", v)
		}
	}
}

func group(t *testing.T, s setup) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for p := range int32(3) {
		if err := s.producer.ProduceSync(ctx, &kgo.Record{Topic: "orders", Partition: p, Value: []byte("x")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	c, err := kgo.NewClient(kgo.SeedBrokers(s.broker.ListenAddrs()...), kgo.ConsumerGroup("orders-1"), kgo.ConsumeTopics("orders"), kgo.ClientID("app"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	c.PollFetches(ctx)
}

func TestGroupWithoutCommitHasUnknownOffsets(t *testing.T) {
	s := newSetup(t)
	group(t, s)
	groups, why, ok := s.DescribeGroups(context.Background()).Get()
	if !ok || len(groups) != 1 {
		t.Fatalf("groups = %+v, %v", groups, why)
	}
	members, _, _ := groups[0].Members.Get()
	commits, _, _ := groups[0].Commits.Get()
	if len(members) != 1 || members[0].ClientID != "app" || members[0].Host == "" || len(commits) != 3 {
		t.Fatalf("group = %+v", groups[0])
	}
	for _, c := range commits {
		if c.Offset.IsKnown() {
			t.Errorf("an offset that was never committed is %+v", c.Offset)
		}
	}
}

func TestRefusals(t *testing.T) {
	for path, reason := range map[string]func(*snapshot.Snapshot) (graph.Fact, bool){
		"/kafkatopics": func(s *snapshot.Snapshot) (graph.Fact, bool) { _, f, ok := s.Declared.Topics.Get(); return f, ok },
		"/pods":        func(s *snapshot.Snapshot) (graph.Fact, bool) { _, f, ok := s.Observed.Pods.Get(); return f, ok },
	} {
		s := newSetup(t)
		s.kube.refused = path
		if f, ok := reason(collect(t, s)); ok || f.Reason() != graph.Permission {
			t.Errorf("%s: %+v", path, f)
		}
	}
}

// The brokers leave a topic out of the full list if the caller may not see it.
// It must not be taken for a missing topic.
func TestHiddenTopicIsNotReportedAsMissing(t *testing.T) {
	s := newSetup(t)
	s.broker.ControlKey(int16(kmsg.Metadata), func(r kmsg.Request) (kmsg.Response, error, bool) {
		s.broker.KeepControl()
		req := r.(*kmsg.MetadataRequest)
		if len(req.Topics) == 0 && req.Topics != nil {
			return nil, nil, false // brokers only
		}
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		b := kmsg.NewMetadataResponseBroker()
		host, port, _ := net.SplitHostPort(s.broker.ListenAddrs()[0])
		b.Host = host
		fmt.Sscan(port, &b.Port)
		resp.Brokers = append(resp.Brokers, b)
		for _, x := range req.Topics {
			refused := kmsg.NewMetadataResponseTopic()
			refused.Topic, refused.ErrorCode = x.Topic, kerr.TopicAuthorizationFailed.Code
			resp.Topics = append(resp.Topics, refused)
		}
		return resp, nil, true
	})
	got := collect(t, s)
	r, err := report.Build(got, report.Options{Checks: []string{"topics", "replication"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range r.Divergences {
		t.Errorf("false divergence: %s", *d.Record.Key)
	}
	topics, _, _ := got.Observed.Topics.Get()
	if len(topics) != 1 {
		t.Fatalf("topics = %+v", topics)
	}
	if _, why, ok := topics[0].Partitions.Get(); ok || why.Reason() != graph.Permission {
		t.Errorf("partitions: %v", why)
	}
}

func TestRefusedACLsAreNotAnEmptyList(t *testing.T) {
	s := newSetup(t)
	s.refuseACLs.Store(true)
	if acls, why, ok := s.DescribeAcls(context.Background()).Get(); ok || why.Reason() != graph.Permission {
		t.Errorf("acls = %+v, %v", acls, why)
	}
}

func TestUnreachable(t *testing.T) {
	s := newSetup(t)
	s.broker.Close()
	s.kube.CloseClientConnections()
	s.kube.Server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	got := s.Collect(ctx, "my-cluster", time.Now())
	if side := report.SideUnread(got); side == "" {
		t.Error("nothing says that the cluster is unreachable")
	}
	_, why, ok := got.Observed.Topics.Get()
	if ok || why.Reason() != graph.Unreachable {
		t.Errorf("topics: %v %v", ok, why)
	}
}

func TestWatch(t *testing.T) {
	s := newSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	events, err := s.WatchStrimzi(ctx, "KafkaTopic")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := <-events; !ok {
		t.Error("no event")
	}
	if _, ok := <-events; ok {
		t.Error("the channel stays open after the watch ended")
	}
}
