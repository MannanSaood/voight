package lab

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"voight/src/classify"
	"voight/src/report"
)

const (
	api          = "kafka.strimzi.io/v1"
	adminUser    = "voight-lab"
	verifierUser = "voight-verifier"
	driverUser   = "voight-driver" // also the driver's topic and group

	// DriverTopic is the topic of the lab's own producer and consumer.
	DriverTopic = driverUser
)

var namespaceOf = regexp.MustCompile(`namespace: \S+`)

// complete returns the resources with what the lab itself needs: addresses that
// lead to this machine, an administrator, the verifier, and the driver with its
// topic. The caller's list stays as it is.
func (l *Lab) complete(start []map[string]any) ([]map[string]any, error) {
	if start == nil {
		start = DefaultStart()
	}
	var out []map[string]any
	b, err := json.Marshal(start)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	l.Name = ""
	for _, r := range out {
		if r["kind"] != "Kafka" {
			continue
		}
		if l.Name != "" {
			return nil, errors.New("the start resources hold more than one Kafka cluster")
		}
		l.Name, _ = object(r, "metadata")["name"].(string)
		ca, _ := object(r, "spec")["clusterCa"].(map[string]any)
		valid, okValid := ca["validityDays"].(float64)
		renew, okRenew := ca["renewalDays"].(float64)
		l.due = okValid && okRenew && renew >= valid
		kafka := object(r, "spec", "kafka")
		if a := object(kafka, "authorization"); a["type"] == "simple" {
			users, _ := a["superUsers"].([]any)
			a["superUsers"] = append(users, "CN="+adminUser)
		}
		listeners, _ := kafka["listeners"].([]any)
		if len(listeners) != 1 {
			return nil, errors.New("the lab needs one listener")
		}
		first, _ := listeners[0].(map[string]any)
		if first["type"] != "nodeport" || first["tls"] != true {
			return nil, errors.New("the lab needs a listener of type nodeport with TLS")
		}
		c := object(first, "configuration")
		c["bootstrap"] = map[string]any{"nodePort": firstPort, "alternativeNames": []string{"localhost"}}
		var brokers []map[string]any
		n := ports
		if l.k3s != nil {
			n = portsK3s
		}
		for i := range n - 1 {
			brokers = append(brokers, map[string]any{"broker": i, "nodePort": firstPort + 1 + i, "advertisedHost": "localhost", "advertisedPort": firstPort + 1 + i})
		}
		c["brokers"] = brokers
		if l.Proxy != nil {
			env := []map[string]any{{"name": "KUBERNETES_MASTER", "value": l.Proxy.URL}}
			for _, name := range []string{"topicOperatorContainer", "userOperatorContainer"} {
				object(r, "spec", "entityOperator", "template", name)["env"] = env
			}
		}
	}
	if l.Name == "" {
		return nil, errors.New("the start resources hold no Kafka cluster")
	}
	for _, r := range out {
		object(r, "metadata")["namespace"] = Namespace
	}
	rule := func(kind, name string, operations ...string) map[string]any {
		resource := map[string]any{"type": kind}
		if name != "" {
			resource["name"] = name
		}
		return map[string]any{"resource": resource, "operations": operations}
	}
	add := func(kind, name string, spec map[string]any) {
		if slices.ContainsFunc(out, func(r map[string]any) bool { return r["kind"] == kind && object(r, "metadata")["name"] == name }) {
			return // a restored cluster has them already
		}
		out = append(out, map[string]any{"apiVersion": api, "kind": kind, "spec": spec,
			"metadata": map[string]any{"name": name, "namespace": Namespace, "labels": map[string]any{"strimzi.io/cluster": l.Name}}})
	}
	user := func(acls ...map[string]any) map[string]any {
		return map[string]any{"authentication": map[string]any{"type": "tls"}, "authorization": map[string]any{"type": "simple", "acls": acls}}
	}
	add("KafkaUser", adminUser, map[string]any{"authentication": map[string]any{"type": "tls"}})
	add("KafkaUser", verifierUser, user(rule("cluster", "", "Describe"), rule("topic", "*", "Describe", "DescribeConfigs"), rule("group", "*", "Describe")))
	add("KafkaUser", driverUser, user(rule("topic", driverUser, "Read", "Write", "Describe"), rule("group", driverUser, "Read", "Describe")))
	// Kafka's advice for no loss with one broker down: three replicas, two in
	// sync, and a producer that waits for all of them.
	// https://kafka.apache.org/documentation/#brokerconfigs_min.insync.replicas
	add("KafkaTopic", DriverTopic, map[string]any{"partitions": 3, "replicas": 3, "config": map[string]any{"min.insync.replicas": 2}})
	return out, nil
}

// object returns the object at a path, and makes it if it is missing.
func object(m map[string]any, path ...string) map[string]any {
	for _, p := range path {
		next, ok := m[p].(map[string]any)
		if !ok {
			next = map[string]any{}
			m[p] = next
		}
		m = next
	}
	return m
}

func (l *Lab) deploy(ctx context.Context, start []map[string]any) error {
	resources, err := l.complete(start)
	if err != nil {
		return err
	}
	l.Say("starting Kafka")
	if err := l.Apply(ctx, resources...); err != nil {
		return err
	}
	if err := l.Adopt(ctx, l.Name); err != nil {
		return err
	}
	l.Say("waiting until the verifier finds nothing")
	return l.WaitClean(ctx, 25*time.Minute) // thousands of topics on distant machines take 14
}

// Adopt waits for a Kafka cluster that is in the resources already, and takes the
// credentials of the lab's own users.
func (l *Lab) Adopt(ctx context.Context, name string) error {
	l.Name = name
	if _, err := l.Kubectl(ctx, nil, "wait", "kafka/"+l.Name, "--for=condition=Ready", "--timeout=25m"); err != nil {
		l.explain(ctx)
		return err
	}
	users := []string{"kafkauser/" + adminUser, "kafkauser/" + verifierUser, "kafkauser/" + driverUser}
	if _, err := l.Kubectl(ctx, nil, append(append([]string{"wait"}, users...), "--for=condition=Ready", "--timeout=10m")...); err != nil {
		return err
	}
	return l.connect(ctx)
}

// Apply writes resources.
func (l *Lab) Apply(ctx context.Context, resources ...map[string]any) error {
	b, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": resources})
	if err != nil {
		return err
	}
	_, err = l.Kubectl(ctx, b, "apply", "--server-side", "--force-conflicts", "-f", "-")
	return err
}

// secret writes one entry of a Secret to a private file. The lab may read these
// Secrets, because it made the cluster. The verifier never does.
func (l *Lab) secret(ctx context.Context, name, entry, file string) error {
	var s struct{ Data map[string]string }
	if err := l.Get(ctx, &s, "secret", name); err != nil {
		return err
	}
	b, err := base64.StdEncoding.DecodeString(s.Data[entry])
	if err != nil || len(b) == 0 {
		return fmt.Errorf("Secret %s has no entry %s", name, entry)
	}
	return os.WriteFile(l.Path(file), b, 0o600)
}

func (l *Lab) connect(ctx context.Context) error {
	l.disconnect()
	if err := l.secret(ctx, l.Name+"-cluster-ca-cert", "ca.crt", "ca.crt"); err != nil {
		return err
	}
	for _, user := range []string{adminUser, verifierUser, driverUser} {
		if err := errors.Join(l.secret(ctx, user, "user.crt", user+".crt"), l.secret(ctx, user, "user.key", user+".key")); err != nil {
			return err
		}
	}
	bootstrap := fmt.Sprintf("localhost:%d", firstPort)
	listener := ""
	var kafka map[string]any
	if err := l.Get(ctx, &kafka, "kafka", l.Name); err != nil {
		return err
	}
	if all, _ := object(kafka, "spec", "kafka")["listeners"].([]any); len(all) > 0 {
		first, _ := all[0].(map[string]any)
		listener, _ = first["name"].(string)
	}
	b, err := json.Marshal(map[string]any{"bootstrap": []string{bootstrap}, "ca_file": l.Path("ca.crt"), "cert_file": l.Path(verifierUser + ".crt"),
		"key_file": l.Path(verifierUser + ".key"), "listeners": map[string]string{listener: bootstrap}})
	if err != nil {
		return err
	}
	if err := os.WriteFile(l.Path("kafka.json"), b, 0o600); err != nil {
		return err
	}

	// The verifier's own Kubernetes credential, in place of the administrator's.
	token, err := l.Kubectl(ctx, nil, "create", "token", verifierUser, "--duration=24h")
	if err != nil {
		return err
	}
	out, err := run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "config", "view", "--raw", "--minify", "-o", "json")
	if err != nil {
		return err
	}
	var c map[string]any
	if err := json.Unmarshal(out, &c); err != nil {
		return err
	}
	name := "verifier"
	c["users"] = []any{map[string]any{"name": name, "user": map[string]any{"token": string(token)}}}
	contexts, _ := c["contexts"].([]any)
	for _, x := range contexts {
		object(x.(map[string]any), "context")["user"] = name
	}
	if b, err = json.Marshal(c); err != nil {
		return err
	}
	if err := os.WriteFile(l.Path("verifier"), b, 0o600); err != nil {
		return err
	}
	if l.verifier, err = l.Verifier(); err != nil {
		return err
	}
	l.Admin, err = l.newAdmin()
	return err
}

// WaitClean waits until the verifier has read everything and finds nothing. If
// the start resources ask for a certificate that is due for renewal from its
// first day, that finding is part of the start and is not waited for.
func (l *Lab) WaitClean(ctx context.Context, limit time.Duration) error {
	end := time.Now().Add(limit)
	for {
		what := ""
		s, err := l.Snapshot(ctx)
		if err == nil {
			var r *report.Report
			if r, err = report.Build(s, report.Options{}); err == nil {
				found := slices.DeleteFunc(r.Divergences, func(d classify.Result) bool {
					f := d.Record.Difference.Field
					return l.due && strings.HasPrefix(f, "identity.") && strings.HasSuffix(f, ".expiry")
				})
				switch gaps := Unread(s); {
				case len(found) > 0:
					what = "it finds " + *found[0].Record.Key
				case len(gaps) > 0:
					what = "it cannot read " + gaps[0]
				default:
					return nil
				}
			}
		}
		if err != nil {
			what = err.Error()
		}
		if time.Now().After(end) {
			return fmt.Errorf("the verifier is not satisfied after %s: %s", limit, what)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}

// Versions is what the cluster runs, seen by the administrator. The images are
// digests, by name.
func (l *Lab) Versions(ctx context.Context) (kubernetes, kafka string, images map[string]string, err error) {
	var v struct{ ServerVersion struct{ GitVersion string } }
	out, err := run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "version", "-o", "json")
	if err != nil {
		return "", "", nil, err
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return "", "", nil, err
	}
	kubernetes = v.ServerVersion.GitVersion
	if kubernetes != "" && kubernetes[0] == 'v' {
		kubernetes = kubernetes[1:]
	}
	var pods struct {
		Items []struct {
			Metadata struct{ Annotations map[string]string }
			Status   struct {
				ContainerStatuses []struct{ Name, Image, ImageID string }
			}
		}
	}
	if err := l.Get(ctx, &pods, "pods"); err != nil {
		return "", "", nil, err
	}
	images = map[string]string{"node": digest.FindString(nodeImage)}
	running := map[string]bool{}
	for _, p := range pods.Items {
		if v := p.Metadata.Annotations["strimzi.io/kafka-version"]; v != "" {
			running[v] = true
		}
		for _, c := range p.Status.ContainerStatuses {
			if d := digest.FindString(c.ImageID); d != "" {
				images[c.Name] = d
			}
		}
	}
	if len(running) == 1 {
		kafka = slices.Collect(maps.Keys(running))[0]
	}
	return kubernetes, kafka, images, nil
}

var digest = regexp.MustCompile(`sha256:[0-9a-f]{64}`)
