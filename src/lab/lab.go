// Package lab makes disposable clusters, and is the only way in which this
// repository's test tools write to a cluster. Each cluster carries the ID of the
// run that made it, and every write first looks for that mark.
package lab

import (
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/MannanSaood/voight/deploy"
	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

var (
	// ErrForeign means that a cluster was not made by this run.
	ErrForeign = errors.New("the cluster does not carry the mark of this run, so it is not touched")
	// ErrTool means that a program that the lab needs is not installed.
	ErrTool = errors.New("not installed")
)

const (
	// Namespace holds the operator and the Kafka cluster.
	Namespace = "kafka"
	mark      = "voight-lab"
	prefix    = "voight-lab-"

	nodeImage  = "kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5"
	Kubernetes = "1.37.0" // what this node image runs
)

//go:embed start.json
var start []byte

// DefaultStart is the cluster that a run begins with, if it names no other.
func DefaultStart() []map[string]any {
	var out []map[string]any
	if err := json.Unmarshal(start, &out); err != nil {
		panic(err) // the file is part of the program
	}
	return out
}

type Options struct {
	Strimzi string // the version of the operator. Empty means 1.4.0
	Start   []map[string]any
	Nodes   int  // Kubernetes nodes. 0 means 1
	Proxy   bool // put a proxy between the operators and the API server
	Log     io.Writer
	Empty   bool // install the operator only, and no Kafka cluster
	K3s     bool // use k3s on this machine, and not kind. Only in CI
}

// Lab is one disposable cluster.
type Lab struct {
	ID    string
	Name  string // of the Kafka cluster
	dir   string
	log   io.Writer
	nodes int
	k3s   *exec.Cmd

	Proxy    *Proxy
	verifier *access.Client
	Admin    *Admin
}

// At describes a cluster that exists already. Nothing can be written to it
// unless it carries the mark of the run. This is for testing the guard.
func At(kubeconfig, runID string) (*Lab, error) {
	b, err := os.ReadFile(kubeconfig)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return nil, err
	}
	l := &Lab{ID: runID, dir: dir, log: io.Discard}
	return l, os.WriteFile(l.Path("admin"), b, 0o600)
}

// New makes a cluster, and waits until the verifier finds nothing on it. After
// an error nothing is left.
func New(ctx context.Context, o Options) (_ *Lab, err error) {
	tools := []string{"docker", "kind", "kubectl"}
	if o.K3s {
		tools = []string{"k3s", "kubectl"}
	}
	for _, tool := range tools {
		if _, err := exec.LookPath(tool); err != nil {
			return nil, fmt.Errorf("%s: %w", tool, ErrTool)
		}
	}
	if o.Strimzi == "" {
		o.Strimzi = "1.4.0"
	}
	if o.Log == nil {
		o.Log = io.Discard
	}
	id := make([]byte, 4)
	rand.Read(id)
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return nil, err
	}
	l := &Lab{ID: hex.EncodeToString(id), dir: dir, log: o.Log, nodes: max(o.Nodes, 1)}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.Close())
		}
	}()

	l.Say("making the cluster")
	if o.K3s {
		l.nodes = 0
		if err := l.startK3s(ctx); err != nil {
			return nil, err
		}
	} else if _, err := run(ctx, l.config(), "kind", "create", "cluster", "--name", prefix+l.ID, "--image", nodeImage, "--kubeconfig", l.Path("admin"), "--wait", "5m", "--config", "-"); err != nil {
		return nil, err
	}
	// The mark goes on before anything else. This is the one write that cannot
	// look for it, and the credential is from a cluster made two lines above.
	if _, err := run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "--namespace", "kube-system", "create", "configmap", mark, "--from-literal=run="+l.ID); err != nil {
		return nil, err
	}
	if _, err := l.Kubectl(ctx, nil, "create", "namespace", Namespace); err != nil {
		return nil, err
	}
	if o.Proxy {
		if l.Proxy, err = l.startProxy(ctx); err != nil {
			return nil, err
		}
	}
	l.Say("installing Strimzi " + o.Strimzi)
	if err := l.Install(ctx, o.Strimzi); err != nil {
		return nil, err
	}
	if _, err := l.Kubectl(ctx, []byte(deploy.VerifierRBAC), "apply", "-f", "-"); err != nil {
		return nil, err
	}
	if o.Empty {
		return l, nil
	}
	if err := l.deploy(ctx, o.Start); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *Lab) Say(what string) {
	fmt.Fprintf(l.log, "%s lab %s: %s\n", time.Now().Format(time.TimeOnly), l.ID, what)
}

// Path returns a path in the private directory of this run.
func (l *Lab) Path(name string) string { return filepath.Join(l.dir, name) }

// Close removes the cluster and its credentials. It also works after the run was
// stopped. A cluster given to At is left alone.
func (l *Lab) Close() error {
	l.disconnect()
	if l.Proxy != nil {
		l.Proxy.close()
	}
	var err error
	if l.nodes > 0 {
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
		defer stop()
		for i := range l.nodes { // a paused machine cannot be removed
			run(ctx, nil, "docker", "unpause", l.machine(i))
		}
		_, err = run(ctx, nil, "kind", "delete", "cluster", "--name", prefix+l.ID, "--kubeconfig", l.Path("admin"))
		l.Say("removed")
	}
	if l.k3s != nil {
		l.stopK3s()
	}
	return errors.Join(err, os.RemoveAll(l.dir))
}

func (l *Lab) disconnect() {
	if l.verifier != nil {
		l.verifier.Close()
		l.verifier = nil
	}
	if l.Admin != nil {
		l.Admin.close()
		l.Admin = nil
	}
}

// Exists says whether the machines of the cluster are still there.
func (l *Lab) Exists(ctx context.Context) (bool, error) {
	out, err := run(ctx, nil, "docker", "ps", "--all", "--quiet", "--filter", "label=io.x-k8s.kind.cluster="+prefix+l.ID)
	return len(bytes.TrimSpace(out)) > 0, err
}

func (l *Lab) machine(i int) string {
	if i == 0 {
		return prefix + l.ID + "-control-plane"
	}
	return prefix + l.ID + "-worker"
}

const (
	firstPort = 32200 // the bootstrap address. Broker n has the port after it plus n
	ports     = 7
	portsK3s  = 41 // nothing has to be forwarded into a container there
)

func (l *Lab) config() []byte {
	var b strings.Builder
	b.WriteString("kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n  - role: control-plane\n    extraPortMappings:\n")
	for i := range ports {
		fmt.Fprintf(&b, "      - { containerPort: %d, hostPort: %[1]d, listenAddress: 127.0.0.1 }\n", firstPort+i)
	}
	if l.nodes > 1 {
		b.WriteString("  - role: worker\n")
	}
	return []byte(b.String())
}

// guard is asked before every write.
func (l *Lab) guard(ctx context.Context) error {
	out, err := run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "--request-timeout=60s", "--namespace", "kube-system",
		"get", "configmap", mark, "--ignore-not-found", "-o", "jsonpath={.data.run}")
	if err != nil {
		return fmt.Errorf("the mark could not be read, so nothing is written: %w", err)
	}
	if l.ID == "" || string(out) != l.ID {
		return ErrForeign
	}
	return nil
}

// Kubectl writes to the cluster, or waits for it.
func (l *Lab) Kubectl(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	if err := l.guard(ctx); err != nil {
		return nil, err
	}
	return run(ctx, stdin, "kubectl", append([]string{"--kubeconfig", l.Path("admin"), "--namespace", Namespace}, args...)...)
}

// Get reads objects as the administrator.
func (l *Lab) Get(ctx context.Context, into any, args ...string) error {
	out, err := run(ctx, nil, "kubectl", append([]string{"--kubeconfig", l.Path("admin"), "--namespace", Namespace, "--request-timeout=60s", "get", "-o", "json"}, args...)...)
	if err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(out))
	d.UseNumber()
	return d.Decode(into)
}

// Machine runs a command on one of the cluster's machines.
func (l *Lab) Machine(ctx context.Context, i int, args ...string) ([]byte, error) {
	if err := l.guard(ctx); err != nil {
		return nil, err
	}
	return run(ctx, nil, "docker", append([]string{"exec", l.machine(i)}, args...)...)
}

// Install installs a released version of the operator, or replaces the running
// one with it.
func (l *Lab) Install(ctx context.Context, version string) error {
	manifest, err := Manifest(ctx, version)
	if err != nil {
		return err
	}
	if _, err := l.Kubectl(ctx, manifest, "apply", "--server-side", "--force-conflicts", "-f", "-"); err != nil {
		return err
	}
	if l.Proxy != nil {
		if _, err := l.Kubectl(ctx, nil, "set", "env", "deployment/strimzi-cluster-operator", "KUBERNETES_MASTER="+l.Proxy.URL); err != nil {
			return err
		}
	}
	_, err = l.Kubectl(ctx, nil, "rollout", "status", "deployment/strimzi-cluster-operator", "--timeout=5m")
	if err != nil {
		if l.Proxy != nil {
			l.Say(fmt.Sprintf("the proxy has seen %d requests", l.Proxy.Seen()))
		}
		l.explain(ctx)
	}
	return err
}

// explain prints the state of the pods and the end of their logs. It is for a
// cluster that did not get ready, so it also works after the time limit.
func (l *Lab) explain(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	for _, args := range [][]string{
		{"get", "pods", "-o", "wide"},
		{"get", "kafka", "-o", "jsonpath={.items[*].status.clusterId} {.items[*].status.conditions}"},
		{"logs", "-l", "name=strimzi-cluster-operator", "--tail=40", "--prefix"},
		{"logs", "-l", "strimzi.io/kind=Kafka", "--tail=15", "--prefix"},
	} {
		out, err := run(ctx, nil, "kubectl", append([]string{"--kubeconfig", l.Path("admin"), "--namespace", Namespace}, args...)...)
		if err != nil {
			out = append(out, err.Error()...)
		}
		l.Say(string(out))
	}
}

// Manifest returns the installation file of a released version. It is fetched
// once.
func Manifest(ctx context.Context, version string) ([]byte, error) {
	cache, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	name := "strimzi-cluster-operator-" + version + ".yaml"
	path := filepath.Join(cache, "voight", name)
	b, err := os.ReadFile(path)
	if err != nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://github.com/strimzi/strimzi-kafka-operator/releases/download/"+version+"/"+name, nil)
		if err != nil {
			return nil, err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("Strimzi %s cannot be obtained: %s", version, res.Status)
		}
		if b, err = io.ReadAll(res.Body); err != nil {
			return nil, err
		}
		if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, b, 0o644)); err != nil {
			return nil, err
		}
	}
	return namespaceOf.ReplaceAll(b, []byte("namespace: "+Namespace)), nil
}

// Snapshot reads the cluster with the verifier's own credentials.
func (l *Lab) Snapshot(ctx context.Context) (*snapshot.Snapshot, error) {
	if l.verifier == nil {
		return nil, errors.New("the verifier has no credential for this cluster")
	}
	s := l.verifier.Collect(ctx, l.Name, time.Now())
	if side := report.SideUnread(s); side != "" {
		return nil, fmt.Errorf("the %s side of the cluster could not be read at all", side)
	}
	return s, nil
}

// Verifier returns a second connection with the verifier's credentials.
func (l *Lab) Verifier() (*access.Client, error) {
	return access.New(Namespace, l.Path("verifier"), l.Path("kafka.json"))
}

// run runs a program. The longest wait that is asked of one is 25 minutes.
func run(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	ctx, stop := context.WithTimeout(ctx, 30*time.Minute)
	defer stop()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = bytes.NewReader(stdin)
	cmd.WaitDelay = 5 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		words := []string{name}
		for _, a := range args { // the command, without options and their values
			if len(words) < 4 && !strings.HasPrefix(a, "-") && !strings.HasPrefix(a, "/") && a != Namespace {
				words = append(words, a)
			}
		}
		text := strings.TrimSpace(stderr.String())
		if i := len(text) - 800; i > 0 {
			text = text[i:]
		}
		return stdout.Bytes(), fmt.Errorf("%s: %w: %s", strings.Join(words, " "), err, text)
	}
	return stdout.Bytes(), nil
}
