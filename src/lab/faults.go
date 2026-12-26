package lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
)

const webhook = "fault.voight-lab.invalid"

// Fault is one active fault.
type Fault struct {
	Type, Target string
	lab          *Lab

	stop   func(context.Context) (graph.Fact, error)
	remove func(context.Context) error // undoes it, however far the start came
}

// APIFaults are the faults that need the proxy.
func APIFaults() []string {
	return []string{"api-conflict", "api-throttle", "api-timeout", "watch-drop", "webhook-fail", "lease-expire"}
}

func count(n int, how string) graph.Fact { return finding.Known(n, how) }

// Break starts a fault. Target is a broker pod, for the types that need one. The
// fault is returned also after an error, so that it can be removed.
func (l *Lab) Break(ctx context.Context, kind, target string) (*Fault, error) {
	f := &Fault{Type: kind, Target: target, lab: l, remove: func(context.Context) error { return nil }}
	f.stop = func(context.Context) (graph.Fact, error) { return count(0, "the fault did not start"), nil }
	if err := l.guard(ctx); err != nil {
		return f, err
	}
	if slices.Contains(APIFaults(), kind) {
		return f, f.api(ctx)
	}
	switch kind {
	case "broker-kill":
		return f, f.kill(ctx)
	case "slow-isr":
		return f, f.slow(ctx)
	case "network-partition":
		return f, f.cut(ctx)
	case "node-loss":
		return f, f.loseNode(ctx)
	}
	return f, fmt.Errorf("fault type %q", kind)
}

// End measures what the fault did, removes it, and looks whether it is gone.
func (f *Fault) End(ctx context.Context) (graph.Fact, error) {
	affected, err := f.stop(ctx)
	return affected, errors.Join(err, f.remove(ctx))
}

func (f *Fault) api(ctx context.Context) error {
	p := f.lab.Proxy
	if p == nil {
		return errors.New("this cluster was made without the proxy that API faults need")
	}
	if p.Seen() == 0 {
		return errors.New("no request of the operator has reached the proxy")
	}
	if f.Type == "webhook-fail" {
		// A webhook that never answers, for what the operators write. The
		// administrator's own writes pass.
		hook := map[string]any{"apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingWebhookConfiguration", "metadata": map[string]any{"name": mark},
			"webhooks": []any{map[string]any{"name": webhook, "failurePolicy": "Fail", "sideEffects": "None", "admissionReviewVersions": []string{"v1"}, "timeoutSeconds": 2,
				"clientConfig":    map[string]any{"url": "https://127.0.0.1:1/"},
				"matchConditions": []any{map[string]any{"name": "operators", "expression": "request.userInfo.username.startsWith('system:serviceaccount:" + Namespace + ":')"}},
				"rules": []any{map[string]any{"apiGroups": []string{"kafka.strimzi.io"}, "apiVersions": []string{"*"}, "operations": []string{"CREATE", "UPDATE"},
					"resources": []string{"*/*"}}}}}}
		f.remove = func(ctx context.Context) error {
			_, err := f.lab.Kubectl(ctx, nil, "delete", "validatingwebhookconfiguration", mark, "--ignore-not-found")
			return err
		}
		b, err := json.Marshal(hook)
		if err != nil {
			return err
		}
		if _, err := f.lab.Kubectl(ctx, b, "apply", "-f", "-"); err != nil {
			return err
		}
	}
	if err := p.begin(f.Type); err != nil {
		return err
	}
	f.stop = func(ctx context.Context) (graph.Fact, error) {
		expired, err := true, error(nil)
		if f.Type == "lease-expire" {
			expired, err = f.leaseExpired(ctx) // before the lease can be renewed again
		}
		n := p.end()
		if err != nil {
			return finding.Unknown(graph.Unreachable, "the operator's lease"), nil
		}
		if !expired {
			return count(0, "Kubernetes: the lease was still valid"), nil
		}
		return count(n, "proxy: requests that the fault refused"), nil
	}
	return nil
}

func (f *Fault) leaseExpired(ctx context.Context) (bool, error) {
	var l struct {
		Spec struct {
			LeaseDurationSeconds int
			RenewTime            time.Time
		}
	}
	if err := f.lab.Get(ctx, &l, "lease", "strimzi-cluster-operator"); err != nil {
		return false, err
	}
	return time.Since(l.Spec.RenewTime) > time.Duration(l.Spec.LeaseDurationSeconds)*time.Second, nil
}

type pod struct {
	Metadata struct {
		Name, UID string
	}
	Spec   struct{ NodeName string }
	Status struct {
		PodIP string
	}
}

func (f *Fault) pod(ctx context.Context) (pod, error) {
	var p pod
	return p, f.lab.Get(ctx, &p, "pod", f.Target)
}

func (f *Fault) kill(ctx context.Context) error {
	before, err := f.pod(ctx)
	if err != nil {
		return err
	}
	f.stop = func(ctx context.Context) (graph.Fact, error) {
		var pods struct{ Items []pod }
		if err := f.lab.Get(ctx, &pods, "pods"); err != nil {
			return finding.Unknown(graph.Unreachable, "the broker's pod"), nil
		}
		for _, p := range pods.Items {
			if p.Metadata.UID == before.Metadata.UID {
				return count(0, "Kubernetes: the pod was not replaced"), nil
			}
		}
		return count(1, "Kubernetes: pods that were replaced"), nil
	}
	_, err = f.lab.Kubectl(ctx, nil, "delete", "pod", f.Target, "--force", "--grace-period=0")
	return err
}

// machineOf returns the machine that a pod runs on.
func (l *Lab) machineOf(p pod) int {
	if p.Spec.NodeName == l.machine(0) {
		return 0
	}
	return 1
}

// slow delays everything that one broker sends, for longer than the other
// brokers wait for it, so that it leaves the in-sync replicas.
func (f *Fault) slow(ctx context.Context) error {
	p, err := f.pod(ctx)
	if err != nil {
		return err
	}
	at := f.lab.machineOf(p)
	id, err := strconv.Atoi(f.Target[strings.LastIndex(f.Target, "-")+1:])
	if err != nil {
		return err
	}
	out, err := f.lab.Machine(ctx, at, "sh", "-c", `crictl inspectp --output go-template --template '{{.info.pid}}' $(crictl pods --state ready --name "^$0$" -q)`, f.Target)
	if err != nil {
		return err
	}
	pid := strings.TrimSpace(string(out))
	tc := func(ctx context.Context, args ...string) ([]byte, error) {
		return f.lab.Machine(ctx, at, append([]string{"nsenter", "-t", pid, "-n", "tc", "qdisc"}, args...)...)
	}
	f.remove = func(ctx context.Context) error {
		if out, err := tc(ctx, "show", "dev", "eth0"); err != nil || !strings.Contains(string(out), "netem") {
			return nil // the pod is gone, and its network with it
		}
		if _, err := tc(ctx, "del", "dev", "eth0", "root"); err != nil {
			return err
		}
		if out, err := tc(ctx, "show", "dev", "eth0"); err != nil || strings.Contains(string(out), "netem") {
			return errors.Join(err, errors.New("the delay is still there"))
		}
		return nil
	}
	if _, err := tc(ctx, "add", "dev", "eth0", "root", "netem", "delay", "20s", "limit", "100000"); err != nil {
		return err
	}
	// Looks once per second for partitions whose in-sync replicas miss the broker.
	watching, stop := context.WithCancel(context.WithoutCancel(ctx))
	missing := map[string]bool{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for watching.Err() == nil {
			look, end := context.WithTimeout(watching, 10*time.Second)
			topics, err := f.lab.Admin.ListTopicsWithInternal(look)
			end()
			if err == nil {
				for _, t := range topics {
					for _, p := range t.Partitions {
						if slices.Contains(p.Replicas, int32(id)) && !slices.Contains(p.ISR, int32(id)) {
							missing[fmt.Sprint(t.Topic, p.Partition)] = true
						}
					}
				}
			}
			select {
			case <-watching.Done():
			case <-time.After(time.Second):
			}
		}
	}()
	f.stop = func(context.Context) (graph.Fact, error) {
		stop()
		<-done
		return count(len(missing), "Kafka Metadata: partitions that lost the broker from their in-sync replicas"), nil
	}
	return nil
}

var packets = regexp.MustCompile(`(?m)^\s*(\d+)\s+\d+\s+DROP`)

// cut drops every packet between one broker and everything else but its machine.
func (f *Fault) cut(ctx context.Context) error {
	p, err := f.pod(ctx)
	if err != nil {
		return err
	}
	if p.Status.PodIP == "" {
		return fmt.Errorf("pod %s has no address", f.Target)
	}
	at := f.lab.machineOf(p)
	rules := func(ctx context.Context, what ...string) error {
		var all error
		for _, side := range []string{"--source", "--destination"} {
			_, err := f.lab.Machine(ctx, at, append(append([]string{"iptables", "--wait"}, what...), side, p.Status.PodIP, "-j", "DROP", "-m", "comment", "--comment", mark)...)
			all = errors.Join(all, err)
		}
		return all
	}
	list := func(ctx context.Context) ([]string, error) {
		out, err := f.lab.Machine(ctx, at, "iptables", "--wait", "-L", "FORWARD", "-v", "-n", "-x")
		var mine []string
		for line := range strings.Lines(string(out)) {
			if strings.Contains(line, mark) {
				mine = append(mine, line)
			}
		}
		return mine, err
	}
	f.stop = func(ctx context.Context) (graph.Fact, error) {
		mine, err := list(ctx)
		if err != nil {
			return finding.Unknown(graph.Unreachable, "the counters of the network rules"), nil
		}
		n := 0
		for _, line := range mine {
			if m := packets.FindStringSubmatch(line); m != nil {
				x, _ := strconv.Atoi(m[1])
				n += x
			}
		}
		return count(n, "iptables: packets that were dropped"), nil
	}
	f.remove = func(ctx context.Context) error {
		mine, err := list(ctx)
		if err != nil || len(mine) == 0 {
			return err
		}
		if err := rules(ctx, "-D", "FORWARD"); err != nil {
			return err
		}
		if mine, err = list(ctx); err == nil && len(mine) > 0 {
			err = errors.New("a network rule is still there")
		}
		return err
	}
	return rules(ctx, "-I", "FORWARD")
}

// loseNode stops the machine that a broker runs on.
func (f *Fault) loseNode(ctx context.Context) error {
	p, err := f.pod(ctx)
	if err != nil {
		return err
	}
	at := f.lab.machineOf(p)
	if at == 0 {
		return errors.New("the machine of the API server cannot be the one that is lost")
	}
	name := f.lab.machine(at)
	f.remove = func(ctx context.Context) error {
		if err := f.lab.guard(ctx); err != nil {
			return err
		}
		if out, err := run(ctx, nil, "docker", "inspect", "--format", "{{.State.Paused}}", name); err != nil || strings.TrimSpace(string(out)) != "true" {
			return err
		}
		if _, err := run(ctx, nil, "docker", "unpause", name); err != nil {
			return err
		}
		_, err := f.lab.Kubectl(ctx, nil, "wait", "node/"+name, "--for=condition=Ready", "--timeout=5m")
		return err
	}
	f.stop = func(ctx context.Context) (graph.Fact, error) {
		var n struct {
			Status struct {
				Conditions []struct{ Type, Status string }
			}
		}
		if err := f.lab.Get(ctx, &n, "node", name); err != nil {
			return finding.Unknown(graph.Unreachable, "the node's condition"), nil
		}
		for _, c := range n.Status.Conditions {
			if c.Type == "Ready" && c.Status != "True" {
				return count(1, "Kubernetes: nodes that stopped answering"), nil
			}
		}
		return count(0, "Kubernetes: the node still answered"), nil
	}
	_, err = run(ctx, nil, "docker", "pause", name)
	return err
}

// OnLosable returns the pods whose machine can be lost without the API server.
func (l *Lab) OnLosable(ctx context.Context) ([]string, error) {
	var pods struct{ Items []pod }
	if err := l.Get(ctx, &pods, "pods", "-l", "strimzi.io/broker-role=true"); err != nil {
		return nil, err
	}
	var out []string
	for _, p := range pods.Items {
		if l.machineOf(p) != 0 {
			out = append(out, p.Metadata.Name)
		}
	}
	return out, nil
}
