// Package consumers asks whether every workload that relies on a listener holds
// its current CA certificate. The rule is in design/feasibility-evidence.md. It
// proves a gap only where Kubernetes itself would not have delivered the new
// certificate, and says so when it cannot tell.
package consumers

import (
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Within this time of a rotation, a start time proves nothing: clocks differ,
// and the Secret is written a little after the certificate's start date.
const near = 5 * time.Minute

type verdict int

const (
	onEdge verdict = iota
	unclear
	gap
)

type finder struct {
	verdict  verdict
	why      graph.Fact // for unclear
	evidence []string
}

// Check adds the consumers to each edge, and returns the findings about them.
func Check(s *snapshot.Snapshot, edges []identity.Edge) ([]finding.Finding, error) {
	l := finding.New(s)
	var generation *graph.Fact
	if kafka, _, ok := s.Declared.Kafka.Get(); ok {
		generation = &kafka.Generation
	}
	pods, whyPods, podsRead := s.Observed.Pods.Get()
	hosts := memberHosts(s)

	for i := range edges {
		e := &edges[i]
		field := "identity." + e.Listener + ".consumer"
		current := finding.Known("holds the current CA certificate", "every consumer must trust the listener")

		if !podsRead {
			l.Add("Kafka", s.Cluster.Name, generation, field, record.Consumer(s.Cluster.Namespace, "*"), current, whyPods)
		}
		workloads := map[string]finder{}
		for _, p := range pods {
			if p.Labels["strimzi.io/cluster"] == s.Cluster.Name && p.Labels["app.kubernetes.io/managed-by"] == "strimzi-cluster-operator" {
				continue // the cluster's own pods, which the operator rolls itself
			}
			f, isConsumer := judge(p, *e, hosts)
			if !isConsumer {
				continue
			}
			// A workload is as good as its worst pod.
			if old, seen := workloads[p.Workload]; seen {
				f.evidence = append(old.evidence, f.evidence...)
				if old.verdict >= f.verdict {
					f.verdict, f.why = old.verdict, old.why
				}
			}
			workloads[p.Workload] = f
		}

		for _, name := range slices.Sorted(maps.Keys(workloads)) {
			f := workloads[name]
			side := record.Consumer(s.Cluster.Namespace, name)
			c := identity.Consumer{Workload: s.Cluster.Namespace + "/" + name, OnEdge: finding.Known(f.verdict == onEdge, "pod delivery and start time"), Evidence: f.evidence}
			switch f.verdict {
			case gap:
				l.Add("Kafka", s.Cluster.Name, generation, field, side, current,
					finding.Known("holds an earlier CA certificate", "pod delivery and start time"), f.evidence...)
			case unclear:
				c.OnEdge = f.why
				l.Add("Kafka", s.Cluster.Name, generation, field, side, current, f.why, f.evidence...)
			}
			e.Consumers = append(e.Consumers, c)
		}
		if len(e.Consumers) > 0 {
			names := make([]string, len(e.Consumers))
			for i, c := range e.Consumers {
				names[i] = c.Workload
			}
			e.Facts["consumer"] = finding.Known(names, "pods and consumer groups in namespace "+s.Cluster.Namespace)
		}
		l.Add("Kafka", s.Cluster.Name, generation, field, record.Consumer("*", "*"), current,
			finding.Unknown(graph.Permission, "pods in other namespaces"))
	}
	return l.Done()
}

// judge decides where one pod stands. The second result is false if the pod is
// not a consumer of this listener.
func judge(p snapshot.Pod, e identity.Edge, hosts []string) (finder, bool) {
	var worst *finder
	for _, c := range p.Containers {
		for _, use := range c.Secrets {
			if use.Secret != e.Material {
				continue
			}
			f := judgeContainer(p, c, use, e)
			if worst == nil || f.verdict > worst.verdict {
				worst = &f
			}
		}
	}
	if worst != nil {
		return *worst, true
	}
	if p.IP != "" && slices.Contains(hosts, p.IP) {
		return finder{verdict: unclear, why: finding.Unknown(graph.SecretNotRead, "where the pod gets its CA certificate"),
			evidence: []string{fmt.Sprintf("pod %s is a member of a consumer group, and does not refer to Secret %s", p.Name, e.Material)}}, true
	}
	return finder{}, false
}

func judgeContainer(p snapshot.Pod, c snapshot.Container, use snapshot.SecretUse, e identity.Edge) finder {
	unsure := func(missing string, evidence ...string) finder {
		return finder{verdict: unclear, why: finding.Unknown(graph.NoEngineSignal, missing), evidence: evidence}
	}
	rotated, okCA := timeOf(e.CA)
	if !okCA {
		return unsure("start date of the CA certificate", "the listener does not show when its CA certificate was made")
	}
	started, okStart := timeOf(c.StartedAt)
	if !okStart {
		return unsure("start time of the container", fmt.Sprintf("container %s of pod %s has no known start time", c.Name, p.Name))
	}
	evidence := []string{
		fmt.Sprintf("container %s of pod %s started %s", c.Name, p.Name, started.Format(time.RFC3339)),
		fmt.Sprintf("the presented CA certificate starts %s", rotated.Format(time.RFC3339)),
		fmt.Sprintf("the container receives Secret %s by %s", use.Secret, use.Via),
	}
	switch d := started.Sub(rotated); {
	case d < near && d > -near:
		return unsure("loaded material version", append(evidence, "the two times are too close to tell")...)
	case d > 0:
		return finder{verdict: onEdge, evidence: evidence}
	case use.Via == snapshot.ViaEnv || use.Via == snapshot.ViaSubPath:
		return finder{verdict: gap, evidence: append(evidence, "Kubernetes does not update a Secret received this way while the container runs")}
	default:
		return unsure("loaded material version", append(evidence, "the file is updated, but nothing shows whether the process read it again")...)
	}
}

// memberHosts returns the addresses of consumer group members. Kafka may write
// one with a leading slash.
func memberHosts(s *snapshot.Snapshot) []string {
	var hosts []string
	groups, _, _ := s.Observed.Groups.Get()
	for _, g := range groups {
		members, _, _ := g.Members.Get()
		for _, m := range members {
			host := strings.TrimPrefix(m.Host, "/")
			if h, _, err := net.SplitHostPort(host); err == nil {
				host = h
			}
			hosts = append(hosts, host)
		}
	}
	return hosts
}

func timeOf(f graph.Fact) (time.Time, bool) {
	v, _ := f.Value()
	text, _ := v.(string)
	t, err := time.Parse(time.RFC3339, text)
	return t, err == nil
}
