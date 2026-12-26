package report

import (
	"encoding/json"
	"strconv"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
)

// The documented defaults in design/bound-derivations.md hold for this version.
// For any other, a setting that was not read stays unknown.
const defaultsFor = "1.4.0"

// Timings collects what the bound formulas need from a snapshot.
func Timings(s *snapshot.Snapshot) bound.Timings {
	t := bound.Timings{}
	version, _ := s.Cluster.StrimziVersion.Value()
	kafka, _, kafkaRead := s.Declared.Kafka.Get()

	// A value set on the Kafka resource wins, and is in milliseconds.
	setting := func(name string, fallback int64, path ...string) {
		var v any
		if len(path) > 0 {
			v = kafka.Spec
		}
		for _, p := range path {
			m, _ := v.(map[string]any)
			v = m[p]
		}
		switch {
		case !kafkaRead:
			t[name] = finding.Unknown(graph.NoEngineSignal, name)
		case v != nil:
			t[name] = seconds(name, v, "Kafka spec")
		case version == defaultsFor:
			t[name] = finding.Known(fallback, "default in Strimzi "+defaultsFor)
		default:
			t[name] = finding.Unknown(graph.UnsupportedVersion, name)
		}
	}
	setting(bound.TopicInterval, 120, "entityOperator", "topicOperator", "reconciliationIntervalMs")
	setting(bound.UserInterval, 120, "entityOperator", "userOperator", "reconciliationIntervalMs")
	setting(bound.UserTimeout, 300)
	setting(bound.AdminTimeout, 60)
	setting(bound.ReplicaLag, 30, "kafka", "config", "replica.lag.time.max.ms")

	if brokers, _, ok := s.Observed.Brokers.Get(); ok {
		t[bound.Brokers] = finding.Known(len(brokers), "describeCluster")
	}
	// The Cluster Operator's own settings can be seen only if its pod is in this
	// namespace.
	pods, _, _ := s.Observed.Pods.Get()
	var grace int64
	for _, p := range pods {
		if p.Labels["strimzi.io/cluster"] == s.Cluster.Name && p.Labels["strimzi.io/broker-role"] == "true" {
			grace = max(grace, p.GraceSeconds)
		}
		if p.Labels["strimzi.io/kind"] != "cluster-operator" {
			continue
		}
		for _, c := range p.Containers {
			for env, name := range map[string]string{
				"STRIMZI_FULL_RECONCILIATION_INTERVAL_MS": bound.OperatorInterval,
				"STRIMZI_OPERATION_TIMEOUT_MS":            bound.OperatorTimeout,
			} {
				if v := c.Settings[env]; v != "" {
					t[name] = seconds(name, v, "pod "+p.Name)
				}
			}
		}
	}
	if grace > 0 {
		t[bound.GracePeriod] = finding.Known(grace, "broker pods")
	}
	return t
}

// seconds turns milliseconds into whole seconds, rounded up, because a bound
// that is too short raises false alarms.
func seconds(name string, v any, source string) graph.Fact {
	text, _ := v.(string)
	if n, ok := v.(json.Number); ok {
		text = n.String()
	}
	ms, err := strconv.ParseInt(text, 10, 64)
	if err != nil || ms < 0 {
		return finding.Unknown(graph.NoEngineSignal, name)
	}
	return finding.Known((ms+999)/1000, source)
}
