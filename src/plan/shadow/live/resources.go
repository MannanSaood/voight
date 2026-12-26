package live

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/shadow"
	"github.com/MannanSaood/voight/src/snapshot"
)

// most is how many brokers the shadow has at most.
const most = 3

// Resources returns what the shadow starts with, and how it is unlike the
// original. Everything that was changed is in the second list.
func Resources(p *build.Plan, s *snapshot.Snapshot) ([]map[string]any, []shadow.Difference, error) {
	k, _, ok1 := s.Declared.Kafka.Get()
	topics, _, ok2 := s.Declared.Topics.Get()
	users, _, ok3 := s.Declared.Users.Get()
	version, known := p.Current[build.Kafka].Value()
	if _, strimzi := p.Current[build.Strimzi].Value(); !ok1 || !ok2 || !ok3 || !known || !strimzi {
		return nil, nil, errors.New("the snapshot does not hold everything that a shadow is made from")
	}
	spec, err := copied(k.Spec)
	if err != nil {
		return nil, nil, err
	}
	differences := shadow.Differences(s)
	here := func(v any) graph.Fact { return finding.Known(v, "how the shadow is made") }
	there := func(v any) graph.Fact { return finding.Known(v, "the snapshot of the original") }
	add := func(what string, original, now any, why string) {
		differences = append(differences, shadow.Difference{What: what, Original: there(original), Shadow: here(now), MattersFor: why})
	}

	brokers := most
	if b, _, ok := s.Observed.Brokers.Get(); ok && len(b) > 0 {
		brokers = min(most, len(b))
	}
	for i := range differences {
		if differences[i].What == "brokers" {
			differences[i].Shadow = here(brokers)
		}
	}

	kafka, _ := spec["kafka"].(map[string]any)
	if kafka == nil {
		return nil, nil, errors.New("the Kafka resource has no spec.kafka")
	}
	kafka["version"] = fmt.Sprint(version)
	listener := map[string]any{"name": "tls", "port": 9093}
	list, _ := kafka["listeners"].([]any)
	for _, x := range list {
		if m, _ := x.(map[string]any); m["tls"] == true {
			listener = m
			break
		}
	}
	add("listeners", len(list), "one, with TLS, on a node port of this machine", "clients of the other listeners")
	kafka["listeners"] = []any{map[string]any{"name": listener["name"], "port": listener["port"], "type": "nodeport", "tls": true, "authentication": map[string]any{"type": "tls"}}}
	for _, field := range []string{"clusterCa", "clientsCa"} {
		if _, is := spec[field]; is {
			delete(spec, field)
			add(field, "has its own settings", "the default", "how certificates are renewed")
		}
	}
	if e, _ := spec["entityOperator"].(map[string]any); e == nil || e["topicOperator"] == nil || e["userOperator"] == nil {
		return nil, nil, errors.New("a shadow needs the Topic Operator and the User Operator, and the original does not have both")
	}

	name := s.Cluster.Name
	resource := func(kind, name string, spec map[string]any) map[string]any {
		m := map[string]any{"name": name}
		if kind != "Kafka" {
			m["labels"] = map[string]any{"strimzi.io/cluster": k.Name}
		}
		return map[string]any{"apiVersion": "kafka.strimzi.io/v1", "kind": kind, "metadata": m, "spec": spec}
	}
	// The snapshot has no node pools, so these are the lab's own.
	add("node pools", "not in the snapshot", "one for brokers and one with a single controller", "whether the controllers keep a majority during a restart")
	var out []map[string]any
	for _, r := range lab.DefaultStart() {
		if r["kind"] != "KafkaNodePool" {
			continue
		}
		r["metadata"].(map[string]any)["labels"] = map[string]any{"strimzi.io/cluster": name}
		pool := r["spec"].(map[string]any)
		if roles, _ := pool["roles"].([]any); len(roles) > 0 && roles[0] == "broker" {
			pool["replicas"] = brokers
		}
		// An upgrade restarts every pod, and temporary storage is then empty.
		pool["storage"] = map[string]any{"type": "jbod", "volumes": []any{map[string]any{"id": 0, "type": "persistent-claim", "size": "1Gi", "deleteClaim": true, "kraftMetadata": "shared"}}}
		out = append(out, r)
	}
	out = append(out, resource("Kafka", name, spec))
	smaller := 0
	for _, t := range topics {
		x, err := copied(t.Spec)
		if err != nil {
			return nil, nil, err
		}
		if n, err := json.Number(fmt.Sprint(x["replicas"])).Int64(); err == nil && n > int64(brokers) {
			x["replicas"] = brokers
			smaller++
		}
		out = append(out, resource("KafkaTopic", t.Name, x))
	}
	if smaller > 0 {
		add("replicas", fmt.Sprintf("%d topics have more than %d", smaller, brokers), brokers, "whether partitions stay available during a restart")
	}
	for _, u := range users {
		x, err := copied(u.Spec)
		if err != nil {
			return nil, nil, err
		}
		if a, _ := x["authentication"].(map[string]any); a != nil && a["type"] != "tls" {
			x["authentication"] = map[string]any{"type": "tls"}
			add("authentication of user "+u.Name, fmt.Sprint(a["type"]), "tls", "how this client signs in")
		}
		out = append(out, resource("KafkaUser", u.Name, x))
	}
	return out, differences, nil
}

func copied(spec map[string]any) (map[string]any, error) {
	b, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	return out, json.Unmarshal(b, &out)
}
