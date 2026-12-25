package lab

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// The ways below are the documented ones. See design/operations.md.

func (l *Lab) patch(ctx context.Context, kind, name string, change map[string]any) error {
	b, err := json.Marshal(change)
	if err != nil {
		return err
	}
	_, err = l.Kubectl(ctx, nil, "patch", kind, name, "--type=merge", "--patch", string(b))
	return err
}

// Restart restarts one broker, or every broker if no name is given.
func (l *Lab) Restart(ctx context.Context, name string) error {
	target := []string{name}
	if name == "" {
		target = []string{"--selector", "strimzi.io/broker-role=true,strimzi.io/cluster=" + l.Name}
	}
	_, err := l.Kubectl(ctx, nil, append(append([]string{"annotate", "pod"}, target...), "strimzi.io/manual-rolling-update=true", "--overwrite")...)
	return err
}

func (l *Lab) Scale(ctx context.Context, pool string, brokers int64) error {
	return l.patch(ctx, "kafkanodepool", pool, map[string]any{"spec": map[string]any{"replicas": brokers}})
}

func (l *Lab) Configure(ctx context.Context, topic, name string, value any) error {
	return l.patch(ctx, "kafkatopic", topic, map[string]any{"spec": map[string]any{"config": map[string]any{name: value}}})
}

// RenewCA renews the certificate of the cluster CA, and keeps its key.
func (l *Lab) RenewCA(ctx context.Context, cluster string) error {
	_, err := l.Kubectl(ctx, nil, "annotate", "secret", cluster+"-cluster-ca-cert", "strimzi.io/force-renew=true", "--overwrite")
	return err
}

// ACL is one right of a KafkaUser.
type ACL struct {
	Operation, ResourceType, PatternType, Name string
	Present                                    bool
}

func (l *Lab) ChangeACL(ctx context.Context, user string, a ACL) error {
	var u map[string]any
	if err := l.Get(ctx, &u, "kafkauser", user); err != nil {
		return err
	}
	var kept []any
	old, _ := object(u, "spec", "authorization")["acls"].([]any)
	for _, x := range old {
		rule, _ := x.(map[string]any)
		r := object(rule, "resource")
		pattern, _ := r["patternType"].(string)
		if pattern == "" {
			pattern = "literal"
		}
		if !strings.EqualFold(fmt.Sprint(r["type"]), a.ResourceType) || r["name"] != a.Name || !strings.EqualFold(pattern, a.PatternType) {
			kept = append(kept, rule)
			continue
		}
		operations, _ := rule["operations"].([]any)
		operations = slices.DeleteFunc(operations, func(o any) bool { return strings.EqualFold(fmt.Sprint(o), a.Operation) })
		if len(operations) > 0 {
			rule["operations"] = operations
			kept = append(kept, rule)
		}
	}
	if a.Present {
		kept = append(kept, map[string]any{"resource": map[string]any{"type": a.ResourceType, "name": a.Name, "patternType": a.PatternType}, "operations": []any{a.Operation}})
	}
	return l.patch(ctx, "kafkauser", user, map[string]any{"spec": map[string]any{"authorization": map[string]any{"type": "simple", "acls": kept}}})
}

// Recreate deletes a topic with its content, and makes it again.
func (l *Lab) Recreate(ctx context.Context, topic string) error {
	var t map[string]any
	if err := l.Get(ctx, &t, "kafkatopic", topic); err != nil {
		return err
	}
	if _, err := l.Kubectl(ctx, nil, "delete", "kafkatopic", topic, "--wait", "--timeout=5m"); err != nil {
		return err
	}
	m := object(t, "metadata")
	return l.Apply(ctx, map[string]any{"apiVersion": t["apiVersion"], "kind": t["kind"], "spec": t["spec"],
		"metadata": map[string]any{"name": m["name"], "namespace": Namespace, "labels": m["labels"]}})
}

// Upgrade changes the version of the operator, in either direction, and waits
// until the operator has worked through the cluster once.
func (l *Lab) Upgrade(ctx context.Context, version string) error {
	if err := l.Install(ctx, version); err != nil {
		return err
	}
	return l.reached(ctx, "operatorLastSuccessfulVersion", version)
}

// SetKafka changes the version of Kafka.
func (l *Lab) SetKafka(ctx context.Context, version string) error {
	if err := l.patch(ctx, "kafka", l.Name, map[string]any{"spec": map[string]any{"kafka": map[string]any{"version": version}}}); err != nil {
		return err
	}
	return l.reached(ctx, "kafkaVersion", version)
}

func (l *Lab) reached(ctx context.Context, field, version string) error {
	_, err := l.Kubectl(ctx, nil, "wait", "kafka/"+l.Name, "--for=jsonpath={.status."+field+"}="+version, "--timeout=25m")
	return err
}
