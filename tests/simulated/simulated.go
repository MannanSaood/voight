// Package simulated is a stand-in for the disposable cluster. It changes a
// handwritten snapshot, so it can test the runner. It says nothing about how
// Strimzi or Kafka behave.
package simulated

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

type Cluster struct {
	State   *snapshot.Snapshot
	Clock   time.Time
	Delay   time.Duration              // from an action to its effect
	Ignore  bool                       // actions are accepted, and have no effect
	Dark    func(time.Time) bool       // the cluster cannot be read at this time
	Effects map[string]graph.Fact      // by fault ID. One request if not given
	After   func(*snapshot.Snapshot)   // applied with each effect
	Acts    []string                   // operation IDs
	Log     []string                   // starts and ends of faults, and actions
	Targets map[string]string          // by fault ID
	pending []func(*snapshot.Snapshot) // effects that have not happened yet
	due     time.Time                  //
	Stop    func(replay.Fault) error   // what removing a fault returns
	Start   func(replay.Fault) error   // what starting a fault returns
}

func New() *Cluster {
	return &Cluster{State: fixture.Healthy(), Clock: fixture.At, Targets: map[string]string{}}
}

// Runner runs the operations on this cluster, without waiting for real.
func (c *Cluster) Runner(t *testing.T, faults []replay.Fault, ops ...replay.Operation) *replay.Runner {
	t.Helper()
	return &replay.Runner{
		Cluster: c, Sequence: replay.Sequence{MaxWaitSeconds: 60, Operations: ops}, Faults: faults, RunSeed: 7, Poll: 10 * time.Second,
		Now: func() time.Time { return c.Clock },
		Wait: func(ctx context.Context, d time.Duration) error {
			c.Clock = c.Clock.Add(d)
			return ctx.Err()
		},
	}
}

func (c *Cluster) Snapshot(context.Context) (*snapshot.Snapshot, error) {
	if c.Dark != nil && c.Dark(c.Clock) {
		return nil, errors.New("no answer")
	}
	if len(c.pending) > 0 && !c.Clock.Before(c.due) {
		for _, f := range c.pending {
			f(c.State)
		}
		if c.After != nil {
			c.After(c.State)
		}
		c.pending = nil
	}
	s := fixture.Copy(c.State)
	s.Cluster.TakenAt = c.Clock
	return s, nil
}

func (c *Cluster) Act(_ context.Context, op replay.Operation) error {
	c.Acts, c.Log = append(c.Acts, op.ID), append(c.Log, "act "+op.ID)
	if c.Ignore {
		return nil
	}
	c.due = c.Clock.Add(c.Delay)
	c.pending = append(c.pending, func(s *snapshot.Snapshot) { apply(s, op, c.due) })
	return nil
}

func (c *Cluster) StartFault(_ context.Context, f replay.Fault, target string) error {
	c.Log, c.Targets[f.ID] = append(c.Log, "start "+f.ID), target
	if c.Start != nil {
		return c.Start(f)
	}
	return nil
}

func (c *Cluster) Candidates(_ context.Context, _ replay.Fault, brokers []string) ([]string, error) {
	return brokers, nil
}

func (c *Cluster) StopFault(ctx context.Context, f replay.Fault) (graph.Fact, error) {
	c.Log = append(c.Log, "stop "+f.ID)
	if ctx.Err() != nil {
		return fixture.Known(0), ctx.Err()
	}
	if c.Stop != nil {
		if err := c.Stop(f); err != nil {
			return fixture.Known(0), err
		}
	}
	if e, ok := c.Effects[f.ID]; ok {
		return e, nil
	}
	return fixture.Known(1), nil
}

func apply(s *snapshot.Snapshot, op replay.Operation, at time.Time) {
	switch op.Type {
	case "rolling-restart", "broker-restart":
		fixture.EditPods(s, func(pods []snapshot.Pod) []snapshot.Pod {
			for i, p := range pods {
				if p.Workload == "my-cluster-broker" && (op.Type == "rolling-restart" || p.Name == op.Target.Name) {
					pods[i].Containers[0].StartedAt = fixture.Known(at.Format(time.RFC3339))
				}
			}
			return pods
		})
	case "scale":
		s.Observed.Brokers = snapshot.Got(make([]snapshot.Broker, integer(op.Arguments["brokers"])))
	case "config-change":
		name, value := fmt.Sprint(op.Arguments["name"]), fmt.Sprint(op.Arguments["value"])
		topics, _, _ := s.Declared.Topics.Get()
		topics[0].Spec["config"].(map[string]any)[name] = value
		fixture.SetConfig(s, name, value, snapshot.SourceTopic)
	case "certificate-rotation":
		chain := fixture.Chain(at, at.AddDate(1, 0, 0))
		chain[0].Serial, chain[1].Serial = "4", "3"
		fixture.SetChain(s, snapshot.Got(chain))
		fixture.EditPods(s, func(pods []snapshot.Pod) []snapshot.Pod {
			for _, p := range pods {
				if p.Labels["strimzi.io/broker-role"] == "true" {
					p.Annotations["strimzi.io/cluster-ca-cert-generation"] = "1"
				}
			}
			return pods
		})
	case "partition-reassignment":
		fixture.EditTopics(s, func(topics []snapshot.Topic) []snapshot.Topic {
			p, _, _ := topics[2].Partitions.Get()
			var to []int32
			for _, x := range op.Arguments["replicas"].([]any) {
				to = append(to, int32(integer(x)))
			}
			p[integer(op.Arguments["partition"])].Replicas = to
			return topics
		})
	case "acl-change":
		users, _, _ := s.Declared.Users.Get()
		a := users[0].Spec["authorization"].(map[string]any)
		a["acls"] = append(a["acls"].([]any), map[string]any{
			"resource": map[string]any{"type": "topic", "name": op.Arguments["resource_name"]}, "operations": []any{"Write"}})
		fixture.EditACLs(s, func(acls []snapshot.ACL) []snapshot.ACL {
			return append(slices.Clone(acls), snapshot.ACL{Principal: "User:CN=orders-app", Permission: "ALLOW", Operation: "WRITE",
				ResourceType: "TOPIC", PatternType: "LITERAL", ResourceName: fmt.Sprint(op.Arguments["resource_name"]), Host: "*"})
		})
	case "topic-recreate":
		fixture.EditTopics(s, func(topics []snapshot.Topic) []snapshot.Topic {
			p, _, _ := topics[2].Partitions.Get()
			for i := range p {
				p[i].End = fixture.Known(0)
			}
			return topics
		})
		s.Observed.Groups = snapshot.Got([]snapshot.Group{})
	}
}

func integer(v any) int {
	var n int
	if _, err := fmt.Sscan(fmt.Sprint(v), &n); err != nil {
		panic(err)
	}
	return n
}

// Op makes an operation that this cluster can perform.
func Op(id, kind string) replay.Operation {
	op := replay.Operation{ID: id, Type: kind, Arguments: map[string]any{}, Precondition: "as documented", Postcondition: "as documented"}
	switch kind {
	case "rolling-restart", "certificate-rotation":
		op.Target = replay.Target{Kind: "Kafka", Name: "my-cluster"}
	case "broker-restart":
		op.Target = replay.Target{Kind: "Pod", Name: "my-cluster-broker-1"}
	case "scale":
		op.Target, op.Arguments = replay.Target{Kind: "KafkaNodePool", Name: "broker"}, map[string]any{"brokers": 4}
	case "config-change":
		op.Target, op.Arguments = replay.Target{Kind: "KafkaTopic", Name: "orders"}, map[string]any{"name": "retention.ms", "value": "1000"}
	case "partition-reassignment":
		op.Target, op.Arguments = replay.Target{Kind: "KafkaTopic", Name: "orders"}, map[string]any{"partition": 0, "replicas": []any{2, 1, 0}}
	case "acl-change":
		op.Target, op.Arguments = replay.Target{Kind: "KafkaUser", Name: "orders-app"}, map[string]any{
			"principal": "User:CN=orders-app", "operation": "Write", "resource_type": "topic", "pattern_type": "literal", "resource_name": "orders", "present": true}
	case "topic-recreate":
		op.Target = replay.Target{Kind: "KafkaTopic", Name: "orders"}
	}
	return op
}

// Types is every operation type.
func Types() []string {
	return []string{"rolling-restart", "scale", "config-change", "certificate-rotation", "partition-reassignment", "acl-change", "topic-recreate", "broker-restart"}
}
