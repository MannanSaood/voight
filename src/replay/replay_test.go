package replay_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/simulated"
)

// These tests use a simulated cluster, so they test the runner and nothing else.

func TestEachOperationTypeOnTheSimulatedCluster(t *testing.T) {
	for _, kind := range simulated.Types() {
		t.Run(kind, func(t *testing.T) {
			c := simulated.New()
			c.Delay = 20 * time.Second
			r := c.Runner(t, nil, simulated.Op("x", kind)).Run(context.Background())
			if r.Exit != 0 || len(r.Records) != 1 || r.Records[0].Outcome != record.Converged {
				t.Fatalf("exit %d: %s", r.Exit, r.Reason)
			}
			if took := r.Steps[0].EndedAt.Sub(r.Steps[0].StartedAt); took != 20*time.Second {
				t.Errorf("the runner saw the effect after %v", took)
			}

			c = simulated.New()
			c.Ignore = true
			if r := c.Runner(t, nil, simulated.Op("x", kind)).Run(context.Background()); r.Exit != 1 {
				t.Errorf("without an effect: exit %d: %s", r.Exit, r.Reason)
			}
		})
	}
}

func TestEachPreconditionCanFail(t *testing.T) {
	notReady := func(s *snapshot.Snapshot) {
		fixture.EditPods(s, func(p []snapshot.Pod) []snapshot.Pod { p[1].Ready = false; return p })
	}
	noTopic := func(s *snapshot.Snapshot) { s.Declared.Topics = snapshot.Got([]snapshot.Resource{}) }
	for kind, spoil := range map[string]func(*snapshot.Snapshot){
		"rolling-restart": notReady, "broker-restart": notReady, "config-change": noTopic, "partition-reassignment": noTopic, "topic-recreate": noTopic,
		"scale": func(s *snapshot.Snapshot) { s.Observed.Brokers = snapshot.Got(make([]snapshot.Broker, 4)) },
		"acl-change": func(s *snapshot.Snapshot) {
			fixture.EditACLs(s, func(a []snapshot.ACL) []snapshot.ACL {
				a[1].Operation = "WRITE"
				return a
			})
		},
		"certificate-rotation": func(s *snapshot.Snapshot) { fixture.SetChain(s, snapshot.Got([]snapshot.Certificate{})) },
	} {
		c := simulated.New()
		spoil(c.State)
		r := c.Runner(t, nil, simulated.Op("x", kind)).Run(context.Background())
		if r.Exit != 2 || len(c.Acts) != 0 || !strings.Contains(r.Reason, "precondition") {
			t.Errorf("%s: exit %d, %d actions, %q", kind, r.Exit, len(c.Acts), r.Reason)
		}
	}
}

func TestUnknownPostconditionIsNotConverged(t *testing.T) {
	c := simulated.New()
	c.After = func(s *snapshot.Snapshot) { s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("settings") }
	r := c.Runner(t, nil, simulated.Op("x", "config-change")).Run(context.Background())
	if r.Exit != 2 || r.Records[0].Outcome != record.Unverifiable || r.Records[0].Difference.Observed.Reason() != graph.Permission {
		t.Errorf("exit %d, %+v", r.Exit, r.Records[0])
	}
}

func TestADivergenceKeepsTheRunnerWaiting(t *testing.T) {
	c := simulated.New()
	c.After = func(s *snapshot.Snapshot) { fixture.Seed(s, 2) }
	r := c.Runner(t, nil, simulated.Op("x", "broker-restart")).Run(context.Background())
	if r.Exit != 1 || !strings.Contains(r.Reason, "acl.") {
		t.Errorf("exit %d: %s", r.Exit, r.Reason)
	}
}

func TestUnknownBoundUsesTheLimitOfTheSequence(t *testing.T) {
	c := simulated.New()
	c.Ignore = true
	c.State.Cluster.StrimziVersion = fixture.Unknown(graph.NoEngineSignal, "version")
	r := c.Runner(t, nil, simulated.Op("x", "config-change")).Run(context.Background())
	if took := r.Steps[0].EndedAt.Sub(r.Steps[0].StartedAt); took != time.Minute || !strings.Contains(r.Steps[0].Bound, "limit of the sequence was used: 60 seconds") {
		t.Errorf("waited %v: %s", took, r.Steps[0].Bound)
	}
}

// One fault ends before the next one starts, so that each effect has one cause.
func TestFaultsFollowTheSequence(t *testing.T) {
	fault := func(id, op, when string, seconds int64) replay.Fault {
		return replay.Fault{ID: id, Type: "api-timeout", At: replay.At{Operation: op, When: when}, DurationSeconds: seconds}
	}
	c := simulated.New()
	c.Delay = 30 * time.Second
	r := c.Runner(t, []replay.Fault{fault("b", "one", "before", 0), fault("d", "one", "during", 20), fault("a", "two", "after", 15)},
		simulated.Op("one", "config-change"), simulated.Op("two", "broker-restart")).Run(context.Background())
	want := []string{"start b", "act one", "stop b", "start d", "stop d", "act two", "start a", "stop a"}
	if r.Exit != 0 || !slices.Equal(c.Log, want) {
		t.Errorf("exit %d %s\ngot  %v\nwant %v", r.Exit, r.Reason, c.Log, want)
	}
}

func TestFaultsAreRemovedAfterAFailure(t *testing.T) {
	long := []replay.Fault{{ID: "f", Type: "watch-drop", At: replay.At{Operation: "x", When: "before"}, DurationSeconds: 86400}}
	for name, spoil := range map[string]func(*simulated.Cluster, *replay.Runner, context.CancelFunc){
		"no effect of the operation": func(c *simulated.Cluster, _ *replay.Runner, _ context.CancelFunc) { c.Ignore = true },
		"the fault cannot start": func(c *simulated.Cluster, _ *replay.Runner, _ context.CancelFunc) {
			c.Start = func(replay.Fault) error { return errors.New("refused") }
		},
		"the run is stopped": func(c *simulated.Cluster, r *replay.Runner, cancel context.CancelFunc) {
			c.Ignore = true
			wait := r.Wait
			r.Wait = func(ctx context.Context, d time.Duration) error { cancel(); return wait(ctx, d) }
		},
	} {
		c := simulated.New()
		r := c.Runner(t, long, simulated.Op("x", "config-change"))
		ctx, cancel := context.WithCancel(context.Background())
		spoil(c, r, cancel)
		out := r.Run(ctx)
		cancel()
		if out.Exit == 0 || c.Log[len(c.Log)-1] != "stop f" || len(out.Effects) != 1 || !out.Effects[0].Affected.IsKnown() {
			t.Errorf("%s: exit %d, %v, %+v", name, out.Exit, c.Log, out.Effects)
		}
	}
}

func TestBadInputIsRefused(t *testing.T) {
	op := func(edit func(*replay.Operation)) replay.Operation {
		o := simulated.Op("x", "config-change")
		edit(&o)
		return o
	}
	for name, ops := range map[string][]replay.Operation{
		"none":             {},
		"two with one ID":  {simulated.Op("x", "scale"), simulated.Op("x", "scale")},
		"unknown type":     {op(func(o *replay.Operation) { o.Type = "zookeeper-migration" })},
		"wrong kind":       {op(func(o *replay.Operation) { o.Target.Kind = "Kafka" })},
		"missing argument": {op(func(o *replay.Operation) { o.Arguments = map[string]any{"name": "x"} })},
		"extra argument":   {op(func(o *replay.Operation) { o.Arguments["command"] = "rm" })},
	} {
		b, _ := json.Marshal(replay.Sequence{MaxWaitSeconds: 1, Operations: ops})
		if _, err := replay.ReadSequence(b); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	s := replay.Sequence{MaxWaitSeconds: 1, Operations: []replay.Operation{simulated.Op("x", "scale")}}
	b, _ := json.Marshal(s)
	if _, err := replay.ReadSequence(b); err != nil {
		t.Error(err)
	}
	for name, f := range map[string]string{
		"unknown type":      `[{"id":"f","type":"meteor","at":{"operation":"x","when":"before"},"duration_seconds":1,"arguments":{}}]`,
		"unknown operation": `[{"id":"f","type":"node-loss","at":{"operation":"y","when":"before"},"duration_seconds":1,"arguments":{}}]`,
	} {
		if _, err := replay.ReadFaults([]byte(f), s); err == nil {
			t.Errorf("fault with %s was accepted", name)
		}
	}
}

// A fault that could not be removed spoils the evidence, so the failure that
// follows proves nothing.
func TestAFailureDoesNotHideAUselessRun(t *testing.T) {
	c := simulated.New()
	c.Ignore = true
	c.Stop = func(replay.Fault) error { return errors.New("still there") }
	fault := replay.Fault{ID: "f", Type: "api-timeout", At: replay.At{Operation: "x", When: "during"}, DurationSeconds: 10}
	r := c.Runner(t, []replay.Fault{fault}, simulated.Op("x", "config-change")).Run(context.Background())
	if r.Exit != 2 || r.Steps[0].Result != replay.NotMet || !strings.Contains(r.Reason, "still there") {
		t.Errorf("exit %d: %s", r.Exit, r.Reason)
	}
}

// Each broker has its own certificate, and one connection shows one broker. So
// another certificate alone does not mean that anything was renewed.
func TestARenewalReachesEveryBroker(t *testing.T) {
	for name, spoil := range map[string]func(*snapshot.Snapshot){
		"another broker answers": func(s *snapshot.Snapshot) {
			chain := fixture.Chain(fixture.CAStart, fixture.CAStart.AddDate(1, 0, 0))
			chain[0].Serial = "9"
			fixture.SetChain(s, snapshot.Got(chain))
		},
		"one broker is left": func(s *snapshot.Snapshot) {
			fixture.EditPods(s, func(p []snapshot.Pod) []snapshot.Pod {
				p[1].Annotations["strimzi.io/cluster-ca-cert-generation"] = "0"
				return p
			})
		},
	} {
		c := simulated.New()
		c.After = spoil
		if r := c.Runner(t, nil, simulated.Op("x", "certificate-rotation")).Run(context.Background()); r.Exit != 1 {
			t.Errorf("%s: exit %d: %s", name, r.Exit, r.Reason)
		}
	}
}
