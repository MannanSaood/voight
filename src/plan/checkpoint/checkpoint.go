// Package checkpoint decides whether a step left the shadow in the state that
// the plan asked for. Verify is the only judge of state.
package checkpoint

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/unverifiable"
)

const (
	Met     = "met"
	NotMet  = "not_met"
	Unknown = "unknown"
)

type Consumer struct {
	Workload string     `json:"workload"`
	OnEdge   graph.Fact `json:"on_edge"`
}

type Edge struct {
	Listener  string     `json:"listener"`
	Serial    graph.Fact `json:"serial"`
	Consumers []Consumer `json:"consumers"`
}

type Identity struct {
	Before []Edge `json:"edges_before"`
	After  []Edge `json:"edges_after"`
}

// Result is one checkpoint. See contracts/checkpoint.schema.json.
type Result struct {
	Step             string                `json:"step"`
	Result           string                `json:"result"`
	Reasons          []string              `json:"reasons"`
	Divergences      []string              `json:"divergences"`
	UnverifiableNew  []string              `json:"unverifiable_new"`
	Identity         Identity              `json:"identity"`
	VersionsObserved map[string]graph.Fact `json:"versions_observed"`
	Detectability    *string               `json:"detectability"`
	WaitedSeconds    int64                 `json:"waited_seconds"`
	Bound            string                `json:"bound"`
}

func Read(b []byte) (*Result, error) {
	var r Result
	return &r, contract.Decode("checkpoint.schema.json", b, &r)
}

// Messages looks for the test messages, which Verify does not read. A cluster that
// lost everything can look right, because the Topic Operator makes the topics again.
// This never makes a result better.
func (r *Result) Messages(written []string, found snapshot.Maybe[[]string]) {
	got, _, ok := found.Get()
	if !ok {
		if r.Result == Met {
			r.Result = Unknown
		}
		r.Reasons = append(r.Reasons, "the test messages could not be read")
		return
	}
	there := map[string]bool{}
	for _, id := range got {
		there[id] = true
	}
	gone := 0
	for _, id := range written {
		if !there[id] {
			gone++
		}
	}
	if gone > 0 {
		r.Result = NotMet
		r.Reasons = append(r.Reasons, fmt.Sprintf("%d of %d test messages are gone", gone, len(written)))
	}
}

// State is the shadow at one moment. Versions holds what the shadow runner saw
// itself, because a snapshot has no running version of Kafka or Kubernetes.
type State struct {
	Snapshot *snapshot.Snapshot
	Versions map[string]graph.Fact
}

// Judge compares the state after a step with the one before the first step.
func Judge(step build.Step, before, after State) (*Result, error) {
	r := &Result{Step: step.ID, Reasons: []string{}, Divergences: []string{}, UnverifiableNew: []string{}, Bound: "not used"}
	r.Identity = Identity{Before: []Edge{}, After: []Edge{}}
	failed, unsure := false, false
	fail := func(format string, a ...any) { failed = true; r.Reasons = append(r.Reasons, fmt.Sprintf(format, a...)) }
	doubt := func(format string, a ...any) { unsure = true; r.Reasons = append(r.Reasons, fmt.Sprintf(format, a...)) }

	was, err := report.Build(before.Snapshot, report.Options{})
	if err != nil {
		return nil, err
	}
	if n := len(was.Divergences); n > 0 {
		return nil, fmt.Errorf("the shadow had %d differences before the first step", n)
	}
	is, err := report.Build(after.Snapshot, report.Options{})
	if err != nil {
		return nil, err
	}

	for _, d := range is.Divergences {
		r.Divergences = append(r.Divergences, *d.Record.Key)
		fail("Verify finds a difference: %s", *d.Record.Key)
	}
	known := map[string]bool{}
	for _, f := range was.Unverifiable {
		known[*f.Record.Key] = true
	}
	for _, f := range is.Unverifiable {
		if key := *f.Record.Key; !known[key] {
			r.UnverifiableNew = append(r.UnverifiableNew, key)
			doubt("this could be checked before the step, and cannot be now: %s", key)
		}
	}

	r.VersionsObserved = Versions(after)
	if slices.Contains([]string{build.Kubernetes, build.CertManager, build.Strimzi, build.Kafka}, step.Engine) {
		seen, isKnown := r.VersionsObserved[step.Engine]
		v, _ := seen.Value()
		switch {
		case !isKnown || !seen.IsKnown():
			doubt("the running version of %s was not read", step.Engine)
		case !facts.Covers(step.To, fmt.Sprint(v)):
			fail("%s runs %v, and the step was to %s", step.Engine, v, step.To)
		}
	}

	r.Identity = Identity{Before: edges(before.Snapshot, was.Edges), After: edges(after.Snapshot, is.Edges)}
	for _, a := range r.Identity.Before {
		i := slices.IndexFunc(r.Identity.After, func(x Edge) bool { return x.Listener == a.Listener })
		if i < 0 {
			fail("listener %s is gone", a.Listener)
			continue
		}
		z := r.Identity.After[i]
		old, oldKnown := a.Serial.Value()
		now, nowKnown := z.Serial.Value()
		switch {
		case !nowKnown:
			doubt("the certificate of listener %s was not read", z.Listener)
		case step.Operation == build.Rotation && !oldKnown:
			doubt("the earlier certificate of listener %s was not read, so a new one cannot be recognised", z.Listener)
		case step.Operation == build.Rotation && old == now:
			fail("listener %s still presents the old certificate", z.Listener)
		}
		for _, c := range a.Consumers {
			if on, _ := c.OnEdge.Value(); on != true {
				continue
			}
			j := slices.IndexFunc(z.Consumers, func(x Consumer) bool { return x.Workload == c.Workload })
			if j < 0 {
				fail("%s no longer uses listener %s", c.Workload, z.Listener)
				continue
			}
			switch on, isKnown := z.Consumers[j].OnEdge.Value(); {
			case !isKnown:
				doubt("whether %s trusts listener %s: %s", c.Workload, z.Listener, unverifiable.Phrase(z.Consumers[j].OnEdge))
			case on != true:
				fail("%s does not trust the certificate of listener %s", c.Workload, z.Listener)
			}
		}
	}

	r.Result = Met
	if unsure {
		r.Result = Unknown
	}
	if failed {
		r.Result = NotMet
	}
	return r, nil
}

// Versions returns every running version that could be read.
func Versions(s State) map[string]graph.Fact {
	out := map[string]graph.Fact{
		build.Strimzi: s.Snapshot.Cluster.StrimziVersion,
		build.Kafka:   finding.Unknown(graph.NoEngineSignal, "the Kafka version that the brokers run"),
	}
	maps.Copy(out, s.Versions)
	return out
}

func edges(s *snapshot.Snapshot, found []identity.Edge) []Edge {
	out := []Edge{}
	listeners, _, _ := s.Observed.Listeners.Get()
	for _, e := range found {
		x := Edge{Listener: e.Listener, Serial: finding.Unknown(graph.NoEngineSignal, "presented certificate"), Consumers: []Consumer{}}
		for _, l := range listeners {
			chain, why, ok := l.Chain.Get()
			switch {
			case l.Name != e.Listener:
			case !ok:
				x.Serial = why
			case len(chain) > 0:
				x.Serial = finding.Known(chain[0].Serial, "TLS handshake")
			}
		}
		for _, c := range e.Consumers {
			x.Consumers = append(x.Consumers, Consumer{c.Workload, c.OnEdge})
		}
		out = append(out, x)
	}
	return out
}

// Limit is how long to wait. Seconds is nil if no bound is known for the step,
// and MaxWait is what the caller allows then.
type Limit struct {
	Seconds *int64
	Text    string // where the bound comes from, or what was missing
	MaxWait int64
}

var ErrNoLimit = errors.New("no bound is known for this step, and no --max-wait was given")

// Wait judges again and again until the checkpoint is met or the time is over.
// Past an unknown bound a failure is not proved, so the result is unknown.
func Wait(ctx context.Context, step build.Step, before State, take func(context.Context) (State, error), l Limit, interval time.Duration, now func() time.Time) (*Result, error) {
	limit := l.MaxWait
	if l.Seconds != nil {
		limit = *l.Seconds
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: %s", ErrNoLimit, l.Text)
	}
	start := now()
	for {
		r := &Result{Step: step.ID, Result: Unknown, Reasons: []string{"Verify could not read the shadow"}, Divergences: []string{}, UnverifiableNew: []string{}, Identity: Identity{Before: []Edge{}, After: []Edge{}}, VersionsObserved: map[string]graph.Fact{}}
		if after, err := take(ctx); err == nil && report.SideUnread(after.Snapshot) == "" {
			if r, err = Judge(step, before, after); err != nil {
				return nil, err
			}
		}
		waited := now().Sub(start)
		r.WaitedSeconds, r.Bound = int64(waited/time.Second), l.Text
		if r.Result == Met {
			return r, nil
		}
		if waited >= time.Duration(limit)*time.Second {
			if l.Seconds == nil {
				r.Result = Unknown
				r.Reasons = append(r.Reasons, "bound unknown: "+l.Text)
			}
			return r, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(interval):
		}
	}
}
