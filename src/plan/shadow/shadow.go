// Package shadow runs the forward steps of a plan on a disposable copy of the
// cluster. It has no way to create one yet, so only the order and the log of the
// steps are here.
package shadow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/snapshot"
)

const (
	Done   = "done"
	Failed = "failed"
	NotRun = "not_run"
)

// ErrNotHere is what a Lab returns for a step that the shadow cannot do, such
// as an upgrade of Kubernetes itself. The step counts as not run.
var ErrNotHere = errors.New("the shadow cannot do this step")

type Difference struct {
	What       string     `json:"what"`
	Original   graph.Fact `json:"original"`
	Shadow     graph.Fact `json:"shadow"`
	MattersFor string     `json:"matters_for"`
}

type Step struct {
	ID        string     `json:"id"`
	StartedAt *time.Time `json:"started_at"`
	EndedAt   *time.Time `json:"ended_at"`
	Result    string     `json:"result"`
}

// Run is the log. See contracts/shadow-run.schema.json.
type Run struct {
	Plan           string                `json:"plan"`
	ShadowVersions map[string]graph.Fact `json:"shadow_versions"`
	Differences    []Difference          `json:"differences"`
	Steps          []Step                `json:"steps"`
}

func Read(b []byte) (*Run, error) {
	var r Run
	return &r, contract.Decode("shadow-run.schema.json", b, &r)
}

// Lab does one step on a disposable cluster, and never on another.
type Lab interface {
	Do(ctx context.Context, s build.Step) error
}

// Steps runs the plan in order. The hook is called after each step, and says
// whether to go on. After a failure nothing else runs.
func Steps(ctx context.Context, p *build.Plan, lab Lab, hook func(build.Step) bool, now func() time.Time) ([]Step, error) {
	if p.Verdict != build.Go {
		return nil, fmt.Errorf("the plan says %s, and only a plan that says %s is run", p.Verdict, build.Go)
	}
	out, stopped := []Step{}, false
	for _, s := range p.Steps {
		entry := Step{ID: s.ID, Result: NotRun}
		if !stopped {
			start := now().UTC()
			err := lab.Do(ctx, s)
			if !errors.Is(err, ErrNotHere) {
				end := now().UTC()
				entry.StartedAt, entry.EndedAt, entry.Result = &start, &end, Done
				if err != nil {
					entry.Result = Failed
				}
				stopped = err != nil || !hook(s)
			}
		}
		out = append(out, entry)
	}
	return out, nil
}

// Differences lists the ways in which any shadow is unlike its original. The
// caller adds what it reduced.
func Differences(s *snapshot.Snapshot) []Difference {
	unread := func(what string) graph.Fact { return finding.Unknown(graph.NoEngineSignal, what) }
	brokers := unread("number of brokers")
	if b, why, ok := s.Observed.Brokers.Get(); ok {
		brokers = finding.Known(len(b), "Kafka: the brokers")
	} else {
		brokers = why
	}
	here := func(v string) graph.Fact { return finding.Known(v, "how the shadow is made") }
	return []Difference{
		{"machines", unread("number of nodes"), here("one machine"), "whether brokers survive the loss of a node, and how long a rolling restart takes"},
		{"brokers", brokers, unread("number of brokers in the shadow"), "how long a rolling restart takes"},
		{"storage", unread("storage class"), here("local disk, kept when a pod restarts"), "whether messages survive a restart of every pod, which temporary storage does not give, and how volumes are attached again"},
		{"load", unread("load"), here("almost none"), "whether clients notice a restart, and how long replicas take to catch up"},
		{"network policy", unread("network policies"), here("none"), "whether a component can still reach another after the upgrade"},
		{"data volume", unread("data volume"), here("a small test set"), "how long replicas take to catch up"},
		{"certificates", unread("issuer of every certificate"), here("a new CA"), "clients that hold an old certificate"},
	}
}
