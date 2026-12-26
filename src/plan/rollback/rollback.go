// Package rollback decides whether the reverse of a step brought the state of
// the shadow back. The version alone is not enough.
package rollback

import (
	"fmt"
	"slices"

	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/unverifiable"
)

const (
	Restored     = "restored"
	NotRestored  = "not_restored"
	Unknown      = "unknown"
	NotAttempted = "not_attempted"

	Intact = "intact"
	Lost   = "lost"
)

// Result is one rollback. See contracts/rollback.schema.json.
type Result struct {
	Step        string              `json:"step"`
	Claimed     graph.Reversibility `json:"claimed"`
	Result      string              `json:"result"`
	Reasons     []string            `json:"reasons"`
	Differences []string            `json:"differences"`
	Identity    []string            `json:"identity"`
	Data        string              `json:"data"`
}

func Read(b []byte) (*Result, error) {
	var r Result
	return &r, contract.Decode("rollback.schema.json", b, &r)
}

// Data lists the test messages. Those written after the step count as well: a
// rollback that loses them has not restored the state.
type Data struct {
	BeforeStep []string
	AfterStep  []string
	Found      snapshot.Maybe[[]string]
}

// Skip says whether the step must not be run backwards, and gives the result
// for it. Ask before running anything.
func Skip(step build.Step, cp *checkpoint.Result) (*Result, error) {
	class, known := step.Class()
	if !known {
		return nil, fmt.Errorf("the class of step %s is not known", step.ID)
	}
	r := &Result{Step: step.ID, Claimed: class, Result: NotAttempted, Reasons: []string{}, Differences: []string{}, Identity: []string{}, Data: Unknown}
	switch {
	case class != graph.Reversible:
		r.Reasons = append(r.Reasons, "the step is "+string(class)+": "+step.Reversibility.Source())
	case cp == nil || cp.Step != step.ID:
		r.Reasons = append(r.Reasons, "the checkpoint of the step is missing")
	case cp.Result != checkpoint.Met:
		r.Reasons = append(r.Reasons, "the checkpoint of the step was not met")
	default:
		return nil, nil
	}
	return r, nil
}

// Judge compares the shadow after the rollback with the one before the step.
func Judge(step build.Step, cp *checkpoint.Result, before, after checkpoint.State, d Data) (*Result, error) {
	if r, err := Skip(step, cp); r != nil || err != nil {
		return r, err
	}
	r := &Result{Step: step.ID, Claimed: graph.Reversible, Result: Restored, Reasons: []string{}, Differences: []string{}, Identity: []string{}, Data: Intact}
	e, err := equivalence.Compare(before.Snapshot, after.Snapshot, equivalence.Messages{BeforeBackup: slices.Concat(d.BeforeStep, d.AfterStep), AfterBackup: []string{}, Found: d.Found})
	if err != nil {
		return nil, err
	}
	// The comparison leaves out what cannot be read on both sides. The
	// checkpoint finds what could be read before only.
	back := step
	back.To = step.From
	state, err := checkpoint.Judge(back, before, after)
	if err != nil {
		return nil, err
	}

	failed := e.Result == equivalence.NotEquivalent
	unsure := e.Result == equivalence.Unknown || len(state.UnverifiableNew) > 0
	for _, x := range e.Differences {
		if x.Outcome == record.Unverifiable {
			r.Reasons = append(r.Reasons, "could not be compared: "+*x.Key)
		} else {
			r.Differences = append(r.Differences, *x.Key)
		}
	}
	for _, key := range state.UnverifiableNew {
		r.Reasons = append(r.Reasons, "could be checked before the step, and cannot be now: "+key)
	}
	seen := state.VersionsObserved[step.Engine]
	if v, known := seen.Value(); !known {
		unsure = true
		r.Reasons = append(r.Reasons, "the running version of "+step.Engine+" was not read")
	} else if !facts.Covers(step.From, fmt.Sprint(v)) {
		failed = true
		r.Differences = append(r.Differences, fmt.Sprintf("%s runs %v, and ran %s before", step.Engine, v, step.From))
	}
	if n := len(e.Messages.Missing); n > 0 {
		r.Data = Lost
		r.Reasons = append(r.Reasons, fmt.Sprintf("%d of %d test messages are gone", n, e.Messages.Expected))
	}
	if _, _, ok := d.Found.Get(); !ok {
		unsure, r.Data = true, Unknown
		r.Reasons = append(r.Reasons, "the test messages could not be read")
	}
	for _, edge := range e.Identity {
		for _, c := range edge.Consumers {
			says := "not known: " + unverifiable.Phrase(c.OnEdge)
			if on, known := c.OnEdge.Value(); known {
				says = map[bool]string{true: "trusted", false: "not trusted"}[on == true]
			}
			r.Identity = append(r.Identity, fmt.Sprintf("listener %s, %s: %s", edge.Listener, c.Workload, says))
		}
	}
	if unsure {
		r.Result = Unknown
	}
	if failed {
		r.Result = NotRestored
	}
	return r, nil
}
