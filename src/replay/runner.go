package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Cluster is the disposable cluster of one run. Snapshot uses the verifier's
// own read-only credential. The other calls write.
type Cluster interface {
	Snapshot(context.Context) (*snapshot.Snapshot, error)
	Act(context.Context, Operation) error
	StartFault(ctx context.Context, f Fault, target string) error
	// StopFault removes a fault, and returns how many requests, pods or
	// connections it affected.
	StopFault(context.Context, Fault) (graph.Fact, error)
	// Candidates narrows the brokers down to those that a fault can act on.
	Candidates(ctx context.Context, f Fault, brokers []string) ([]string, error)
}

// Runner performs a sequence, one operation at a time.
type Runner struct {
	Cluster  Cluster
	Sequence Sequence
	Faults   []Fault
	RunSeed  int64
	Poll     time.Duration
	Now      func() time.Time
	Wait     func(context.Context, time.Duration) error

	Ledger string // a file, so that the age of a difference is known. May be empty
	Bounds []bound.Override
	// Began and Ended are called around each operation. Both may be nil.
	Began, Ended func(context.Context, Operation)
}

// Step is what happened to one operation.
type Step struct {
	Operation string    `json:"operation"`
	Result    State     `json:"result"` // of the postcondition
	Why       string    `json:"why"`
	Bound     string    `json:"bound"` // how the limit was found
	Known     bool      `json:"-"`     // the limit is a bound, and not only the one of the sequence
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at"`
}

// Effect is the evidence for one fault.
type Effect struct {
	Fault    string     `json:"fault"`
	Target   string     `json:"target"`
	Affected graph.Fact `json:"affected"`
	Removed  bool       `json:"removed"` // the cluster was looked at afterwards
}

type Result struct {
	Records []record.Record
	Steps   []Step
	Effects []Effect
	Reports []invariants.ReportAt // one for each time the cluster was read
	Exit    int                   // 0 all met, 1 one was not, 2 no result
	Reason  string
}

type active struct {
	fault  Fault
	target string
	until  time.Time
}

type running struct {
	*Runner
	out    *Result
	active []active
}

// Run stops at the first operation that does not succeed. It always removes the
// faults it started.
func (r *Runner) Run(ctx context.Context) *Result {
	x := &running{Runner: r, out: &Result{}}
	complete := x.operations(ctx)
	x.finish(ctx, complete)
	if (len(x.Faults) > 0 || x.out.Exit == 1) && len(x.out.Records) > 0 {
		x.recover(ctx)
	}
	return x.out
}

// recover gives the cluster time to settle after the last fault or after an
// operation that failed. A difference can also pass its bound in that time, and
// the watcher can say so. What is still open then is in the last report, and the
// invariants judge it.
func (x *running) recover(ctx context.Context) {
	last := x.Sequence.Operations[len(x.out.Records)-1]
	end := x.Now().Add(time.Duration(x.Sequence.MaxWaitSeconds) * time.Second)
	for {
		at := x.report(ctx, last)
		if at.Report != nil && len(at.Report.Divergences) == 0 || !x.Now().Before(end) || x.Wait(ctx, x.Poll) != nil {
			return
		}
	}
}

func (x *running) operations(ctx context.Context) bool {
	for _, op := range x.Sequence.Operations {
		v, err := x.operation(ctx, op)
		switch {
		case err != nil:
			x.stop(2, fmt.Sprintf("operation %s: %v", op.ID, err))
			return false
		case v.state == Open:
			x.stop(2, fmt.Sprintf("operation %s: the postcondition is %s", op.ID, v.why))
			return false
		case v.state == NotMet:
			x.stop(1, fmt.Sprintf("operation %s: the postcondition does not hold: %s", op.ID, v.why))
			return false
		}
	}
	return true
}

// stop keeps the worst result: a run that proves nothing outranks a failure.
func (x *running) stop(exit int, reason string) {
	if exit > x.out.Exit {
		x.out.Exit, x.out.Reason = exit, reason
	}
}

func (x *running) operation(ctx context.Context, op Operation) (verdict, error) {
	if x.Began != nil {
		x.Began(ctx, op)
	}
	if x.Ended != nil {
		defer x.Ended(ctx, op)
	}
	rule := rules[op.Type]
	var before *snapshot.Snapshot
	// Every operation leaves one record, also if it was never tried.
	failed := func(err error) (verdict, error) {
		return verdict{}, errors.Join(err, x.record(op, before, record.Failed, verdict{}))
	}
	if err := x.start(ctx, op, "before"); err != nil {
		return failed(err)
	}
	s, err := x.Cluster.Snapshot(ctx)
	if err != nil {
		return failed(err)
	}
	before = s
	if v := rule.pre(op, before); v.state != Met {
		return failed(fmt.Errorf("the precondition does not hold: %s", v.why))
	}

	b := bound.Resolve(report.ClusterID(before.Cluster), op.Target.Kind, rule.bound, report.Timings(before), x.Bounds)
	how := b.Derivation
	v, known := b.Seconds.Value()
	limit, _ := integer(v)
	if !known {
		limit = x.Sequence.MaxWaitSeconds
		how = fmt.Sprintf("%s. The limit of the sequence was used: %d seconds", how, limit)
	}

	acted := x.Now()
	if err := x.Cluster.Act(ctx, op); err != nil {
		return failed(err)
	}
	if err := x.start(ctx, op, "during"); err != nil {
		return failed(err)
	}
	end := x.settle(ctx, op, before, acted, time.Duration(limit)*time.Second)
	x.out.Steps = append(x.out.Steps, Step{Operation: op.ID, Result: end.state, Why: end.why, Bound: how, Known: known, StartedAt: acted.UTC(), EndedAt: x.Now().UTC()})
	outcome := map[State]record.Outcome{Met: record.Converged, NotMet: record.Failed, Open: record.Unverifiable}[end.state]
	if err := x.record(op, before, outcome, end); err != nil || end.state != Met {
		return end, err
	}
	return end, x.start(ctx, op, "after")
}

// settle waits until the postcondition holds and the verifier finds nothing, or
// until the limit has passed.
func (x *running) settle(ctx context.Context, op Operation, before *snapshot.Snapshot, acted time.Time, limit time.Duration) verdict {
	for {
		v := x.look(ctx, op, before, acted)
		x.expire(ctx)
		if v.state == Met || x.Now().Sub(acted) >= limit {
			return v
		}
		if err := x.Wait(ctx, x.Poll); err != nil {
			return verdict{state: Open, why: "not known: the run was stopped", reason: graph.NotProbed}
		}
	}
}

func (x *running) look(ctx context.Context, op Operation, before *snapshot.Snapshot, acted time.Time) verdict {
	s, at, err := x.read(ctx, op)
	if err != nil {
		return verdict{state: Open, why: "not known: " + err.Error(), reason: graph.Unreachable}
	}
	v := rules[op.Type].post(op, before, s, acted)
	if n := len(at.Report.Divergences); v.state == Met && n > 0 {
		return met(false, "the verifier still finds %d differences, the first is %s", n, *at.Report.Divergences[0].Record.Key)
	}
	return v
}

func (x *running) read(ctx context.Context, op Operation) (*snapshot.Snapshot, invariants.ReportAt, error) {
	at := invariants.ReportAt{Operation: op.ID, At: x.Now().UTC()}
	s, err := x.Cluster.Snapshot(ctx)
	if err == nil {
		at.Report, err = report.Build(s, report.Options{Ledger: x.Ledger, Overrides: x.Bounds})
	}
	x.out.Reports = append(x.out.Reports, at)
	return s, at, err
}

func (x *running) report(ctx context.Context, op Operation) invariants.ReportAt {
	_, at, _ := x.read(ctx, op)
	return at
}

func (x *running) record(op Operation, s *snapshot.Snapshot, outcome record.Outcome, v verdict) error {
	namespace := "-"
	if s != nil {
		namespace = s.Cluster.Namespace
	}
	var d *record.Difference
	if outcome == record.Unverifiable {
		d = &record.Difference{Field: "postcondition", Side: record.Application,
			Declared: finding.Known(op.Postcondition, "sequence"), Observed: finding.Unknown(v.reason, "postcondition of "+op.ID)}
	}
	rec, err := record.New(record.Resource{Engine: finding.Engine, Kind: op.Target.Kind, Namespace: namespace, Name: op.Target.Name},
		finding.Unknown(graph.NotProbed, "generation"), finding.Known(op.ID, "sequence"), d, x.Now())
	if err != nil {
		return err
	}
	if outcome == record.Failed {
		rec.Outcome = record.Failed
	}
	x.out.Records = append(x.out.Records, rec)
	return rec.Validate()
}

func (x *running) start(ctx context.Context, op Operation, when string) error {
	for _, f := range x.Faults {
		if f.At.Operation != op.ID || f.At.When != when {
			continue
		}
		// One fault at a time, so that each effect has one cause.
		for len(x.active) > 0 {
			if err := x.Wait(ctx, x.Poll); err != nil {
				return err
			}
			x.expire(ctx)
		}
		target := ""
		switch f.Type {
		case "broker-kill", "slow-isr", "network-partition", "node-loss":
			s, err := x.Cluster.Snapshot(ctx)
			if err != nil {
				return err
			}
			var names []string
			for _, p := range brokerPods(s) {
				names = append(names, p.Name)
			}
			if names, err = x.Cluster.Candidates(ctx, f, names); err != nil {
				return err
			}
			var ok bool
			if target, ok = Choose(x.RunSeed, f.ID, names); !ok {
				return fmt.Errorf("fault %s has no broker to act on", f.ID)
			}
		}
		// It counts as started even if the call fails, so that it is removed.
		x.active = append(x.active, active{f, target, x.Now().Add(time.Duration(f.DurationSeconds) * time.Second)})
		if err := x.Cluster.StartFault(ctx, f, target); err != nil {
			return fmt.Errorf("fault %s: %w", f.ID, err)
		}
	}
	return nil
}

// expire removes the faults whose time is over.
func (x *running) expire(ctx context.Context) {
	var left []active
	for _, a := range x.active {
		if x.Now().Before(a.until) {
			left = append(left, a)
		} else {
			x.remove(ctx, a)
		}
	}
	x.active = left
}

// finish lets the remaining faults run for their time, unless the run ended
// early, and then removes them.
func (x *running) finish(ctx context.Context, complete bool) {
	for complete && len(x.active) > 0 {
		if err := x.Wait(ctx, x.Poll); err != nil {
			break
		}
		x.expire(ctx)
	}
	for _, a := range x.active {
		x.remove(ctx, a)
	}
	x.active = nil
}

// remove also works after the run was cancelled.
func (x *running) remove(ctx context.Context, a active) {
	affected, err := x.Cluster.StopFault(context.WithoutCancel(ctx), a.fault)
	if err != nil {
		affected = finding.Unknown(graph.Unreachable, "effect of "+a.fault.ID)
		x.stop(2, fmt.Sprintf("fault %s could not be removed: %v", a.fault.ID, err))
	}
	x.out.Effects = append(x.out.Effects, Effect{a.fault.ID, a.target, affected, err == nil})
	v, known := affected.Value()
	if n, isNumber := integer(v); !known || !isNumber {
		x.stop(2, fmt.Sprintf("the effect of fault %s is not known", a.fault.ID))
	} else if n < 1 {
		x.stop(2, fmt.Sprintf("fault %s had no effect", a.fault.ID))
	}
}
