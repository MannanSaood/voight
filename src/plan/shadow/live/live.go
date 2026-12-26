// Package live runs the steps of a plan on a disposable copy of the cluster. It
// gets a saved snapshot of the original, and no credential for it.
package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/plan/rollback"
	"github.com/MannanSaood/voight/src/plan/shadow"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

type Input struct {
	Plan     *build.Plan
	Original *snapshot.Snapshot
	Rollback bool
	MaxWait  int64
}

// messages is how many test messages are written each time.
const messages = 200

type run struct {
	*lab.Lab
	in     Input
	dir    string
	first  checkpoint.State // before the first step
	acked  []string
	failed error // of the harness itself. It stops the run
	bad    bool  // a checkpoint or a rollback did not succeed
}

// Run makes the shadow, runs the steps and removes the shadow. The exit code is
// 0 if every step was done and every checkpoint and rollback held, and otherwise
// 1. An error means that there was no usable shadow.
func Run(ctx context.Context, in Input, dir string, log io.Writer) (code int, err error) {
	if in.Plan.Verdict != build.Go {
		return 2, fmt.Errorf("the plan says %s, and only a plan that says %s is run", in.Plan.Verdict, build.Go)
	}
	resources, differences, err := Resources(in.Plan, in.Original)
	if err != nil {
		return 2, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 2, err
	}
	if old, err := os.ReadDir(dir); err != nil || len(old) > 0 {
		return 2, errors.Join(err, fmt.Errorf("%s is not empty", dir))
	}
	strimzi, _ := in.Plan.Current[build.Strimzi].Value()
	l, err := lab.New(ctx, lab.Options{Strimzi: fmt.Sprint(strimzi), Start: resources, Log: log})
	if err != nil {
		return 2, err
	}
	defer func() {
		if e := l.Close(); e != nil {
			code, err = 2, errors.Join(err, e)
		}
	}()

	r := &run{Lab: l, in: in, dir: dir}
	if err := r.write(ctx, "before", messages); err != nil {
		return 2, err
	}
	if err := l.Admin.Commit(ctx, "voight-driver", lab.DriverTopic); err != nil {
		return 2, err
	}
	if r.first, err = r.state(ctx); err != nil {
		return 2, err
	}
	for engine, want := range in.Plan.Current {
		w, known := want.Value()
		if got, _ := checkpoint.Versions(r.first)[engine].Value(); known && engine != build.CertManager && !same(engine, fmt.Sprint(w), fmt.Sprint(got)) {
			return 2, fmt.Errorf("the original runs %s %v, and the shadow can only have %v", engine, w, got)
		}
	}
	if err := errors.Join(r.save("plan.json", in.Plan), r.save("before.json", r.first.Snapshot)); err != nil {
		return 2, err
	}

	log2 := shadow.Run{Plan: "plan.json", ShadowVersions: checkpoint.Versions(r.first), Differences: differences}
	log2.Steps, err = shadow.Steps(ctx, in.Plan, r, r.after, time.Now)
	if err = errors.Join(err, r.failed, r.save("shadow.json", log2)); err != nil {
		return 2, err
	}
	for _, s := range log2.Steps {
		r.bad = r.bad || s.Result != shadow.Done
	}
	if r.bad {
		return 1, nil
	}
	return 0, nil
}

// same compares versions. The patch of Kubernetes may differ, because the shadow
// has one image, and the log names its version.
func same(engine, a, b string) bool {
	if engine != build.Kubernetes {
		return a == b
	}
	minor := func(v string) string {
		return strings.Join(strings.SplitN(strings.TrimPrefix(v, "v"), ".", 3)[:2], ".")
	}
	return strings.Count(a, ".") > 0 && strings.Count(b, ".") > 0 && minor(a) == minor(b)
}

func (r *run) save(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.dir, name), append(b, '\n'), 0o644)
}

func (r *run) write(ctx context.Context, name string, n int) error {
	acked, err := r.Admin.Fill(ctx, lab.DriverTopic, name, n)
	r.acked = append(r.acked, acked...)
	return err
}

func (r *run) state(ctx context.Context) (checkpoint.State, error) {
	s, err := r.Snapshot(ctx)
	if err != nil {
		return checkpoint.State{}, err
	}
	out := checkpoint.State{Snapshot: s, Versions: map[string]graph.Fact{}}
	kubernetes, kafka, _, err := r.Versions(ctx)
	if err != nil {
		return out, err
	}
	for engine, v := range map[string]string{build.Kubernetes: kubernetes, build.Kafka: kafka} {
		out.Versions[engine] = finding.Unknown(graph.NoEngineSignal, "one running version of "+engine)
		if v != "" {
			out.Versions[engine] = finding.Known(v, "seen by the shadow's administrator")
		}
	}
	return out, nil
}

// Do runs one step forward.
func (r *run) Do(ctx context.Context, s build.Step) error {
	r.Say("step " + s.ID)
	return r.change(ctx, s.Engine, s.To)
}

func (r *run) change(ctx context.Context, engine, version string) error {
	switch engine {
	case build.Strimzi:
		return r.Upgrade(ctx, version)
	case build.Kafka:
		return r.SetKafka(ctx, version)
	case "strimzi-managed-ca":
		return r.RenewCA(ctx, r.Name)
	}
	return shadow.ErrNotHere
}

// after judges a step, and tries the way back if that was asked for.
func (r *run) after(s build.Step) bool {
	ctx := context.Background()
	cp, err := r.judge(ctx, s)
	if err != nil {
		r.failed = err
		return false
	}
	if err := r.save("checkpoint-"+s.ID+".json", cp); err != nil {
		r.failed = err
		return false
	}
	r.Say(fmt.Sprintf("checkpoint %s after %d seconds %s", cp.Result, cp.WaitedSeconds, strings.Join(cp.Reasons, "; ")))
	if r.in.Rollback {
		goOn, err := r.back(ctx, s, cp)
		if r.failed = err; err != nil || !goOn {
			r.bad = true
			return false
		}
	}
	if cp.Result != checkpoint.Met {
		r.bad = true
		return false
	}
	return true
}

func (r *run) judge(ctx context.Context, s build.Step) (*checkpoint.Result, error) {
	operation := bound.RollingRestart
	if s.Operation == build.Rotation {
		operation = bound.CertificateRotation
	}
	b := bound.Resolve(report.ClusterID(r.first.Snapshot.Cluster), "Kafka", operation, report.Timings(r.first.Snapshot), nil)
	limit := checkpoint.Limit{Text: b.Derivation, MaxWait: r.in.MaxWait}
	if v, known := b.Seconds.Value(); known {
		n, err := json.Number(fmt.Sprint(v)).Int64()
		if err != nil {
			return nil, err
		}
		limit.Seconds = &n
	}
	var last *snapshot.Snapshot
	cp, err := checkpoint.Wait(ctx, s, r.first, func(ctx context.Context) (checkpoint.State, error) {
		x, err := r.state(ctx)
		if err == nil {
			last = x.Snapshot
		}
		return x, err
	}, limit, 5*time.Second, time.Now)
	if err != nil {
		return cp, err
	}
	cp.Messages(r.acked, r.ReadAll(ctx, lab.DriverTopic))
	if last == nil {
		return cp, nil
	}
	return cp, r.records(last)
}

// records keeps what Verify said at a checkpoint.
func (r *run) records(s *snapshot.Snapshot) error {
	rep, err := report.Build(s, report.Options{})
	if err != nil {
		return err
	}
	var all []record.Record
	for _, d := range rep.Divergences {
		all = append(all, d.Record)
	}
	for _, u := range rep.Unverifiable {
		all = append(all, u.Record)
	}
	f, err := os.OpenFile(filepath.Join(r.dir, "records.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	for _, x := range all {
		b, e := json.Marshal(x)
		if e == nil {
			_, e = f.Write(append(b, '\n'))
		}
		err = errors.Join(err, e)
	}
	return errors.Join(err, f.Close())
}

// back runs a step backwards, compares, and then runs it forward again so that
// the next step starts from where the plan says. It returns false if the way back
// did not hold.
func (r *run) back(ctx context.Context, s build.Step, cp *checkpoint.Result) (bool, error) {
	res, err := rollback.Skip(s, cp)
	if err != nil {
		return false, err
	}
	if res != nil {
		return true, r.save("rollback-"+s.ID+".json", res)
	}
	d := rollback.Data{BeforeStep: slices.Clone(r.acked)}
	r.Say("writing messages after step " + s.ID)
	if err := r.write(ctx, "after-"+s.ID, messages); err != nil {
		return false, err
	}
	d.AfterStep = r.acked[len(d.BeforeStep):]
	r.Say("step " + s.ID + " backwards")
	reverse := r.change(ctx, s.Engine, s.From)
	end := time.Now().Add(time.Duration(max(r.in.MaxWait, 600)) * time.Second)
	for {
		now, err := r.state(ctx)
		if err == nil {
			d.Found = r.ReadAll(ctx, lab.DriverTopic)
			if res, err = rollback.Judge(s, cp, r.first, now, d); err != nil {
				return false, err
			}
		}
		if res != nil && res.Result == rollback.Restored || reverse != nil || time.Now().After(end) {
			break
		}
		time.Sleep(5 * time.Second)
	}
	if res == nil {
		return false, errors.New("the shadow could not be read after the rollback")
	}
	if reverse != nil {
		res.Result = rollback.NotRestored
		res.Reasons = append(res.Reasons, "the way back failed: "+reverse.Error())
	}
	r.Say("rollback " + res.Result + " " + strings.Join(append(res.Reasons, res.Differences...), "; "))
	if err := r.save("rollback-"+s.ID+".json", res); err != nil {
		return false, err
	}
	if res.Result != rollback.Restored {
		return false, nil
	}
	r.Say("step " + s.ID + " again")
	if err := r.change(ctx, s.Engine, s.To); err != nil {
		return false, err
	}
	again, err := r.judge(ctx, s)
	if err == nil && again.Result != checkpoint.Met {
		err = fmt.Errorf("step %s was done a second time, and its checkpoint is %s", s.ID, again.Result)
	}
	return err == nil, err
}
