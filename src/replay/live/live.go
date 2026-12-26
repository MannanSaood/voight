// Package live runs a sequence on a disposable cluster that it makes itself, and
// writes everything that was seen to a directory.
package live

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/replay/detectability"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/watch"
)

// Interval is how often the watcher looks. The lead time can be wrong by this
// much.
const Interval = 10 * time.Second

type Input struct {
	Sequence replay.Sequence
	Faults   []replay.Fault
	RunSeed  int64
	Start    []map[string]any // nil means the default
	Strimzi  string           // empty means the default
	Bounds   []bound.Override // limits where the engine gives none, as for bin/verify
}

// Output is what a run showed.
type Output struct {
	Exit     int
	Reasons  []string
	Outcomes []replay.Outcome
	Alarms   []string // failure classes whose condition fired
	Versions replay.Versions
}

type cluster struct {
	*lab.Lab
	driver *lab.Driver
	faults map[string]*lab.Fault
}

// Run makes a cluster, runs the sequence and removes the cluster. An error means
// that there is no result.
func Run(ctx context.Context, in Input, dir string, log io.Writer) (_ *Output, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if old, err := os.ReadDir(dir); err != nil || len(old) > 0 {
		return nil, errors.Join(err, fmt.Errorf("%s is not empty", dir))
	}
	if in.Start == nil {
		in.Start = lab.DefaultStart()
	}
	o := lab.Options{Strimzi: in.Strimzi, Start: in.Start, Log: log}
	for _, f := range in.Faults {
		o.Proxy = o.Proxy || slices.Contains(lab.APIFaults(), f.Type)
		if f.Type == "node-loss" {
			o.Nodes = 2
		}
	}
	l, err := lab.New(ctx, o)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, l.Close()) }()
	return on(ctx, l, in, dir)
}

func on(ctx context.Context, l *lab.Lab, in Input, dir string) (*Output, error) {
	s, err := l.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	out := &Output{}
	if out.Versions, err = Versions(ctx, l, s); err != nil {
		return nil, err
	}
	declared, _, _ := s.Declared.Topics.Get()
	for _, t := range declared {
		if t.Name != lab.DriverTopic {
			if _, err := l.Admin.Fill(ctx, t.Name, "start", 30); err != nil {
				return nil, err
			}
		}
	}

	first := in.Sequence.Operations[0].ID
	c := &cluster{Lab: l, faults: map[string]*lab.Fault{}}
	if c.driver, err = l.Drive(ctx, first); err != nil {
		return nil, err
	}
	stopDriver := sync.OnceFunc(c.driver.Stop)
	defer stopDriver()
	c.driver.Sampled(ctx, time.Minute)
	var lines bytes.Buffer
	stopWatch, err := watcher(ctx, l, in.Bounds, &lines)
	if err != nil {
		return nil, err
	}
	defer stopWatch()

	seen := invariants.Observed{}
	r := &replay.Runner{Cluster: c, Sequence: in.Sequence, Faults: in.Faults, RunSeed: in.RunSeed, Poll: 3 * time.Second, Ledger: l.Path("ledger.json"), Bounds: in.Bounds, Now: time.Now,
		Wait: func(ctx context.Context, d time.Duration) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
				return nil
			}
		},
		Began: func(_ context.Context, op replay.Operation) {
			l.Say("operation " + op.ID + ": " + op.Type)
			c.driver.Begin(op.ID)
			if op.Type == "topic-recreate" && op.Target.Name == lab.DriverTopic {
				c.driver.Recreated()
				seen.Resets = append(seen.Resets, invariants.Reset{Operation: op.ID, Topic: lab.DriverTopic})
			}
		},
		Ended: func(ctx context.Context, op replay.Operation) {
			seen.Messages = append(seen.Messages, c.driver.Read(ctx, op.ID))
		},
	}
	res := r.Run(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	last := first
	if n := len(res.Records); n > 0 {
		last = in.Sequence.Operations[n-1].ID
	}
	seen.Messages = append(seen.Messages, c.driver.Read(ctx, last))
	c.driver.Sampled(ctx, 30*time.Second)
	stopDriver()
	stopWatch()
	seen.Offsets, seen.Reports = c.driver.Samples(), res.Reports
	for _, x := range res.Steps {
		if x.Result == replay.NotMet {
			seen.Undone = append(seen.Undone, invariants.Undone{Operation: x.Operation, At: x.EndedAt, BoundKnown: x.Known, Why: x.Why})
		}
	}
	results := invariants.Check(seen)

	rules, err := detectability.Load()
	if err != nil {
		return nil, err
	}
	events, err := detectability.ReadEvents(lines.Bytes())
	if err != nil {
		return nil, err
	}
	judged := rules.Judge(results, events, Interval)
	out.Alarms = rules.Fired(events)

	out.Exit = res.Exit
	if res.Reason != "" {
		out.Reasons = append(out.Reasons, res.Reason)
	}
	next, unknown := 0, false
	for _, x := range results {
		o := replay.Outcome{Invariant: x.Name, Result: x.Result, AtOperation: x.AtOperation, Key: x.Key}
		if x.Result == invariants.Broken {
			o.Detectability = &judged[next].Result
			next++
		}
		if x.Result != invariants.Held {
			out.Reasons = append(out.Reasons, fmt.Sprintf("%s is %s: %s", x.Name, x.Result, strings.Join(x.Evidence, "; ")))
			unknown = unknown || x.Result == invariants.Unknown
		}
		out.Outcomes = append(out.Outcomes, o)
	}
	if out.Exit == 0 {
		switch {
		case invariants.AnyBroken(results):
			out.Exit = 1
		case unknown:
			out.Exit = 2
		}
	}

	var records bytes.Buffer
	for _, x := range res.Records {
		b, err := json.Marshal(x)
		if err != nil {
			return nil, err
		}
		records.Write(append(b, '\n'))
	}
	if err := errors.Join(
		os.WriteFile(filepath.Join(dir, "watch.jsonl"), lines.Bytes(), 0o644),
		os.WriteFile(filepath.Join(dir, "records.jsonl"), records.Bytes(), 0o644),
		write(dir, "run.json", replay.Start{RunSeed: in.RunSeed, Versions: out.Versions, Resources: in.Start}),
		write(dir, "sequence.json", in.Sequence),
		write(dir, "faults.json", append([]replay.Fault{}, in.Faults...)),
		write(dir, "invariants.json", results),
		write(dir, "detectability.json", map[string]any{"interval_seconds": int64(Interval / time.Second), "results": judged}),
		write(dir, "steps.json", append([]replay.Step{}, res.Steps...)),
		write(dir, "effects.json", append([]replay.Effect{}, res.Effects...)),
		write(dir, "summary.json", map[string]any{"exit": out.Exit, "reasons": append([]string{}, out.Reasons...), "alarms": append([]string{}, out.Alarms...),
			"divergences_at_end": atEnd(res.Reports), "offset_sample_seconds": 1}),
	); err != nil {
		return nil, err
	}
	return out, nil
}

func atEnd(reports []invariants.ReportAt) any {
	if len(reports) == 0 || reports[len(reports)-1].Report == nil {
		return nil
	}
	keys := []string{}
	for _, d := range reports[len(reports)-1].Report.Divergences {
		keys = append(keys, *d.Record.Key)
	}
	return keys
}

func write(dir, name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644)
}

// Versions is what a cluster runs.
func Versions(ctx context.Context, l *lab.Lab, s *snapshot.Snapshot) (replay.Versions, error) {
	kubernetes, kafka, images, err := l.Versions(ctx)
	if err != nil {
		return replay.Versions{}, err
	}
	fact := func(v, what, how string) graph.Fact {
		if v == "" {
			return finding.Unknown(graph.NoEngineSignal, what)
		}
		return finding.Known(v, how)
	}
	out := replay.Versions{Kubernetes: fact(kubernetes, "Kubernetes version", "the API server"), Strimzi: s.Cluster.StrimziVersion,
		Kafka: fact(kafka, "Kafka version", "strimzi.io/kafka-version on every broker pod"), Images: map[string]graph.Fact{}}
	for name, d := range images {
		out.Images[name] = finding.Known(d, "Kubernetes: the image of a running container")
	}
	return out, nil
}

// watcher runs what bin/verify --watch runs, beside the sequence. The function it
// returns stops it, and can be called twice.
func watcher(ctx context.Context, l *lab.Lab, bounds []bound.Override, out *bytes.Buffer) (func(), error) {
	client, err := l.Verifier()
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(ctx)
	loop := &watch.Loop{Interval: Interval, Ledger: l.Path("watch-ledger.json"), Out: out, Run: func(ctx context.Context) (*snapshot.Snapshot, *report.Report, error) {
		s := client.Collect(ctx, l.Name, time.Now())
		if side := report.SideUnread(s); side != "" {
			return nil, nil, fmt.Errorf("the %s side of the cluster could not be read at all", side)
		}
		r, err := report.Build(s, report.Options{Ledger: l.Path("watch-ledger.json"), Overrides: bounds})
		return s, r, err
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := loop.Do(ctx); err != nil {
			l.Say("the watcher stopped: " + err.Error())
		}
	}()
	return sync.OnceFunc(func() {
		stop()
		<-done
		client.Close()
	}), nil
}

func (c *cluster) Act(ctx context.Context, op replay.Operation) error {
	arg := func(name string) string { return fmt.Sprint(op.Arguments[name]) }
	number := func(v any) (int64, error) {
		var n int64
		_, err := fmt.Sscan(fmt.Sprint(v), &n)
		return n, err
	}
	switch op.Type {
	case "rolling-restart":
		return c.Restart(ctx, "")
	case "broker-restart":
		return c.Restart(ctx, op.Target.Name)
	case "scale":
		n, err := number(op.Arguments["brokers"])
		if err != nil {
			return err
		}
		return c.Scale(ctx, op.Target.Name, n)
	case "config-change":
		return c.Configure(ctx, op.Target.Name, arg("name"), op.Arguments["value"])
	case "certificate-rotation":
		return c.RenewCA(ctx, op.Target.Name)
	case "partition-reassignment":
		p, err := number(op.Arguments["partition"])
		if err != nil {
			return err
		}
		var to []int32
		list, _ := op.Arguments["replicas"].([]any)
		for _, x := range list {
			n, err := number(x)
			if err != nil {
				return err
			}
			to = append(to, int32(n))
		}
		return c.Admin.Reassign(ctx, op.Target.Name, int32(p), to)
	case "acl-change":
		return c.ChangeACL(ctx, op.Target.Name, lab.ACL{Operation: arg("operation"), ResourceType: arg("resource_type"), PatternType: arg("pattern_type"),
			Name: arg("resource_name"), Present: op.Arguments["present"] == true})
	case "topic-recreate":
		return c.Recreate(ctx, op.Target.Name)
	}
	return fmt.Errorf("operation type %q", op.Type)
}

func (c *cluster) StartFault(ctx context.Context, f replay.Fault, target string) error {
	c.Say("fault " + f.ID + ": " + f.Type + " " + target)
	x, err := c.Break(ctx, f.Type, target)
	c.faults[f.ID] = x
	return err
}

func (c *cluster) StopFault(ctx context.Context, f replay.Fault) (graph.Fact, error) {
	x := c.faults[f.ID]
	if x == nil {
		return finding.Known(0, "the fault did not start"), nil
	}
	affected, err := x.End(ctx)
	v, _ := affected.Value()
	c.Say(fmt.Sprintf("fault %s removed, it affected %v", f.ID, v))
	return affected, err
}

func (c *cluster) Candidates(ctx context.Context, f replay.Fault, brokers []string) ([]string, error) {
	if f.Type != "node-loss" {
		return brokers, nil
	}
	return c.OnLosable(ctx)
}
