// Package p3f04 holds the acceptance cases for P3-F04. The watcher's lines come
// from the real watcher, over handwritten snapshots.
package p3f04

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/replay/detectability"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/watch"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

const interval = 10 * time.Second

func TestCases(t *testing.T) {
	rules, err := detectability.Load()
	if err != nil {
		t.Fatal(err)
	}
	seed := func(n int) func() *snapshot.Snapshot {
		return func() *snapshot.Snapshot { return fixture.Seed(fixture.Healthy(), n) }
	}
	healthy := fixture.Healthy

	t.Run("matching-record-detected", func(t *testing.T) {
		// Seed 1 is only a condition once its bound of 25 seconds has passed.
		lines, reports := watched(t, healthy, seed(1), seed(1), seed(1), seed(1), seed(1))
		r := one(t, rules, reports, lines)
		if r.Result != detectability.Detected || r.FailureClass != "topic-setting-drift" || !r.FirstEventAt.Equal(fixture.At.Add(4*interval)) {
			t.Errorf("%+v", r)
		}
		if lead, _ := r.LeadSeconds.Value(); num(lead) != 0 { // the invariant breaks at the same time
			t.Errorf("lead %v", lead)
		}
		// An identity gap counts as soon as it opens.
		lines, reports = watched(t, healthy, seed(4), seed(4), seed(4))
		if r := one(t, rules, reports, lines); r.Result != detectability.Detected || num(value(r.LeadSeconds)) != 20 {
			t.Errorf("%+v, lead %v", r, value(r.LeadSeconds))
		}
	})

	t.Run("record-removed-not-detected", func(t *testing.T) {
		lines, reports := watched(t, healthy, seed(4), seed(4))
		if r := one(t, rules, reports, lines[:0]); r.Result != detectability.NotDetected || r.Reason == "" || r.FirstEventAt != nil {
			t.Errorf("%+v", r)
		}
	})

	t.Run("other-lines-not-detected", func(t *testing.T) {
		lines, reports := watched(t, healthy, seed(4), seed(4))
		for name, edit := range map[string]func(*detectability.Event){
			"about another resource": func(e *detectability.Event) { e.Record.Key += "x" },
			"a closing line":         func(e *detectability.Event) { e.Event = "closed" },
		} {
			seen := events(t, lines)
			for i := range seen {
				edit(&seen[i])
			}
			if r := rules.Judge(judged(reports), seen, interval)[0]; r.Result != detectability.NotDetected {
				t.Errorf("%s: %+v", name, r)
			}
		}
	})

	t.Run("late-record-negative-lead", func(t *testing.T) {
		lines, reports := watched(t, healthy, seed(4), seed(4))
		broken := judged(reports)
		broken[0].At = fixture.At.Add(-time.Minute)
		if r := rules.Judge(broken, events(t, lines), interval); num(value(r[0].LeadSeconds)) != -70 || r[0].Result != detectability.Detected {
			t.Errorf("%+v, lead %v", r[0], value(r[0].LeadSeconds))
		}
	})

	t.Run("loss-without-divergence-not-detected", func(t *testing.T) {
		lines, _ := watched(t, healthy, healthy)
		op := "x"
		for name, class := range map[string]string{invariants.NoLoss: "acknowledged-loss", invariants.NoRegression: "offset-regression"} {
			b := invariants.Result{Name: name, Result: invariants.Broken, AtOperation: &op, At: fixture.At}
			if r := rules.Judge([]invariants.Result{b}, events(t, lines), interval)[0]; r.Result != detectability.NotDetected || r.FailureClass != class || r.Reason == "" {
				t.Errorf("%+v", r)
			}
		}
	})

	t.Run("watch-interrupted-unknown", func(t *testing.T) {
		_, reports := watched(t, healthy, seed(4), seed(4))
		lines, _ := watched(t, healthy, nil, nil, healthy)
		if r := one(t, rules, reports, lines); r.Result != detectability.Unknown || r.Reason != "the watcher gave no result for 20 seconds" {
			t.Errorf("%+v", r)
		}
	})

	t.Run("healthy-run-no-condition-fires", func(t *testing.T) {
		lines, _ := watched(t, healthy, seed(1), healthy, healthy) // a change that settles in time
		if fired := rules.Fired(events(t, lines)); len(fired) != 0 || len(events(t, lines)) != 2 {
			t.Errorf("fired %v on %s", fired, lines)
		}
		lines, _ = watched(t, healthy, seed(4))
		if fired := rules.Fired(events(t, lines)); len(fired) != 1 {
			t.Errorf("fired %v, want one", fired)
		}
	})
}

// watched runs the real watcher over the given states, one interval apart, and
// returns its lines and reports. A nil state gives no result.
func watched(t *testing.T, states ...func() *snapshot.Snapshot) ([]byte, []invariants.ReportAt) {
	t.Helper()
	ledger := filepath.Join(t.TempDir(), "ledger.json")
	// Strimzi gives no timing for a certificate, so it needs a stated bound.
	o := report.Options{Ledger: ledger, Overrides: []bound.Override{
		{Cluster: "kafka/my-cluster", Kind: "KafkaTopic", Operation: bound.ConfigChange, Seconds: 25, Owner: "test", Reason: "test"},
		{Cluster: "kafka/my-cluster", Kind: "Kafka", Operation: bound.CertificateRotation, Seconds: 25, Owner: "test", Reason: "test"}}}
	var out bytes.Buffer
	var reports []invariants.ReportAt
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := 0
	w := &watch.Loop{Interval: time.Millisecond, Ledger: ledger, Out: &out, Run: func(context.Context) (*snapshot.Snapshot, *report.Report, error) {
		if n == len(states) {
			cancel()
			return nil, nil, errors.New("the end")
		}
		state, at := states[n], fixture.At.Add(time.Duration(n)*interval)
		n++
		if state == nil {
			return nil, nil, errors.New("no answer")
		}
		s := state()
		s.Cluster.TakenAt = at
		r, err := report.Build(s, o)
		reports = append(reports, invariants.ReportAt{Operation: "x", At: at, Report: r})
		return s, r, err
	}}
	if err := w.Do(ctx); err != nil {
		t.Fatal(err)
	}
	return simulatedClock(t, out.Bytes()), reports
}

// simulatedClock gives the lines about a failed run the time of this test's
// clock. The watcher takes them from the real one.
func simulatedClock(t *testing.T, lines []byte) []byte {
	var out bytes.Buffer
	at := fixture.At
	for _, l := range bytes.Split(bytes.TrimSpace(lines), []byte("\n")) {
		if len(l) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(l, &m); err != nil {
			t.Fatal(err)
		}
		if m["part"] == "run" {
			if m["event"] == "opened" {
				at = at.Add(interval)
			} else {
				at = at.Add(2 * interval)
			}
			m["run_at"] = at
		}
		b, _ := json.Marshal(m)
		out.Write(append(b, '\n'))
	}
	return out.Bytes()
}

func events(t *testing.T, lines []byte) []detectability.Event {
	t.Helper()
	e, err := detectability.ReadEvents(lines)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// judged returns the broken results of the convergence invariant.
func judged(reports []invariants.ReportAt) []invariants.Result {
	var out []invariants.Result
	for _, r := range invariants.Check(invariants.Observed{Reports: reports}) {
		if r.Name == invariants.Converges && r.Result == invariants.Broken {
			out = append(out, r)
		}
	}
	return out
}

func one(t *testing.T, rules detectability.Rules, reports []invariants.ReportAt, lines []byte) detectability.Result {
	t.Helper()
	results := rules.Judge(judged(reports), events(t, lines), interval)
	if len(results) != 1 {
		t.Fatalf("%d results, want 1", len(results))
	}
	b, _ := json.Marshal(map[string]any{"interval_seconds": 10, "results": results})
	if err := contract.Matches("../../contracts/detectability.schema.json", b); err != nil {
		t.Error(err)
	}
	return results[0]
}

func value(f interface{ Value() (any, bool) }) any { v, _ := f.Value(); return v }

func num(v any) int64 {
	n, err := json.Number(jsonText(v)).Int64()
	if err != nil {
		return -999999
	}
	return n
}

func jsonText(v any) string { b, _ := json.Marshal(v); return string(b) }
