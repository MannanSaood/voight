// Package p2f11 holds the acceptance cases for P2-F11. Except for the two that
// need a live cluster, they drive the real loop, report and ledger with
// handwritten snapshots.
package p2f11

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/watch"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("seed-1-opened-then-closed", func(t *testing.T) {
		fixture.NeedsCluster(t)
		out := watchLive(t, 10*time.Second, func() {
			time.Sleep(30 * time.Second)
			fixture.Script(t, "fixtures/seeds/seed-1/apply")
			time.Sleep(45 * time.Second)
			fixture.Script(t, "fixtures/seeds/seed-1/revert")
			time.Sleep(45 * time.Second)
		})
		w := &watcher{}
		w.out.Write(out)
		wantEvents(t, w.events(t), "opened", "closed")
	})

	t.Run("quiet-when-nothing-changes", func(t *testing.T) {
		seeded := func() *snapshot.Snapshot { return fixture.Seed(fixture.Healthy(), 1) }
		w := newWatch(t, fixture.Healthy, seeded, seeded, seeded, fixture.Healthy, fixture.Healthy)
		w.runAll()
		wantEvents(t, w.events(t), "opened", "closed")
	})

	t.Run("change-starts-run", func(t *testing.T) {
		w := newWatch(t, fixture.Healthy)
		changes := make(chan struct{})
		w.loop.Changes, w.loop.Interval = changes, time.Hour
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- w.loop.Do(ctx) }()
		w.waitFor(t, 1)
		w.hold.Lock() // the next run stays open while ten more changes arrive
		changes <- struct{}{}
		go func() {
			for range 10 {
				changes <- struct{}{}
			}
			w.settled <- struct{}{}
		}()
		time.Sleep(50 * time.Millisecond)
		w.hold.Unlock()
		<-w.settled
		time.Sleep(300 * time.Millisecond)
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if n := w.count(); n < 2 || n > 4 { // the first, the one the change began, and at most two more
			t.Errorf("%d runs", n)
		}
	})

	t.Run("outage-closes-nothing", func(t *testing.T) {
		seeded := func() *snapshot.Snapshot { return fixture.Seed(fixture.Healthy(), 1) }
		dark := func() *snapshot.Snapshot {
			s := fixture.Healthy()
			s.Observed.Topics = fixture.Refused[[]snapshot.Topic]("topics")
			s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("settings")
			return s
		}
		w := newWatch(t, fixture.Healthy, seeded, dark, dark, seeded)
		w.runAll()
		// One line for each part that went dark and one when it came back. The
		// divergence itself opens once and never closes, and its age goes on, so
		// it is past its bound of 150 seconds when it is seen again.
		wantEvents(t, w.events(t), "opened", "opened", "opened", "closed", "closed", "escalated")
		for _, l := range w.lines(t) {
			if l["event"] == "closed" && l["part"] == nil {
				t.Errorf("the divergence was closed: %v", l)
			}
		}
	})

	t.Run("failed-run-reported-once", func(t *testing.T) {
		w := newWatch(t, fixture.Healthy, nil, nil, fixture.Healthy, fixture.Healthy)
		w.runAll()
		wantEvents(t, w.events(t), "opened", "closed")
	})

	t.Run("bound-passed-once", func(t *testing.T) {
		seeded := func() *snapshot.Snapshot { return fixture.Seed(fixture.Healthy(), 1) }
		w := newWatch(t, fixture.Healthy, seeded, seeded, seeded, seeded, seeded)
		w.runAll() // one minute apart, with a bound of 150 seconds
		wantEvents(t, w.events(t), "opened", "escalated")
	})

	t.Run("healthy-zero-lines", func(t *testing.T) {
		fixture.NeedsCluster(t)
		// The first run and at least three more. A run takes a few seconds.
		if out := watchLive(t, 10*time.Second, func() { time.Sleep(90 * time.Second) }); len(out) != 0 {
			t.Errorf("%s", out)
		}
	})
}

// watchLive runs bin/verify --watch on the live cluster while do runs, and
// returns what it printed.
func watchLive(t *testing.T, interval time.Duration, do func()) []byte {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "verify.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/verify").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	cmd := exec.Command(bin, append(fixture.Options(), "--watch", "--interval", fmt.Sprint(int(interval.Seconds())), "--ledger", filepath.Join(t.TempDir(), "ledger.json"))...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	do()
	select {
	case err := <-ended:
		t.Fatalf("the watch ended by itself: %v, %s", err, stderr.Bytes())
	default:
	}
	_ = cmd.Process.Kill() // Windows has no signal to stop it with
	<-ended
	return stdout.Bytes()
}

type watcher struct {
	loop    *watch.Loop
	hold    sync.Mutex
	settled chan struct{}

	mu    sync.Mutex
	runs  int
	total int
	out   bytes.Buffer
	stop  context.CancelFunc
}

// newWatch makes a loop that sees the given snapshots, one minute apart. The
// last one repeats.
func newWatch(t *testing.T, states ...func() *snapshot.Snapshot) *watcher {
	w := &watcher{settled: make(chan struct{}, 1), total: len(states)}
	path := filepath.Join(t.TempDir(), "ledger.json")
	o := report.Options{Ledger: path, Overrides: []bound.Override{{
		Cluster: "kafka/my-cluster", Kind: "KafkaTopic", Operation: bound.ConfigChange, Seconds: 150, Owner: "test", Reason: "test",
	}}}
	w.loop = &watch.Loop{Interval: time.Millisecond, Ledger: path, Out: &w.out, Run: func(context.Context) (*snapshot.Snapshot, *report.Report, error) {
		w.hold.Lock()
		defer w.hold.Unlock()
		w.mu.Lock()
		n := w.runs
		w.runs++
		if w.runs == w.total && w.stop != nil {
			w.stop()
		}
		w.mu.Unlock()
		state := states[min(n, len(states)-1)]
		if state == nil {
			return nil, nil, errors.New("no result")
		}
		s := state()
		s.Cluster.TakenAt = fixture.At.Add(time.Duration(n) * time.Minute)
		r, err := report.Build(s, o)
		return s, r, err
	}}
	return w
}

func (w *watcher) runAll() {
	ctx, cancel := context.WithCancel(context.Background())
	w.stop = cancel
	_ = w.loop.Do(ctx)
}

func (w *watcher) count() int { w.mu.Lock(); defer w.mu.Unlock(); return w.runs }

func (w *watcher) waitFor(t *testing.T, n int) {
	t.Helper()
	for range 500 {
		if w.count() >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%d runs, want %d", w.count(), n)
}

func (w *watcher) lines(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range bytes.Split(bytes.TrimSpace(w.out.Bytes()), []byte("\n")) {
		var m map[string]any
		if err := json.Unmarshal(l, &m); err != nil {
			t.Fatalf("%s: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

func (w *watcher) events(t *testing.T) []string {
	var out []string
	for _, l := range w.lines(t) {
		out = append(out, l["event"].(string))
	}
	return out
}

func wantEvents(t *testing.T, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("events %v, want %v", got, want)
		}
	}
}
