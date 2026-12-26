// Package watch repeats Verify and prints one line for each change. It keeps no
// past events and acts on nothing.
package watch

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Loop is one watch on one cluster.
type Loop struct {
	Interval time.Duration
	Ledger   string
	// Run takes a snapshot and builds the report from it. It updates the ledger.
	Run func(context.Context) (*snapshot.Snapshot, *report.Report, error)
	// Changes has a value for each change to a resource. It may be nil.
	Changes <-chan struct{}
	Out     io.Writer

	unread  map[string]graph.Fact // the parts that could not be read last time
	records map[string]map[string]any
	failed  bool // the last run gave no result
}

// Do runs until the context ends. It returns an error only if the first run
// fails, or if the output cannot be written.
func (l *Loop) Do(ctx context.Context) error {
	l.unread, l.records = map[string]graph.Fact{}, map[string]map[string]any{}
	if err := l.once(ctx); err != nil {
		return err
	}
	pending := l.pending(ctx)
	timer := time.NewTimer(l.Interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-pending:
		}
		err := l.once(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if failed := err != nil; failed != l.failed { // one line, not one for each try
			l.failed = failed
			line := map[string]any{"event": "closed", "outcome": record.Unverifiable, "part": "run", "run_at": time.Now().UTC().Truncate(time.Second)}
			if failed {
				line["event"], line["error"] = "opened", err.Error()
			}
			if err := l.print(line); err != nil {
				return err
			}
		}
		timer.Reset(l.Interval)
	}
}

// pending holds at most one value, however many changes arrive during a run.
// One run after it covers them all.
func (l *Loop) pending(ctx context.Context) <-chan struct{} {
	out := make(chan struct{}, 1)
	if l.Changes == nil {
		return out
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-l.Changes:
				if !ok {
					return // the interval still runs
				}
			}
			select {
			case out <- struct{}{}:
			default:
			}
		}
	}()
	return out
}

func (l *Loop) once(ctx context.Context) error {
	before, err := ledger.Open(l.Ledger)
	if err != nil {
		return err
	}
	s, r, err := l.Run(ctx)
	if err != nil {
		return err
	}
	after, err := ledger.Open(l.Ledger)
	if err != nil {
		return err
	}
	at := s.Cluster.TakenAt

	now := unreadParts(s)
	for _, part := range slices.Sorted(maps.Keys(now)) {
		if _, open := l.unread[part]; !open {
			if err := l.print(map[string]any{"event": "opened", "outcome": record.Unverifiable, "part": part, "observed": now[part], "run_at": at}); err != nil {
				return err
			}
		}
	}
	for _, part := range slices.Sorted(maps.Keys(l.unread)) {
		if _, still := now[part]; !still {
			if err := l.print(map[string]any{"event": "closed", "outcome": record.Unverifiable, "part": part, "run_at": at}); err != nil {
				return err
			}
		}
	}
	l.unread = now

	for _, d := range r.Divergences {
		key := *d.Record.Key
		entry, err := report.Entry(d)
		if err != nil {
			return err
		}
		l.records[key] = entry
		old, wasOpen := before[key]
		event := ""
		switch {
		case !wasOpen:
			event = "opened"
		case old.StateHash != *d.Record.StateHash:
			event = "changed"
		case d.Escalated && !old.Late:
			event = "escalated"
		}
		if event != "" {
			if err := l.print(map[string]any{"event": event, "record": entry, "age": d.Age, "bound": d.Bound.Seconds, "run_at": at}); err != nil {
				return err
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(before)) {
		if _, open := after[key]; open {
			continue
		}
		var last any = l.records[key]
		if l.records[key] == nil { // it was open before this watch began
			last = map[string]any{"key": key, "state_hash": before[key].StateHash}
		}
		delete(l.records, key)
		if err := l.print(map[string]any{"event": "closed", "record": last, "run_at": at}); err != nil {
			return err
		}
	}
	return nil
}

func (l *Loop) print(line map[string]any) error {
	b, err := json.Marshal(line)
	if err != nil {
		return err
	}
	_, err = l.Out.Write(append(b, '\n'))
	return err
}

func unreadParts(s *snapshot.Snapshot) map[string]graph.Fact {
	out := map[string]graph.Fact{}
	note(out, "declared.kafka", s.Declared.Kafka)
	note(out, "declared.topics", s.Declared.Topics)
	note(out, "declared.users", s.Declared.Users)
	note(out, "observed.topics", s.Observed.Topics)
	note(out, "observed.configs", s.Observed.Configs)
	note(out, "observed.acls", s.Observed.ACLs)
	note(out, "observed.groups", s.Observed.Groups)
	note(out, "observed.brokers", s.Observed.Brokers)
	note(out, "observed.pods", s.Observed.Pods)
	note(out, "observed.listeners", s.Observed.Listeners)
	listeners, _, _ := s.Observed.Listeners.Get()
	for _, x := range listeners {
		note(out, "observed.listeners."+x.Name, x.Chain)
	}
	return out
}

func note[T any](out map[string]graph.Fact, part string, m snapshot.Maybe[T]) {
	if _, why, ok := m.Get(); !ok {
		out[part] = why
	}
}
