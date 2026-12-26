// Package invariants judges a run. An invariant is held, broken or unknown, and
// unknown never counts as held.
package invariants

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

const (
	NoLoss       = "no-acknowledged-loss"
	NoRegression = "no-offset-regression"
	ACLs         = "acl-set-equality"
	Converges    = "converges-within-bound"

	Held    = "held"
	Broken  = "broken"
	Unknown = "unknown"
)

type Result struct {
	Name        string   `json:"name"`
	Result      string   `json:"result"`
	AtOperation *string  `json:"at_operation"`
	Evidence    []string `json:"evidence"`
	Key         *string  `json:"key"`

	At     time.Time      `json:"-"` // when it was seen to break
	Record *record.Record `json:"-"` // the divergence behind it, if any
}

// Observed is what was seen during a run, each list in the order of time.
type Observed struct {
	Messages []Messages
	Offsets  []Sample
	Reports  []ReportAt
	Resets   []Reset
	Undone   []Undone
}

// Undone is an operation that the cluster accepted and that had no effect before
// its limit.
type Undone struct {
	Operation  string
	At         time.Time
	BoundKnown bool // or the limit was only the one of the sequence
	Why        string
}

// Messages is what the driver's own producer and consumer saw on its own topic,
// after an operation. After a topic was recreated on purpose, the list starts
// again.
type Messages struct {
	Operation    string
	At           time.Time
	Acknowledged []string
	Read         snapshot.Maybe[[]string]
}

// Sample is one committed offset.
type Sample struct {
	Operation string
	At        time.Time
	Group     string
	Topic     string
	Partition int32
	Offset    graph.Fact // "absent" if the group has none
}

// Reset is an operation that recreates a topic, and with it the offsets.
type Reset struct{ Operation, Topic string }

// ReportAt is one run of the verifier. Report is nil if there was no result.
type ReportAt struct {
	Operation string
	At        time.Time
	Report    *report.Report
}

// Check judges all four invariants. The last report must be from the end of the
// run.
func Check(o Observed) []Result {
	return slices.Concat([]Result{loss(o), regression(o), acls(o)}, converges(o))
}

// AnyBroken says whether the run must exit with 1.
func AnyBroken(results []Result) bool {
	return slices.ContainsFunc(results, func(r Result) bool { return r.Result == Broken })
}

func result(name, state string, evidence ...string) Result {
	return Result{Name: name, Result: state, Evidence: append([]string{}, evidence...)}
}

func broken(name, operation string, at time.Time, evidence ...string) Result {
	r := result(name, Broken, evidence...)
	r.AtOperation, r.At = &operation, at
	return r
}

func loss(o Observed) Result {
	var gaps []string
	readAtEnd := false
	for _, m := range o.Messages {
		read, why, ok := m.Read.Get()
		if readAtEnd = ok; !ok {
			gaps = append(gaps, fmt.Sprintf("after %s the messages could not be read: %s", m.Operation, why.Reason()))
			continue
		}
		have := map[string]bool{}
		for _, id := range read {
			have[id] = true
		}
		var lost []string
		for _, id := range m.Acknowledged {
			if !have[id] {
				lost = append(lost, id)
			}
		}
		if len(lost) > 0 {
			return broken(NoLoss, m.Operation, m.At, fmt.Sprintf("%d of %d acknowledged messages are missing", len(lost), len(m.Acknowledged)), "the first is "+lost[0])
		}
	}
	if !readAtEnd {
		return result(NoLoss, Unknown, append(gaps, "the messages were not read at the end")...)
	}
	return result(NoLoss, Held, gaps...)
}

func regression(o Observed) Result {
	type key struct {
		group, topic string
		partition    int32
	}
	last := map[key]int64{}
	done := map[Reset]bool{}
	var gaps []string
	compared := false
	for _, s := range o.Offsets {
		k := key{s.Group, s.Topic, s.Partition}
		if r := (Reset{s.Operation, s.Topic}); slices.Contains(o.Resets, r) && !done[r] {
			done[r] = true
			for other := range last {
				if other.topic == s.Topic {
					delete(last, other)
				}
			}
		}
		v, known := s.Offset.Value()
		if !known {
			gaps = append(gaps, fmt.Sprintf("%s: %s/%s/%d not sampled at %s: %s", s.Operation, s.Group, s.Topic, s.Partition, s.At.Format(time.RFC3339), s.Offset.Reason()))
			continue
		}
		before, had := last[k]
		where := fmt.Sprintf("group %s, topic %s, partition %d", s.Group, s.Topic, s.Partition)
		now, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
		if err != nil { // absent
			if had {
				return broken(NoRegression, s.Operation, s.At, fmt.Sprintf("%s: offset %d is gone", where, before))
			}
			continue
		}
		if had && now < before {
			return broken(NoRegression, s.Operation, s.At, fmt.Sprintf("%s: offset went from %d to %d", where, before, now))
		}
		compared = compared || had
		last[k] = now
	}
	if !compared {
		return result(NoRegression, Unknown, append(gaps, "no offset was sampled twice")...)
	}
	return result(NoRegression, Held, gaps...)
}

func acls(o Observed) Result {
	isACL := func(f finding.Finding) bool { return strings.HasPrefix(f.Record.Difference.Field, "acl.") }
	for i, at := range o.Reports {
		if at.Report == nil {
			continue
		}
		for _, d := range at.Report.Divergences {
			if isACL(d.Finding) && (d.Escalated || i == len(o.Reports)-1) {
				return byRecord(ACLs, at, d)
			}
		}
	}
	end := atEnd(o)
	if end == nil {
		return result(ACLs, Unknown, "the verifier gave no result at the end")
	}
	for _, f := range end.Unverifiable {
		// An undeclared super user can never be read, and does not count.
		reason := f.Record.Difference.Observed.Reason()
		if isACL(f) && slices.Contains([]graph.Reason{graph.Permission, graph.Unreachable, graph.NotProbed}, reason) {
			return result(ACLs, Unknown, "the ACLs could not be read: "+string(reason))
		}
	}
	return result(ACLs, Held)
}

// converges gives one result for each divergence that did not settle, and for
// each operation that had no effect although the verifier saw no divergence, such
// as a renewal that the operator puts off. Otherwise it gives one for the run.
func converges(o Observed) []Result {
	var out []Result
	reported := map[string]bool{}
	for i, at := range o.Reports {
		if at.Report == nil {
			continue
		}
		for _, d := range at.Report.Divergences {
			key := *d.Record.Key
			if reported[key] || !d.Escalated && i < len(o.Reports)-1 {
				continue
			}
			reported[key] = true
			r := byRecord(Converges, at, d)
			if !d.Escalated && !d.Bound.Seconds.IsKnown() {
				r.Result, r.Evidence = Unknown, []string{"still open at the end of the run, and its bound is not known"}
			}
			out = append(out, r)
		}
	}
	for _, u := range o.Undone {
		if slices.ContainsFunc(out, func(r Result) bool { return r.AtOperation != nil && *r.AtOperation == u.Operation }) {
			continue // the divergence says more
		}
		r := broken(Converges, u.Operation, u.At, "the operation had no effect within its bound: "+u.Why)
		if !u.BoundKnown {
			r.Result, r.Evidence = Unknown, []string{"the operation had no effect, and its bound is not known: " + u.Why}
		}
		out = append(out, r)
	}
	switch {
	case len(out) > 0:
		return out
	case atEnd(o) == nil:
		return []Result{result(Converges, Unknown, "the verifier gave no result at the end")}
	}
	return []Result{result(Converges, Held)}
}

func byRecord(name string, at ReportAt, d classify.Result) Result {
	why := "still open at the end of the run"
	if d.Escalated {
		why = "open for longer than its bound"
	}
	r := broken(name, at.Operation, at.At, why)
	r.Key, r.Record = d.Record.Key, &d.Record
	return r
}

func atEnd(o Observed) *report.Report {
	if len(o.Reports) == 0 {
		return nil
	}
	return o.Reports[len(o.Reports)-1].Report
}
