// Package detectability says whether a failure would have been seen from the
// lines of bin/verify --watch alone, and how early.
package detectability

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/MannanSaood/voight/conditions"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/replay/invariants"
)

const (
	Detected    = "detected"
	NotDetected = "not_detected"
	Unknown     = "unknown"
)

type Condition struct {
	FailureClass   string                `json:"failure_class"`
	Kind           string                `json:"kind"`
	FieldPrefix    string                `json:"field_prefix"`
	Classification record.Classification `json:"classification"`
	When           string                `json:"when"`
}

// Rules is every condition, and the reason for each class that has none.
type Rules struct {
	Conditions   []Condition
	Undetectable map[string]string
}

func Load() (Rules, error) {
	var r Rules
	names, err := fs.Glob(conditions.Files, "*.json")
	if err != nil {
		return r, err
	}
	for _, name := range names {
		b, err := conditions.Files.ReadFile(name)
		if err != nil {
			return r, err
		}
		if name == "undetectable.json" {
			if err := json.Unmarshal(b, &r.Undetectable); err != nil {
				return r, err
			}
			continue
		}
		var c Condition
		if err := contract.Decode("condition.schema.json", b, &c); err != nil {
			return r, fmt.Errorf("%s: %w", name, err)
		}
		r.Conditions = append(r.Conditions, c)
	}
	return r, nil
}

// Event is one line of the watcher.
type Event struct {
	Event  string    `json:"event"`
	Part   string    `json:"part"` // set if the line is about something that could not be read
	RunAt  time.Time `json:"run_at"`
	Record struct {
		Key            string                `json:"key"`
		Kind           string                `json:"kind"`
		Outcome        record.Outcome        `json:"outcome"`
		Classification record.Classification `json:"classification"`
		Escalated      bool                  `json:"escalated"`
		Difference     struct {
			Field string `json:"field"`
		} `json:"difference"`
	} `json:"record"`
}

func ReadEvents(lines []byte) ([]Event, error) {
	var out []Event
	sc := bufio.NewScanner(bytes.NewReader(lines))
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var e Event
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

func (c Condition) fires(e Event) bool {
	return e.Part == "" && e.Event != "closed" && e.Record.Outcome == record.Diverged && e.Record.Kind == c.Kind &&
		strings.HasPrefix(e.Record.Difference.Field, c.FieldPrefix) && e.Record.Classification == c.Classification &&
		(c.When == "opened" || e.Record.Escalated)
}

// Fired returns the classes whose condition fired. In a run where nothing went
// wrong, each is a false alarm.
func (r Rules) Fired(events []Event) []string {
	var out []string
	for _, c := range r.Conditions {
		for _, e := range events {
			if c.fires(e) {
				out = append(out, c.FailureClass)
				break
			}
		}
	}
	return out
}

// ClassOf returns the class of a broken invariant.
func (r Rules) ClassOf(b invariants.Result) (string, bool) {
	switch b.Name {
	case invariants.NoLoss:
		return "acknowledged-loss", true
	case invariants.NoRegression:
		return "offset-regression", true
	}
	if b.Record == nil || b.Record.Classification == nil {
		return "", false
	}
	for _, c := range r.Conditions {
		if c.Kind == b.Record.Resource.Kind && c.Classification == *b.Record.Classification && strings.HasPrefix(b.Record.Difference.Field, c.FieldPrefix) {
			return c.FailureClass, true
		}
	}
	return "", false
}

type Result struct {
	FailureClass string     `json:"failure_class"`
	Result       string     `json:"result"`
	FirstEventAt *time.Time `json:"first_event_at"`
	FailureAt    *time.Time `json:"failure_at"`
	LeadSeconds  graph.Fact `json:"lead_seconds"` // above zero if the event came first
	Reason       string     `json:"reason"`
	NearMisses   []string   `json:"near_misses"` // what the watcher could not read
}

// Judge gives one result for each broken invariant. The interval is the
// watcher's. The lead time can be wrong by that much.
func (r Rules) Judge(results []invariants.Result, events []Event, interval time.Duration) []Result {
	out := []Result{}
	for _, b := range results {
		if b.Result == invariants.Broken {
			out = append(out, r.judge(b, events, interval))
		}
	}
	return out
}

func (r Rules) judge(b invariants.Result, events []Event, interval time.Duration) Result {
	res := Result{Result: NotDetected, NearMisses: []string{}, LeadSeconds: finding.Unknown(graph.NoEngineSignal, "an event")}
	if !b.At.IsZero() {
		at := b.At.UTC()
		res.FailureAt = &at
	}
	class, ok := r.ClassOf(b)
	if !ok {
		res.FailureClass, res.Reason = "unclassified", "no condition exists for this kind of failure"
		return res
	}
	res.FailureClass = class
	if why, never := r.Undetectable[class]; never {
		res.Reason = why
		return res
	}

	for _, c := range r.Conditions {
		if c.FailureClass != class {
			continue
		}
		for _, e := range events {
			if !c.fires(e) || b.Key == nil || e.Record.Key != *b.Key {
				continue
			}
			at := e.RunAt.UTC()
			res.Result, res.FirstEventAt = Detected, &at
			res.Reason = fmt.Sprintf("the condition fired. The watcher ran every %d seconds", int64(interval/time.Second))
			if res.FailureAt == nil {
				res.LeadSeconds = finding.Unknown(graph.NoEngineSignal, "time of the failure")
			} else {
				res.LeadSeconds = finding.Known(int64(res.FailureAt.Sub(at)/time.Second), "failure_at minus first_event_at")
			}
			return res
		}
	}
	for _, e := range events {
		if e.Part != "" && e.Part != "run" && e.Event == "opened" {
			res.NearMisses = append(res.NearMisses, "could not be read: "+e.Part)
		}
	}
	if gap, interrupted := gapOf(events, res.FailureAt); interrupted {
		res.Result, res.Reason = Unknown, "the watcher gave no result for "+gap
		return res
	}
	res.Reason = "no line matched the condition"
	return res
}

// gapOf returns how long the watcher was without a result.
func gapOf(events []Event, end *time.Time) (string, bool) {
	var total time.Duration
	var since *time.Time
	found := false
	for _, e := range events {
		if e.Part != "run" {
			continue
		}
		if e.Event == "opened" {
			since, found = &e.RunAt, true
		} else if since != nil {
			total += e.RunAt.Sub(*since)
			since = nil
		}
	}
	if since != nil {
		if end == nil || end.Before(*since) {
			return "the rest of the run", true
		}
		total += end.Sub(*since)
	}
	return fmt.Sprintf("%d seconds", int64(total/time.Second)), found
}
