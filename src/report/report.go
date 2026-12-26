// Package report runs the checks on a snapshot and writes what they found. Its
// JSON form is in contracts/report.schema.json.
package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/acls"
	"github.com/MannanSaood/voight/src/checks/consumers"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/groups"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/checks/replication"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/strictjson"
	"github.com/MannanSaood/voight/src/unverifiable"
)

// ErrChecks means that a check does not exist.
var ErrChecks = errors.New("unknown check")

// Checks returns the name of every check.
func Checks() []string { return []string{"topics", "acls", "groups", "replication", "identity"} }

// Options decide how a report is made. The zero value runs every check, without
// a ledger or overrides.
type Options struct {
	Checks    []string
	Ledger    string // a path, or empty
	Overrides []bound.Override
}

type Report struct {
	Cluster      snapshot.Cluster
	Divergences  []classify.Result
	Unverifiable []finding.Finding
	Groups       []groups.Observation
	Edges        []identity.Edge
	Warnings     []string
}

// Build runs the checks. If a ledger is given, it is updated.
func Build(s *snapshot.Snapshot, o Options) (*Report, error) {
	if len(o.Checks) == 0 {
		o.Checks = Checks()
	}
	for _, c := range o.Checks {
		if !slices.Contains(Checks(), c) {
			return nil, fmt.Errorf("%w: %q, want one of %v", ErrChecks, c, Checks())
		}
	}
	r := &Report{Cluster: s.Cluster, Groups: []groups.Observation{}, Edges: []identity.Edge{}}
	found, err := r.run(s, o.Checks)
	if err != nil {
		return nil, err
	}

	timings := Timings(s)
	type input struct {
		clock classify.Clock
		bound bound.Result
	}
	inputs := make([]input, len(found))
	var entries []ledger.Entry
	for i, f := range found {
		inputs[i].clock = classify.ClockOf(s, f.Record)
		if f.Record.Outcome == record.Diverged {
			op, err := classify.OperationOf(f.Record.Difference.Field)
			if err != nil {
				return nil, fmt.Errorf("%w: %s", err, *f.Record.Key)
			}
			inputs[i].bound = bound.Resolve(ClusterID(s.Cluster), f.Record.Resource.Kind, op, timings, o.Overrides)
		}
		entries = append(entries, ledger.Entry{Record: f.Record, EngineStart: inputs[i].clock.EngineStart(), Bound: inputs[i].bound.Seconds})
	}

	ages := map[string]ledger.Age{}
	if o.Ledger != "" {
		res, err := ledger.Apply(o.Ledger, ledger.Run{At: s.Cluster.TakenAt, Entries: entries, WasRead: wasRead(s, o.Checks, found)})
		if err != nil {
			return nil, err
		}
		ages, r.Warnings = res.Ages, res.Warnings
	}
	for i, f := range found {
		if f.Record.Outcome != record.Diverged {
			class := classify.Unverifiable
			f.Record.Classification = &class
			r.Unverifiable = append(r.Unverifiable, f)
			continue
		}
		r.Divergences = append(r.Divergences, classify.Classify(f, inputs[i].clock, ageOf(f, inputs[i].clock, ages, s.Cluster.TakenAt), inputs[i].bound))
	}
	return r, nil
}

// ageOf prefers the engine's clock, then the ledger. Without either, the age is
// unknown.
func ageOf(f finding.Finding, clock classify.Clock, ages map[string]ledger.Age, now time.Time) ledger.Age {
	if start := clock.EngineStart(); start != nil && !start.After(now) {
		return ledger.Age{Seconds: finding.Known(int64(now.Sub(*start)/time.Second), "status condition of the resource")}
	}
	if a, ok := ages[*f.Record.Key]; ok {
		return a
	}
	return ledger.Age{Seconds: finding.Unknown(graph.NoHistory, "start time")}
}

func (r *Report) run(s *snapshot.Snapshot, checks []string) ([]finding.Finding, error) {
	var found []finding.Finding
	add := func(f []finding.Finding, err error) error {
		found = append(found, f...)
		return err
	}
	// A field that no check reads is listed with the check nearest to it.
	fields := func(kind string, m snapshot.Maybe[[]snapshot.Resource]) error {
		list, _, _ := m.Get()
		for _, res := range list {
			if err := add(unverifiable.Fields(s, kind, res)); err != nil {
				return err
			}
		}
		return nil
	}
	for _, c := range checks {
		var err error
		switch c {
		case "topics":
			err = errors.Join(add(topics.Check(s)), fields("KafkaTopic", s.Declared.Topics))
		case "acls":
			err = errors.Join(add(acls.Check(s)), fields("KafkaUser", s.Declared.Users))
		case "groups":
			var f []finding.Finding
			r.Groups, f, err = groups.Check(s)
			err = add(f, err)
		case "replication":
			err = add(replication.Check(s))
		case "identity":
			var f []finding.Finding
			r.Edges, f, err = identity.Check(s)
			if err = add(f, err); err == nil {
				err = add(consumers.Check(s, r.Edges))
			}
			if kafka, _, ok := s.Declared.Kafka.Get(); ok && err == nil {
				err = add(unverifiable.Fields(s, "Kafka", kafka))
			}
		}
		if err != nil {
			return nil, fmt.Errorf("check %s: %w", c, err)
		}
	}
	return found, nil
}

// wasRead tells the ledger which earlier divergences this run looked at again.
// A key that this run reports, even as unverifiable, is handled by the ledger.
func wasRead(s *snapshot.Snapshot, checks []string, found []finding.Finding) func(string) bool {
	area := func(field string) string {
		first, _, hasRest := strings.Cut(field, ".")
		if !hasRest {
			return "topic"
		}
		return first
	}
	partly := map[string]bool{} // the areas of a resource that were not read in full
	for _, f := range found {
		if f.Record.Outcome == record.Unverifiable && !strings.HasPrefix(f.Record.Difference.Field, "spec.") {
			partly[f.Record.Resource.Key()+"/"+area(f.Record.Difference.Field)] = true
		}
	}
	declaredTopics, declaredUsers, declaredKafka := ok(s.Declared.Topics), ok(s.Declared.Users), ok(s.Declared.Kafka)
	listeners, _, listenersRead := s.Observed.Listeners.Get()

	return func(key string) bool {
		p, err := record.ParseKey(key)
		if err != nil {
			return false
		}
		id, field := record.Resource{Engine: p[0], Kind: p[1], Namespace: p[2], Name: p[3]}, p[4]
		if p[0] != finding.Engine || p[2] != s.Cluster.Namespace {
			return false
		}
		switch a := area(field); a {
		case "topic", "config":
			return slices.Contains(checks, "topics") && declaredTopics && ok(s.Observed.Topics) && !partly[id.Key()+"/"+a]
		case "acl":
			return slices.Contains(checks, "acls") && declaredUsers && declaredKafka && ok(s.Observed.ACLs)
		case "partition":
			return slices.Contains(checks, "replication") && declaredTopics && ok(s.Observed.Topics) && !partly[id.Key()+"/"+a]
		case "identity":
			if !slices.Contains(checks, "identity") || !declaredKafka || !listenersRead || p[3] != s.Cluster.Name {
				return false
			}
			for _, l := range listeners {
				if strings.HasPrefix(field, "identity."+l.Name+".") && !ok(l.Chain) {
					return false
				}
			}
			return !strings.HasSuffix(field, ".consumer") || (ok(s.Observed.Pods) && ok(s.Observed.Groups))
		}
		return false
	}
}

func ok[T any](m snapshot.Maybe[T]) bool { _, _, read := m.Get(); return read }

// ClusterID is the name that a bound override uses for a cluster.
func ClusterID(c snapshot.Cluster) string { return c.Namespace + "/" + c.Name }

// SideUnread returns the side of the cluster that could not be read at all, or
// an empty string.
func SideUnread(s *snapshot.Snapshot) string {
	if !ok(s.Declared.Kafka) && !ok(s.Declared.Topics) && !ok(s.Declared.Users) {
		return "declared"
	}
	if !ok(s.Observed.Topics) && !ok(s.Observed.Configs) && !ok(s.Observed.ACLs) && !ok(s.Observed.Groups) && !ok(s.Observed.Brokers) {
		return "observed"
	}
	return ""
}

// ExitCode is the code of --ci: 1 if there is a difference that is not in
// flight. What could not be verified does not change it.
func (r *Report) ExitCode() int {
	for _, d := range r.Divergences {
		if *d.Record.Classification != classify.InFlight {
			return 1
		}
	}
	return 0
}

// Counts returns the number of records in each class.
func (r *Report) Counts() map[record.Classification]int {
	out := map[record.Classification]int{}
	for _, c := range record.Classifications() {
		out[c] = 0
	}
	for _, d := range r.Divergences {
		out[*d.Record.Classification]++
	}
	out[classify.Unverifiable] += len(r.Unverifiable)
	return out
}

// Entry returns the JSON form of one divergence.
func Entry(d classify.Result) (map[string]any, error) {
	b, err := d.Record.MarshalJSON()
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	out["age"], out["is_minimum"] = d.Age, d.IsMinimum
	out["bound"], out["bound_source"], out["derivation"] = d.Bound.Seconds, d.Bound.Source, d.Bound.Derivation
	out["escalated"] = d.Escalated
	return out, nil
}

func (r *Report) MarshalJSON() ([]byte, error) {
	divergences := []map[string]any{}
	evidence := map[string][]string{}
	for _, d := range r.Divergences {
		e, err := Entry(d)
		if err != nil {
			return nil, err
		}
		divergences = append(divergences, e)
		if len(d.Evidence) > 0 {
			evidence[*d.Record.Key] = d.Evidence
		}
	}
	unread := []record.Record{}
	for _, f := range r.Unverifiable {
		unread = append(unread, f.Record)
		if len(f.Evidence) > 0 {
			evidence[*f.Record.Key] = f.Evidence
		}
	}
	return strictjson.Encode(map[string]any{
		"cluster":      map[string]any{"namespace": r.Cluster.Namespace, "name": r.Cluster.Name, "strimzi_version": r.Cluster.StrimziVersion, "legacy": r.Cluster.Legacy},
		"taken_at":     r.Cluster.TakenAt,
		"divergences":  divergences,
		"unverifiable": unread,
		"observations": map[string]any{"groups": r.Groups, "identity": r.Edges, "evidence": evidence},
		"counts":       r.Counts(),
	})
}

// WriteText writes the report for a person.
func (r *Report) WriteText(w io.Writer) error {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	p("Cluster %s in namespace %s, read at %s", r.Cluster.Name, r.Cluster.Namespace, r.Cluster.TakenAt.Format(time.RFC3339))
	for _, m := range r.Warnings {
		p("Warning: %s", m)
	}

	p("\nDivergences: %d", len(r.Divergences))
	for _, d := range r.Divergences {
		diff := d.Record.Difference
		late := ""
		if d.Escalated {
			late = ", over its bound"
		}
		p("\n- %s%s: %s", *d.Record.Classification, late, *d.Record.Key)
		p("  declared: %s", say(diff.Declared))
		p("  observed: %s", say(diff.Observed))
		p("  open for: %s", age(d.Age, d.IsMinimum, d.Record.Generation))
		p("  allowed:  %s", d.Bound.Derivation)
		if *d.Record.Classification == classify.Drift {
			p("  meaning:  drift, or a change that was never applied")
		}
		for _, e := range d.Evidence {
			p("  evidence: %s", e)
		}
	}

	if len(r.Groups) > 0 {
		p("\nConsumer groups")
		for _, g := range r.Groups {
			p("- %s: state %s, %d members", g.Group, say(g.State), len(g.Members))
			for _, x := range g.Partitions {
				p("  %s partition %d: lag %s, committed %s, end %s", x.Topic, x.Partition, say(x.Lag), say(x.Committed), say(x.End))
			}
		}
	}
	if len(r.Edges) > 0 {
		p("\nListener certificates")
		for _, e := range r.Edges {
			p("- %s: expires %s, issued by %s, window in days: %s", e.Listener, say(e.Facts["expiry"]), say(e.IssuerKind), say(e.Window))
			p("  %s", unverifiable.Say("owner not read"))
			for _, c := range e.Consumers {
				p("  consumer %s holds the current CA certificate: %s", c.Workload, say(c.OnEdge))
			}
		}
	}

	p("\nNot verified")
	for _, f := range r.Unverifiable {
		d := f.Record.Difference
		why := d.Observed
		if why.IsKnown() {
			why = d.Declared
		}
		p("- %s: %s", *f.Record.Key, unverifiable.Phrase(why))
	}
	p("\n%d in flight. %d items could not be verified", r.Counts()[classify.InFlight], len(r.Unverifiable))
	_, err := io.WriteString(w, b.String())
	return err
}

func say(f graph.Fact) string {
	v, known := f.Value()
	if !known {
		return unverifiable.Phrase(f)
	}
	b, err := strictjson.Encode(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return strings.Trim(string(b), `"`)
}

func age(f graph.Fact, minimum bool, generation graph.Fact) string {
	v, known := f.Value()
	switch {
	case known && minimum:
		return fmt.Sprintf("at least %v seconds", v)
	case known:
		return fmt.Sprintf("%v seconds", v)
	case f.Reason() == graph.StatusBehind:
		return unverifiable.Say("age unknown") + ", since generation " + say(generation)
	}
	return unverifiable.Say("age unknown")
}
