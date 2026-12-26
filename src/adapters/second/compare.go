package second

import (
	"fmt"
	"strings"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/groups"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

const (
	declaredBy = "Client.FullStatus relations.endpoints"
	observedBy = "Application.UnitsInfo relation-data"
)

// Cluster names the model in the form that a report uses. The two facts that
// only Strimzi has are unknown.
func (s *State) Cluster() snapshot.Cluster {
	return snapshot.Cluster{Namespace: s.Controller, Name: s.Model, TakenAt: s.TakenAt,
		StrimziVersion: finding.Unknown(graph.NotDeclarable, "Strimzi version"), Legacy: finding.Unknown(graph.NotDeclarable, "metadata mode")}
}

func (s *State) resource(kind, name string) record.Resource {
	return record.Resource{Engine: Engine, Kind: kind, Namespace: s.Controller + "/" + s.Model, Name: name}
}

func (s *State) model() record.Resource {
	return record.Resource{Engine: Engine, Kind: "model", Namespace: s.Controller, Name: s.Model}
}

func noGeneration() graph.Fact { return finding.Unknown(graph.NoEngineSignal, "generation") }

// unitCharm is always unknown. Juju 4.1.0 has a field for the charm of a unit, and
// fills it with the charm of the application, so it cannot show a unit that is
// behind.
func unitCharm() graph.Fact {
	return finding.Unknown(graph.NoEngineSignal, "charm that the unit runs")
}

// Findings compares the two sides, and lists what could not be compared.
func (s *State) Findings() ([]finding.Finding, error) {
	var out []finding.Finding
	var failed error
	add := func(r record.Resource, field string, declared, observed graph.Fact, evidence ...string) {
		rec, err := record.New(r, noGeneration(), finding.Unknown(graph.NoEngineSignal, "operation"),
			&record.Difference{Field: field, Side: record.Application, Declared: declared, Observed: observed}, s.TakenAt)
		if err != nil && failed == nil {
			failed = err
		}
		out = append(out, finding.Finding{Record: rec, Evidence: evidence})
	}
	unknown := func(r record.Resource, field string, why graph.Fact) { add(r, field, why, why) }

	own := map[string]bool{} // the units of this model
	for _, a := range s.Applications {
		app := s.resource("application", a.Name)
		for _, u := range a.Units {
			own[u.Name] = true
			unknown(app, "charm-revision/"+u.Name, unitCharm())
			unknown(app, "works/"+u.Name, finding.Unknown(graph.NoEngineSignal, "a status that the charm does not set itself"))
		}
		unknown(app, "workload-settings", finding.Unknown(graph.NotDeclarable, "settings of the workload"))
	}
	if _, why, ok := s.Offers.Get(); !ok {
		unknown(s.model(), "offers", why)
	}
	sides, why, ok := s.Sides.Get()
	if !ok {
		unknown(s.model(), "relation-data", why)
	}
	for _, r := range s.Relations {
		for _, side := range sides {
			for _, u := range side.Units {
				if side.Relation != r.ID || !own[u.Unit] || u.InScope {
					continue
				}
				res, field := s.resource("relation", fmt.Sprint(r.ID)), "in-scope/"+u.Unit
				if r.Scope != "global" { // it joins only the unit that it runs next to
					unknown(res, field, finding.Unknown(graph.NoEngineSignal, "which units have to join"))
					continue
				}
				add(res, field, finding.Known(true, declaredBy), finding.Known(false, observedBy), "relation "+r.Key)
			}
		}
	}
	list, why, ok := s.Secrets.Get()
	if !ok {
		unknown(s.model(), "secrets", why)
	}
	for _, x := range list {
		unknown(s.resource("secret", x.URI), "subject", finding.Unknown(graph.SecretNotRead, "subject"))
	}
	return out, failed
}

// Report classifies the findings with the rules that Strimzi uses. The model has
// no clock and no timings, so an age needs a ledger and a bound an override.
func (s *State) Report(o report.Options) (*report.Report, error) {
	found, err := s.Findings()
	if err != nil {
		return nil, err
	}
	r := &report.Report{Cluster: s.Cluster(), Groups: []groups.Observation{}, Edges: []identity.Edge{}}
	bounds := make([]bound.Result, len(found))
	var entries []ledger.Entry
	for i, f := range found {
		if f.Record.Outcome == record.Diverged {
			bounds[i] = bound.Resolve(report.ClusterID(r.Cluster), f.Record.Resource.Kind, bound.ConfigChange, nil, o.Overrides)
		}
		entries = append(entries, ledger.Entry{Record: f.Record, Bound: bounds[i].Seconds})
	}
	ages := map[string]ledger.Age{}
	if o.Ledger != "" {
		// Every relation of the model is read, so a key that is not among the findings
		// is closed. That needs the side of the units as well.
		_, _, sides := s.Sides.Get()
		read := func(key string) bool {
			p, err := record.ParseKey(key)
			return err == nil && sides && p[0] == Engine && p[1] == "relation" && p[2] == s.resource("", "").Namespace && strings.HasPrefix(p[4], "in-scope/")
		}
		res, err := ledger.Apply(o.Ledger, ledger.Run{At: s.TakenAt, Entries: entries, WasRead: read})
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
		age, ok := ages[*f.Record.Key]
		if !ok {
			age.Seconds = finding.Unknown(graph.NoHistory, "start time")
		}
		r.Divergences = append(r.Divergences, classify.Classify(f, classify.Clock{}, age, bounds[i]))
	}
	return r, nil
}
