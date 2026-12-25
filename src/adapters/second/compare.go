package second

import (
	"fmt"
	"strings"

	"voight/src/bound"
	"voight/src/checks/finding"
	"voight/src/checks/groups"
	"voight/src/checks/identity"
	"voight/src/classify"
	"voight/src/graph"
	"voight/src/ledger"
	"voight/src/record"
	"voight/src/report"
	"voight/src/snapshot"
)

const (
	declaredBy = "Client.FullStatus applications.charm-rev"
	observedBy = "Client.FullStatus units.charm"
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

// running gives the revision of the charm that a unit has accepted.
func running(a Application, u Unit) (own string, rev int64, ok bool) {
	if u.Charm == "" { // Juju leaves it out if it is the application's own
		return a.Charm, a.Revision, true
	}
	name, n, ok := charmOf(u.Charm)
	return name, n, ok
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

	for _, a := range s.Applications {
		app := s.resource("application", a.Name)
		charm, _, named := charmOf(a.Charm)
		for _, u := range a.Units {
			own, rev, ok := running(a, u)
			evidence := []string{fmt.Sprintf("application charm %s, unit charm %s", a.Charm, u.Charm)}
			switch {
			case u.Charm == "":
			case !ok || !named:
				add(app, "charm-revision/"+u.Name, finding.Known(a.Revision, declaredBy), finding.Unknown(graph.NoEngineSignal, "revision in the unit's charm"), evidence...)
			case own != charm: // another charm, whose revision says nothing next to this one's
				add(app, "charm/"+u.Name, finding.Known(charm, "Client.FullStatus applications.charm"), finding.Known(own, observedBy), evidence...)
			case rev != a.Revision:
				add(app, "charm-revision/"+u.Name, finding.Known(a.Revision, declaredBy), finding.Known(rev, observedBy), evidence...)
			}
			unknown(app, "works/"+u.Name, finding.Unknown(graph.NoEngineSignal, "a status that the charm does not set itself"))
		}
		unknown(app, "workload-settings", finding.Unknown(graph.NotDeclarable, "settings of the workload"))
	}
	if _, why, ok := s.Offers.Get(); !ok {
		unknown(s.model(), "offers", why)
	}
	if _, why, ok := s.Sides.Get(); !ok {
		unknown(s.model(), "relation-data", why)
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
		// One call reads every application and unit, so a key of this model that is
		// not among the findings is closed.
		read := func(key string) bool {
			p, err := record.ParseKey(key)
			return err == nil && p[0] == Engine && p[1] == "application" && p[2] == s.resource("", "").Namespace && strings.HasPrefix(p[4], "charm")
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
