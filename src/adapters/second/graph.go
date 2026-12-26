package second

import (
	"fmt"
	"strings"
	"time"

	"voight/src/checks/finding"
	"voight/src/graph"
	"voight/src/record"
)

type builder struct {
	graph.Graph
	seen map[string]bool
}

func (b *builder) node(r record.Resource, t graph.NodeType, declared, observed map[string]graph.Fact) string {
	id := r.Key()
	if !b.seen[id] {
		b.seen[id] = true
		b.Nodes = append(b.Nodes, graph.Node{ID: id, Type: t, Declared: declared, Observed: observed})
	}
	return id
}

func (b *builder) edge(t graph.EdgeType, from, to, what string, facts map[string]graph.Fact) {
	b.Edges = append(b.Edges, graph.Edge{ID: fmt.Sprintf("%d %s", len(b.Edges), what), Type: t, From: from, To: to, Facts: facts})
}

// Graph builds the graph of one model with the types that Strimzi uses. What
// could not be read is an unknown fact on the model.
func (s *State) Graph() (*graph.Graph, error) {
	b := &builder{seen: map[string]bool{}}
	status := func(v any, field string) graph.Fact { return finding.Known(v, "Client.FullStatus "+field) }
	about := map[string]graph.Fact{"juju-version": status(s.Version, "model.version")}
	b.node(s.model(), graph.Resource, nil, about)

	for _, a := range s.Applications {
		channel := finding.Unknown(graph.NotDeclarable, "channel of a local charm")
		if a.Channel != "" {
			channel = status(a.Channel, "applications.charm-channel")
		}
		app := b.node(s.resource("application", a.Name), graph.Resource, map[string]graph.Fact{
			"charm": status(a.Charm, "applications.charm"), "charm-revision": finding.Known(a.Revision, declaredBy),
			"charm-channel": channel, "generation": noGeneration(),
		}, nil)
		for _, u := range a.Units {
			facts := map[string]graph.Fact{"leader": status(u.Leader, "units.leader")}
			for name, v := range map[string]string{"machine": u.Machine, "address": u.Address} {
				facts[name] = finding.Unknown(graph.NoEngineSignal, name)
				if v != "" {
					facts[name] = status(v, "units."+name)
				}
			}
			facts["charm-revision"] = finding.Unknown(graph.NoEngineSignal, "revision in the unit's charm")
			if _, rev, ok := running(a, u); ok {
				facts["charm-revision"] = finding.Known(rev, observedBy)
			}
			b.edge(graph.Runs, app, b.node(s.resource("unit", u.Name), graph.Instance, nil, facts), "unit", nil)
		}
	}
	s.relations(b, about)
	s.material(b, about)
	if _, why, ok := s.Offers.Get(); !ok {
		about["offers"] = why
	}
	return &b.Graph, b.Validate()
}

func (s *State) relations(b *builder, about map[string]graph.Fact) {
	type end struct {
		relation    int64
		application string
	}
	sides, why, ok := s.Sides.Get()
	if !ok {
		about["relation-data"] = why
	}
	seen := map[end]Side{}
	for _, x := range sides {
		seen[end{x.Relation, x.Application}] = x
	}
	ids := map[int64]string{}
	for _, r := range s.Relations {
		id := b.node(s.resource("relation", fmt.Sprint(r.ID)), graph.Resource, map[string]graph.Fact{"interface": finding.Known(r.Interface, "Client.FullStatus relations.interface")}, nil)
		ids[r.ID] = id
		for _, e := range r.Endpoints {
			facts := map[string]graph.Fact{"endpoint": finding.Known(e.Name, "Client.FullStatus relations.endpoints"), "role": finding.Known(e.Role, "Client.FullStatus relations.endpoints")}
			switch side, found := seen[end{r.ID, e.Application}]; {
			case found:
				facts["data-keys"] = finding.Known(side.Keys, "Application.UnitsInfo relation-data")
			case !ok:
				facts["data-keys"] = why
			default: // an application without units, or one in another model
				facts["data-keys"] = finding.Unknown(graph.NotProbed, "data of an application without a unit here")
			}
			b.edge(graph.Member, b.node(s.resource("application", e.Application), graph.Resource, nil, nil), id, "side", facts)
		}
	}
	joined := map[string]bool{}
	for _, x := range sides {
		for _, u := range x.Units {
			id, known := ids[x.Relation]
			if key := fmt.Sprint(x.Relation, u.Unit); known && !joined[key] {
				joined[key] = true
				b.edge(graph.Member, b.node(s.resource("unit", u.Unit), graph.Instance, nil, nil), id, "unit", map[string]graph.Fact{
					"in-scope":  finding.Known(u.InScope, "Application.UnitsInfo relation-data"),
					"data-keys": finding.Known(u.Keys, "Application.UnitsInfo relation-data"),
				})
			}
		}
	}
}

func (s *State) material(b *builder, about map[string]graph.Fact) {
	secrets, why, ok := s.Secrets.Get()
	if !ok {
		about["secrets"] = why
	}
	const source = "Secrets.ListSecrets"
	for _, x := range secrets {
		id := b.node(s.resource("secret", x.URI), graph.Material, nil, nil)
		grants := x.Access
		if len(grants) == 0 {
			grants = []Access{{Target: x.Owner}}
		}
		for _, a := range grants {
			facts := map[string]graph.Fact{
				"issuer":   finding.Unknown(graph.NoEngineSignal, "issuer"),
				"subject":  finding.Unknown(graph.SecretNotRead, "subject"),
				"owner":    finding.Known(x.Owner, source+" owner-tag"),
				"consumer": finding.Absent(source + " access"),
				"expiry":   finding.Absent(source + " latest-expire-time"),
			}
			if len(x.Access) > 0 {
				facts["consumer"] = finding.Known(a.Target, source+" access")
			}
			if x.Expires != nil {
				facts["expiry"] = finding.Known(x.Expires.UTC().Format(time.RFC3339), source+" latest-expire-time")
			}
			who, kind := s.tagged(a.Target)
			b.edge(graph.Identity, id, b.node(who, kind, nil, nil), "secret", facts)
		}
	}
}

// tagged turns a tag of the API, such as unit-app-0, into the thing it names.
func (s *State) tagged(tag string) (record.Resource, graph.NodeType) {
	kind, name, _ := strings.Cut(tag, "-")
	switch kind {
	case "unit":
		if i := strings.LastIndex(name, "-"); i > 0 {
			name = name[:i] + "/" + name[i+1:]
		}
		return s.resource("unit", name), graph.Instance
	case "application":
		return s.resource("application", name), graph.Resource
	}
	return s.model(), graph.Resource // a secret of a user belongs to the model
}
