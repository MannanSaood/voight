// Package build turns a cluster and the versions a team wants into one ordered
// plan. It runs none of the commands that it writes.
package build

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/plan/refuse"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/unverifiable"
)

const (
	Go         = "go"
	NoGo       = "no-go"
	Incomplete = "incomplete"

	Kubernetes  = "kubernetes"
	CertManager = "cert-manager"
	Strimzi     = "strimzi"
	Kafka       = "kafka"

	Rotation = "certificate-rotation"
)

var ErrTarget = errors.New("bad target")

type Window struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// Target is the input. See contracts/plan-target.schema.json.
type Target struct {
	Window    Window            `json:"window"`
	Current   map[string]string `json:"current"`
	Target    map[string]string `json:"target"`
	Rotations []string          `json:"rotations"`
}

type Step struct {
	ID             string     `json:"id"`
	Order          int        `json:"order"`
	Engine         string     `json:"engine"`
	Operation      string     `json:"operation"`
	From           string     `json:"from"`
	To             string     `json:"to"`
	Reversibility  graph.Fact `json:"reversibility"`
	Checkpoint     string     `json:"checkpoint"`
	ForwardCommand string     `json:"forward_command"`
	ReverseCommand *string    `json:"reverse_command"`
	Facts          []string   `json:"facts"`
}

type Plan struct {
	Cluster  string                `json:"cluster"`
	Current  map[string]graph.Fact `json:"current"`
	Target   map[string]string     `json:"target"`
	Window   Window                `json:"window"`
	Steps    []Step                `json:"steps"`
	Verdict  string                `json:"verdict"`
	Reasons  []refuse.Reason       `json:"reasons"`
	Unknowns []string              `json:"unknowns"`
}

func ReadTarget(b []byte) (Target, error) {
	var t Target
	if err := contract.Decode("plan-target.schema.json", b, &t); err != nil {
		return t, err
	}
	if !t.Window.Start.Before(t.Window.End) {
		return t, fmt.Errorf("%w: the window ends before it starts", ErrTarget)
	}
	for _, versions := range []map[string]string{t.Current, t.Target} {
		for engine, v := range versions {
			if !facts.Valid(v) {
				return t, fmt.Errorf("%w: %s %q is not a released version", ErrTarget, engine, v)
			}
		}
	}
	for _, engine := range []string{Strimzi, Kafka} {
		if t.Current[engine] != "" {
			return t, fmt.Errorf("%w: the current version of %s is read from the cluster, and cannot be stated", ErrTarget, engine)
		}
	}
	return t, nil
}

func Read(b []byte) (*Plan, error) {
	var p Plan
	return &p, contract.Decode("plan.schema.json", b, &p)
}

func (p *Plan) ExitCode() int {
	return map[string]int{Go: 0, NoGo: 1}[p.Verdict] + map[string]int{Incomplete: 2}[p.Verdict]
}

// Class returns the class of a step, or false if it is not known.
func (s Step) Class() (graph.Reversibility, bool) {
	v, known := s.Reversibility.Value()
	return graph.Reversibility(fmt.Sprint(v)), known
}

type builder struct {
	*Plan
	snap    *snapshot.Snapshot
	set     facts.Set
	now     map[string]string // versions that are known
	changes []refuse.Change   // new versions
	certs   []refuse.Change   // certificates that expire in the window
	renewed map[string]string // the listeners behind each of certs, by engine
}

// Make builds the plan. An error means that there was nothing to plan from.
func Make(s *snapshot.Snapshot, t Target, set facts.Set) (*Plan, error) {
	if side := report.SideUnread(s); side != "" {
		return nil, fmt.Errorf("the %s side of the cluster could not be read at all", side)
	}
	b := &builder{snap: s, set: set, now: map[string]string{}, renewed: map[string]string{},
		Plan: &Plan{Cluster: report.ClusterID(s.Cluster), Current: map[string]graph.Fact{}, Target: t.Target, Window: t.Window, Steps: []Step{}, Reasons: []refuse.Reason{}, Unknowns: []string{}}}
	verify, err := report.Build(s, report.Options{})
	if err != nil {
		return nil, err
	}

	b.versions(t)
	if err := b.certificates(t, verify); err != nil {
		return nil, err
	}
	if stop := append(b.open(verify), b.refusals()...); len(stop) > 0 {
		b.Verdict, b.Reasons = NoGo, stop
		return b.Plan, nil
	}
	b.start(verify)
	b.rotate()
	b.order()
	b.Verdict = Go
	if len(b.Reasons) > 0 {
		b.Verdict = Incomplete
	}
	return b.Plan, nil
}

func (b *builder) because(r refuse.Reason) { b.Reasons = append(b.Reasons, r) }

// open returns a reason for each divergence that is not still settling. With
// one, the start is not what it claims to be. A certificate that is due is left
// out if the plan handles it: it becomes a step or a refusal.
func (b *builder) open(verify *report.Report) []refuse.Reason {
	var out []refuse.Reason
	for _, d := range verify.Divergences {
		if b.handled(d) {
			continue
		}
		if class := *d.Record.Classification; class != classify.InFlight {
			out = append(out, refuse.Reason{Case: "open-divergence", Text: fmt.Sprintf("Verify already finds a difference (%s): %s", class, *d.Record.Key)})
		}
	}
	return out
}

func (b *builder) handled(d classify.Result) bool {
	for _, listeners := range b.renewed {
		for _, l := range strings.Split(listeners, ", ") {
			if d.Record.Difference.Field == "identity."+l+".expiry" {
				return true
			}
		}
	}
	return false
}

// start lists what Verify could not say about the cluster. Only what it was
// refused counts against the plan. The rest is never readable.
func (b *builder) start(verify *report.Report) {
	for _, d := range verify.Divergences {
		if b.handled(d) {
			b.Unknowns = append(b.Unknowns, "why this certificate has not been renewed yet, although it is due: "+*d.Record.Key)
			continue
		}
		b.because(refuse.Reason{Case: "change-in-flight", Text: "A change is still settling: " + *d.Record.Key})
	}
	for _, f := range verify.Unverifiable {
		why := f.Record.Difference.Observed
		if why.IsKnown() {
			why = f.Record.Difference.Declared
		}
		text := *f.Record.Key + ": " + unverifiable.Phrase(why)
		refused := why.Reason() == graph.Permission || why.Reason() == graph.Unreachable
		// Clients in other namespaces are outside the access model for good.
		if f.Record.Difference.Side == record.Consumer("*", "*") {
			refused = false
		}
		if refused {
			b.because(refuse.Reason{Case: "not-read", Text: text})
		} else {
			b.Unknowns = append(b.Unknowns, text)
		}
	}
}

func (b *builder) versions(t Target) {
	for engine, v := range t.Current {
		b.Current[engine] = finding.Known(v, "stated in the target file, not observed")
	}
	b.Current[Strimzi] = b.snap.Cluster.StrimziVersion
	b.Current[Kafka] = finding.Unknown(graph.NotDeclarable, "Kafka spec.kafka.version")
	if kafka, why, ok := b.snap.Declared.Kafka.Get(); !ok {
		b.Current[Kafka] = why
	} else if v := field(kafka, "kafka", "version"); v != nil {
		b.Current[Kafka] = finding.Known(v, "Kafka spec.kafka.version, which is declared and not observed")
	}
	for engine, f := range b.Current {
		if v, _ := f.Value(); facts.Valid(fmt.Sprint(v)) {
			b.now[engine] = fmt.Sprint(v)
		}
	}
	for _, engine := range slices.Sorted(maps.Keys(t.Target)) {
		to, from := t.Target[engine], b.now[engine]
		if from == "" {
			b.because(refuse.Reason{Case: "version-not-known", To: &to, Text: "The current version of " + engine + " is not known."})
			continue
		}
		c := refuse.Change{Engine: engine, Operation: facts.Upgrade, From: from, To: to}
		switch facts.Compare(from, to) {
		case 0:
			continue
		case 1:
			c.Operation = facts.Downgrade
		}
		c.Case = engine + "-" + c.Operation
		b.changes = append(b.changes, c)
	}
}

// pairs are the engines whose versions depend on each other.
var pairs = [][2]string{{CertManager, Kubernetes}, {Strimzi, Kubernetes}, {Strimzi, Kafka}}

// refusals looks at the target as a whole. What it cannot judge makes the plan
// incomplete.
func (b *builder) refusals() []refuse.Reason {
	all := slices.Concat(b.changes, b.certs)
	end := maps.Clone(b.now)
	for _, c := range b.changes {
		end[c.Engine] = c.To
	}
	for _, p := range pairs {
		if (end[p[0]] != b.now[p[0]] || end[p[1]] != b.now[p[1]]) && end[p[0]] != "" && end[p[1]] != "" {
			all = append(all, together(p, end))
		}
	}
	refusals, unjudged := refuse.Check(all, b.set)
	b.Reasons = append(b.Reasons, unjudged...)
	return refusals
}

func together(p [2]string, at map[string]string) refuse.Change {
	return refuse.Change{Case: p[0] + "-with-" + p[1], Engine: p[0] + "+" + p[1], Operation: facts.Skew, From: at[p[0]], To: at[p[1]]}
}

// certificates finds what expires before the window ends. One CA serves every
// listener that it signed.
func (b *builder) certificates(t Target, verify *report.Report) error {
	for _, name := range t.Rotations {
		if !slices.ContainsFunc(verify.Edges, func(e edge) bool { return e.Listener == name }) {
			return fmt.Errorf("%w: rotations names %q, which is not a TLS listener that was read", ErrTarget, name)
		}
	}
	if _, why, ok := b.snap.Observed.Listeners.Get(); !ok {
		b.because(refuse.Reason{Case: "expiry-not-read", Text: "No certificate could be read: " + unverifiable.Phrase(why)})
	}
	for _, e := range verify.Edges {
		v, known := e.Facts["expiry"].Value()
		expiry, err := time.Parse(time.RFC3339, fmt.Sprint(v))
		if !known || err != nil {
			b.because(refuse.Reason{Case: "expiry-not-read", Text: "The expiry of the certificate of listener " + e.Listener + " is not known: " + unverifiable.Phrase(e.Facts["expiry"])})
			continue
		}
		if !expiry.Before(b.Window.End) {
			continue
		}
		engine := b.authority(e, slices.Contains(t.Rotations, e.Listener))
		about := fmt.Sprintf("The certificate of listener %s expires on %s, before the window ends.", e.Listener, v)
		if b.renewed[engine] != "" {
			b.renewed[engine] += ", " + e.Listener
			continue
		}
		b.renewed[engine] = e.Listener
		version := cmp.Or(b.now[Strimzi], "unknown")
		b.certs = append(b.certs, refuse.Change{Case: "certificate-expires-in-window", Engine: engine, Operation: facts.Upgrade, From: version, To: version, About: about})
	}
	return nil
}

// authority says who has to renew the certificate, in the terms of the facts.
func (b *builder) authority(e edge, planned bool) string {
	kafka, _, _ := b.snap.Declared.Kafka.Get()
	kind, _ := e.IssuerKind.Value()
	switch {
	case kind == "strimzi" && field(kafka, "clusterCa", "generateCertificateAuthority") != false:
		return "strimzi-managed-ca"
	case kind == "strimzi" && planned:
		return "own-ca"
	case kind == "strimzi":
		return "own-ca-without-renewal"
	case kind != nil:
		return fmt.Sprint(kind) + "-certificate"
	}
	return "certificate-of-unknown-issuer"
}

func field(r snapshot.Resource, outer, name string) any {
	m, _ := r.Spec[outer].(map[string]any)
	return m[name]
}

// rotate puts the certificates first, so that each is valid during the rest.
func (b *builder) rotate() {
	for _, c := range b.certs {
		b.step(Step{ID: "rotate-" + c.Engine, Engine: c.Engine, Operation: Rotation, From: c.From, To: c.To,
			Checkpoint: "Listener " + b.renewed[c.Engine] + " presents a new certificate that is valid after the window, every client trusts it, and Verify finds no difference."}, c, nil)
	}
}

// step adds a step with its class, commands and facts. The class is the
// strictest of its facts.
func (b *builder) step(s Step, c refuse.Change, others []string) {
	found, why := b.set.Lookup(c.Engine, c.Operation, c.From, c.To)
	s.Order, s.Reversibility, s.Facts = len(b.Steps)+1, why, []string{}
	strict := []graph.Reversibility{graph.Reversible, graph.OneWay, graph.NoPath}
	class := -1
	for _, e := range found {
		s.Facts = append(s.Facts, e.ID)
		if i := slices.Index(strict, e.Reversibility); i > class {
			class, s.Reversibility = i, finding.Known(string(e.Reversibility), "fact "+e.ID)
		}
	}
	if found == nil {
		b.because(refuse.NoFact(c, why))
	}
	for _, id := range others {
		if !slices.Contains(s.Facts, id) {
			s.Facts = append(s.Facts, id)
		}
	}
	forward, reverse := b.commands(s)
	s.ForwardCommand = forward
	if class == 0 {
		s.ReverseCommand = &reverse
	}
	b.Steps = append(b.Steps, s)
}

func (b *builder) planned(engine string) bool {
	return slices.Contains([]string{Kubernetes, CertManager, Strimzi, Kafka}, engine)
}

func stepID(c refuse.Change) string {
	return strings.ToLower(c.Engine + "-" + strings.TrimPrefix(c.To, "v"))
}
