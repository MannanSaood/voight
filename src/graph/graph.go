// Package graph is the in-memory model of one run: nodes, edges, transitions
// and the Facts they carry. It stores nothing. Its types come from
// design/graph-schema.md and its JSON form from contracts/graph.schema.json.
package graph

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"

	"github.com/MannanSaood/voight/src/strictjson"
)

type NodeType string

const (
	Resource  NodeType = "resource"
	Instance  NodeType = "instance"
	Part      NodeType = "part"
	Material  NodeType = "material"
	Principal NodeType = "principal"
)

type EdgeType string

const (
	Owns     EdgeType = "owns"
	Runs     EdgeType = "runs"
	Member   EdgeType = "member"
	Grant    EdgeType = "grant"
	Uses     EdgeType = "uses"
	Identity EdgeType = "identity"
)

type TransitionType string

const (
	ChangeSetting TransitionType = "change-setting"
	Restart       TransitionType = "restart"
	Rotate        TransitionType = "rotate"
	MovePart      TransitionType = "move-part"
	Upgrade       TransitionType = "upgrade"
)

type Reversibility string

const (
	Reversible Reversibility = "reversible"
	OneWay     Reversibility = "one-way"
	NoPath     Reversibility = "no-path"
)

// NodeTypes returns every node type.
func NodeTypes() []NodeType {
	return []NodeType{Resource, Instance, Part, Material, Principal}
}

// EdgeTypes returns every edge type.
func EdgeTypes() []EdgeType { return []EdgeType{Owns, Runs, Member, Grant, Uses, Identity} }

// TransitionTypes returns every transition type.
func TransitionTypes() []TransitionType {
	return []TransitionType{ChangeSetting, Restart, Rotate, MovePart, Upgrade}
}

// IdentityFacts returns the facts that every identity edge carries, and the
// only ones it may carry. Certificate contents have no place here.
func IdentityFacts() []string {
	return []string{"issuer", "subject", "consumer", "expiry", "owner"}
}

// ends returns the node types that an edge may join.
func ends(t EdgeType) (from, to []NodeType) {
	switch t {
	case Owns:
		return []NodeType{Resource}, NodeTypes()
	case Runs:
		return []NodeType{Resource}, []NodeType{Instance}
	case Member:
		return []NodeType{Instance, Resource, Part}, []NodeType{Resource, Part, Instance}
	case Grant:
		return []NodeType{Principal}, []NodeType{Resource}
	case Uses:
		return []NodeType{Instance}, []NodeType{Material}
	case Identity:
		return []NodeType{Material, Part}, []NodeType{Instance, Resource}
	}
	return nil, nil
}

// classes returns the reversibility classes that a transition may have.
func classes(t TransitionType) []Reversibility {
	switch t {
	case ChangeSetting, Restart, MovePart:
		return []Reversibility{Reversible}
	case Rotate:
		return []Reversibility{OneWay}
	case Upgrade:
		return []Reversibility{Reversible, OneWay, NoPath}
	}
	return nil
}

// Node is one thing, with what was asked for and what was seen.
type Node struct {
	ID       string          `json:"id"`
	Type     NodeType        `json:"type"`
	Declared map[string]Fact `json:"declared"`
	Observed map[string]Fact `json:"observed"`
}

// Edge joins two nodes by ID.
type Edge struct {
	ID    string          `json:"id"`
	Type  EdgeType        `json:"type"`
	From  string          `json:"from"`
	To    string          `json:"to"`
	Facts map[string]Fact `json:"facts"`
}

// Transition is an operation, with what must hold before and after it.
type Transition struct {
	ID            string         `json:"id"`
	Type          TransitionType `json:"type"`
	Precondition  string         `json:"precondition"`
	Postcondition string         `json:"postcondition"`
	Reversibility Reversibility  `json:"reversibility"`
}

// Graph is built for one run and thrown away.
type Graph struct {
	Nodes       []Node       `json:"nodes"`
	Edges       []Edge       `json:"edges"`
	Transitions []Transition `json:"transitions"`
}

// Read reads and validates one graph.
func Read(r io.Reader) (*Graph, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var g Graph
	if err := strictjson.Fields(data, strictjson.Field{Name: "nodes", Dest: &g.Nodes}, strictjson.Field{Name: "edges", Dest: &g.Edges}, strictjson.Field{Name: "transitions", Dest: &g.Transitions}); err != nil {
		return nil, err
	}
	if err := g.Validate(); err != nil {
		return nil, err
	}
	return &g, nil
}

// Write validates the graph and writes it as indented JSON.
func (g *Graph) Write(w io.Writer) error {
	if err := g.Validate(); err != nil {
		return err
	}
	e := json.NewEncoder(w)
	e.SetEscapeHTML(false)
	e.SetIndent("", "  ")
	return e.Encode(g)
}

// MarshalJSON writes empty lists as [], because the contract refuses null.
func (g Graph) MarshalJSON() ([]byte, error) {
	type plain Graph
	g.Nodes = orEmpty(g.Nodes)
	g.Edges = orEmpty(g.Edges)
	g.Transitions = orEmpty(g.Transitions)
	return strictjson.Encode(plain(g))
}

// MarshalJSON writes empty maps as {}, because the contract refuses null.
func (n Node) MarshalJSON() ([]byte, error) {
	type plain Node
	n.Declared, n.Observed = orEmptyMap(n.Declared), orEmptyMap(n.Observed)
	return strictjson.Encode(plain(n))
}

// MarshalJSON writes an empty map as {}, because the contract refuses null.
func (e Edge) MarshalJSON() ([]byte, error) {
	type plain Edge
	e.Facts = orEmptyMap(e.Facts)
	return strictjson.Encode(plain(e))
}

func (n *Node) UnmarshalJSON(data []byte) (err error) {
	var declared, observed json.RawMessage
	if err = strictjson.Fields(data, strictjson.Field{Name: "id", Dest: &n.ID}, strictjson.Field{Name: "type", Dest: &n.Type}, strictjson.Field{Name: "declared", Dest: &declared}, strictjson.Field{Name: "observed", Dest: &observed}); err != nil {
		return err
	}
	if n.Declared, err = factMap(declared); err != nil {
		return fmt.Errorf("node %q: declared: %w", n.ID, err)
	}
	if n.Observed, err = factMap(observed); err != nil {
		return fmt.Errorf("node %q: observed: %w", n.ID, err)
	}
	return nil
}

func (e *Edge) UnmarshalJSON(data []byte) (err error) {
	var facts json.RawMessage
	if err = strictjson.Fields(data, strictjson.Field{Name: "id", Dest: &e.ID}, strictjson.Field{Name: "type", Dest: &e.Type}, strictjson.Field{Name: "from", Dest: &e.From}, strictjson.Field{Name: "to", Dest: &e.To}, strictjson.Field{Name: "facts", Dest: &facts}); err != nil {
		return err
	}
	if e.Facts, err = factMap(facts); err != nil {
		return fmt.Errorf("edge %q: %w", e.ID, err)
	}
	return nil
}

func (t *Transition) UnmarshalJSON(data []byte) error {
	return strictjson.Fields(data, strictjson.Field{Name: "id", Dest: &t.ID}, strictjson.Field{Name: "type", Dest: &t.Type}, strictjson.Field{Name: "precondition", Dest: &t.Precondition},
		strictjson.Field{Name: "postcondition", Dest: &t.Postcondition}, strictjson.Field{Name: "reversibility", Dest: &t.Reversibility})
}

// Validate checks the rules of the contract, and the three that a schema
// cannot express: unique IDs, edges that end at real nodes, and edge ends of a
// type the edge allows.
func (g *Graph) Validate() error {
	nodes := make(map[string]NodeType, len(g.Nodes))
	for _, n := range g.Nodes {
		if err := n.validate(); err != nil {
			return fmt.Errorf("node %q: %w", n.ID, err)
		}
		if _, dup := nodes[n.ID]; dup {
			return fmt.Errorf("node %q: %w: ID used twice", n.ID, ErrReference)
		}
		nodes[n.ID] = n.Type
	}

	edges := make(map[string]bool, len(g.Edges))
	for _, e := range g.Edges {
		if err := e.validate(nodes); err != nil {
			return fmt.Errorf("edge %q: %w", e.ID, err)
		}
		if edges[e.ID] {
			return fmt.Errorf("edge %q: %w: ID used twice", e.ID, ErrReference)
		}
		edges[e.ID] = true
	}

	transitions := make(map[string]bool, len(g.Transitions))
	for _, t := range g.Transitions {
		if err := t.validate(); err != nil {
			return fmt.Errorf("transition %q: %w", t.ID, err)
		}
		if transitions[t.ID] {
			return fmt.Errorf("transition %q: %w: ID used twice", t.ID, ErrReference)
		}
		transitions[t.ID] = true
	}
	return nil
}

func (n Node) validate() error {
	if n.ID == "" {
		return fmt.Errorf("%w: empty ID", ErrReference)
	}
	if !slices.Contains(NodeTypes(), n.Type) {
		return fmt.Errorf("%w: %q", ErrType, n.Type)
	}
	if n.Type == Material && len(n.Declared)+len(n.Observed) > 0 {
		return fmt.Errorf("%w: material is a reference only and carries no facts", ErrRule)
	}
	if err := validateFacts(n.Declared); err != nil {
		return fmt.Errorf("declared: %w", err)
	}
	if err := validateFacts(n.Observed); err != nil {
		return fmt.Errorf("observed: %w", err)
	}
	return nil
}

func (e Edge) validate(nodes map[string]NodeType) error {
	if e.ID == "" {
		return fmt.Errorf("%w: empty ID", ErrReference)
	}
	if !slices.Contains(EdgeTypes(), e.Type) {
		return fmt.Errorf("%w: %q", ErrType, e.Type)
	}
	from, to := ends(e.Type)
	if err := checkEnd("from", e.From, nodes, from); err != nil {
		return err
	}
	if err := checkEnd("to", e.To, nodes, to); err != nil {
		return err
	}
	if e.Type == Identity {
		for _, name := range IdentityFacts() {
			if _, ok := e.Facts[name]; !ok {
				return fmt.Errorf("%w: identity edge has no %q; if it is not known, say so with an unknown Fact", ErrRule, name)
			}
		}
		if len(e.Facts) != len(IdentityFacts()) {
			return fmt.Errorf("%w: identity edge carries only %v", ErrRule, IdentityFacts())
		}
	}
	return validateFacts(e.Facts)
}

func checkEnd(end, id string, nodes map[string]NodeType, allowed []NodeType) error {
	t, ok := nodes[id]
	if !ok {
		return fmt.Errorf("%w: %s %q is not a node", ErrReference, end, id)
	}
	if !slices.Contains(allowed, t) {
		return fmt.Errorf("%w: %s %q is a %s, want one of %v", ErrReference, end, id, t, allowed)
	}
	return nil
}

func (t Transition) validate() error {
	if t.ID == "" {
		return fmt.Errorf("%w: empty ID", ErrReference)
	}
	if !slices.Contains(TransitionTypes(), t.Type) {
		return fmt.Errorf("%w: %q", ErrType, t.Type)
	}
	if t.Precondition == "" || t.Postcondition == "" {
		return fmt.Errorf("%w: a precondition and a postcondition are required", ErrRule)
	}
	if !slices.Contains(classes(t.Type), t.Reversibility) {
		return fmt.Errorf("%w: %s cannot be %q", ErrRule, t.Type, t.Reversibility)
	}
	return nil
}

func validateFacts(facts map[string]Fact) error {
	for name, f := range facts {
		if err := f.validate(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func orEmptyMap(m map[string]Fact) map[string]Fact {
	if m == nil {
		return map[string]Fact{}
	}
	return m
}

// factMap reads a map of Facts. Without it, the decoder would turn a null
// entry into an empty Fact and lose the reason for refusing it.
func factMap(data json.RawMessage) (map[string]Fact, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		return nil, fmt.Errorf("%w: want a map of Facts", ErrShape)
	}
	facts := make(map[string]Fact, len(raw))
	for name, r := range raw {
		var f Fact
		if err := f.UnmarshalJSON(r); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		facts[name] = f
	}
	return facts, nil
}
