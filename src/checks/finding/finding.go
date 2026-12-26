// Package finding is what every check returns, and the helpers they share for
// building one.
package finding

import (
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Engine is the engine part of every key that these checks write.
const Engine = "strimzi"

// Finding is a record, with the facts that led to it. The evidence is for a
// reader. It takes no part in the key or the hash.
type Finding struct {
	Record   record.Record
	Evidence []string
}

// List collects the findings of one check. After an error it does nothing, and
// Done returns the error.
type List struct {
	snap  *snapshot.Snapshot
	found []Finding
	err   error
}

func New(s *snapshot.Snapshot) *List { return &List{snap: s} }

func (l *List) Done() ([]Finding, error) {
	if l.err != nil {
		return nil, l.err
	}
	return l.found, nil
}

// Add records one difference on a resource. Generation is nil for something
// that no resource declares.
func (l *List) Add(kind, name string, generation *graph.Fact, field string, side record.Side, declared, observed graph.Fact, evidence ...string) {
	if l.err != nil {
		return
	}
	if generation == nil {
		g := Unknown(graph.NotDeclarable, "generation")
		generation = &g
	}
	r, err := record.New(
		record.Resource{Engine: Engine, Kind: kind, Namespace: l.snap.Cluster.Namespace, Name: name},
		*generation, Unknown(graph.NoEngineSignal, "operation"),
		&record.Difference{Field: field, Side: side, Declared: declared, Observed: observed}, l.snap.Cluster.TakenAt)
	if err != nil {
		l.err = err
		return
	}
	l.found = append(l.found, Finding{Record: r, Evidence: evidence})
}

// Undeclared names something that no resource declares.
func (l *List) Undeclared(entity string) string {
	name, err := record.UndeclaredName(l.snap.Cluster.Name, entity)
	if err != nil && l.err == nil {
		l.err = err
	}
	return name
}

// Known wraps a value that is always valid. It panics on one that is not, which
// is a mistake in the caller and not in the cluster.
func Known(v any, source string) graph.Fact {
	f, err := graph.Known(v, source)
	if err != nil {
		panic(err)
	}
	return f
}

// Unknown is the same for an unknown Fact.
func Unknown(reason graph.Reason, missing string) graph.Fact {
	f, err := graph.Unknown(reason, missing)
	if err != nil {
		panic(err)
	}
	return f
}

// Absent is a known absence.
func Absent(source string) graph.Fact { return Known("absent", source) }
