// Package record defines the one record that every comparison and operation
// emits, and the key that other systems match on. Building a record sends
// nothing anywhere. Its JSON form is in contracts/record.schema.json.
package record

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/strictjson"
)

// ErrRecord means that the fields of a record contradict each other.
var ErrRecord = errors.New("inconsistent record")

type Outcome string

const (
	Converged    Outcome = "converged"
	Diverged     Outcome = "diverged"
	Failed       Outcome = "failed" // an operation was tried and did not finish
	Unverifiable Outcome = "unverifiable"
)

// Classification is set by P2-F09, and is nil until then.
type Classification string

// Classifications returns every permitted class.
func Classifications() []Classification {
	return []Classification{"unverifiable", "in_flight", "identity_gap", "operator_bug", "drift"}
}

// Difference is one field on which two sides disagree, or could not be
// compared.
type Difference struct {
	Field    string     `json:"field"`
	Side     Side       `json:"side"`
	Declared graph.Fact `json:"declared"`
	Observed graph.Fact `json:"observed"`
}

// Record is one observation. Make one with New, which works out the outcome,
// the key and the hash.
type Record struct {
	Resource       Resource
	Generation     graph.Fact
	OperationID    graph.Fact // unknown unless the caller started the operation
	Difference     *Difference
	Outcome        Outcome
	Key            *string // nil when there is no difference
	StateHash      *string // nil when there is no difference
	Classification *Classification
	ObservedAt     time.Time
}

// New builds a record. The outcome follows from the difference, so a value
// that could not be read can never be reported as converged: with no
// difference it is converged, with an unknown on either side it is
// unverifiable, and otherwise it is diverged.
func New(r Resource, generation, operationID graph.Fact, d *Difference, at time.Time) (Record, error) {
	rec := Record{Resource: r, Generation: generation, OperationID: operationID, Outcome: outcomeOf(d), ObservedAt: at.UTC()}
	if d != nil {
		copied := *d
		rec.Difference = &copied
		key, hash, err := identify(r, copied)
		if err != nil {
			return Record{}, err
		}
		rec.Key, rec.StateHash = &key, &hash
	}
	if err := rec.Validate(); err != nil {
		return Record{}, err
	}
	return rec, nil
}

func outcomeOf(d *Difference) Outcome {
	switch {
	case d == nil:
		return Converged
	case !d.Declared.IsKnown() || !d.Observed.IsKnown():
		return Unverifiable
	default:
		return Diverged
	}
}

// identify returns the key and the state hash. The hash covers the declared
// and observed Facts and nothing else.
func identify(r Resource, d Difference) (key, hash string, err error) {
	facts, err := strictjson.Encode([]graph.Fact{d.Declared, d.Observed})
	if err != nil {
		return "", "", err
	}
	key = join(r.Engine, r.Kind, r.Namespace, r.Name, d.Field, string(d.Side))
	return key, fmt.Sprintf("sha256:%x", sha256.Sum256(facts)), nil
}

// Validate checks the rules of the contract, and those a schema cannot express.
func (r Record) Validate() error {
	if err := r.Resource.validate(); err != nil {
		return err
	}
	for name, f := range map[string]graph.Fact{"generation": r.Generation, "operation_id": r.OperationID} {
		if _, err := f.MarshalJSON(); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if r.ObservedAt.IsZero() || r.ObservedAt.Location() != time.UTC {
		return fmt.Errorf("%w: observed_at must be a time in UTC", ErrRecord)
	}
	if r.Classification != nil && !slices.Contains(Classifications(), *r.Classification) {
		return fmt.Errorf("%w: classification %q", ErrRecord, *r.Classification)
	}
	if r.Outcome != Failed && r.Outcome != outcomeOf(r.Difference) {
		return fmt.Errorf("%w: outcome is %q, but the difference says %q", ErrRecord, r.Outcome, outcomeOf(r.Difference))
	}

	if r.Difference == nil {
		if r.Key != nil || r.StateHash != nil {
			return fmt.Errorf("%w: a key or a hash without a difference", ErrRecord)
		}
		return nil
	}
	d := *r.Difference
	if d.Field == "" {
		return fmt.Errorf("%w: empty field", ErrKey)
	}
	if err := d.Side.validate(); err != nil {
		return err
	}
	key, hash, err := identify(r.Resource, d)
	if err != nil {
		return err
	}
	if r.Key == nil || *r.Key != key || r.StateHash == nil || *r.StateHash != hash {
		return fmt.Errorf("%w: key or state_hash does not match the other fields", ErrRecord)
	}
	if r.Outcome == Diverged && sameValue(d.Declared, d.Observed) {
		return fmt.Errorf("%w: diverged, but both sides have the same value", ErrRecord)
	}
	return nil
}

func sameValue(a, b graph.Fact) bool {
	x, _ := a.Value()
	y, _ := b.Value()
	xs, errX := strictjson.Encode(x)
	ys, errY := strictjson.Encode(y)
	return errX == nil && errY == nil && bytes.Equal(xs, ys)
}

// MarshalJSON writes the form in contracts/record.schema.json.
func (r Record) MarshalJSON() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return strictjson.Encode(struct {
		Engine         string          `json:"engine"`
		Kind           string          `json:"kind"`
		Namespace      string          `json:"namespace"`
		Name           string          `json:"name"`
		Generation     graph.Fact      `json:"generation"`
		OperationID    graph.Fact      `json:"operation_id"`
		Difference     *Difference     `json:"difference"`
		Outcome        Outcome         `json:"outcome"`
		Key            *string         `json:"key"`
		StateHash      *string         `json:"state_hash"`
		Classification *Classification `json:"classification"`
		ObservedAt     time.Time       `json:"observed_at"`
	}{r.Resource.Engine, r.Resource.Kind, r.Resource.Namespace, r.Resource.Name, r.Generation, r.OperationID,
		r.Difference, r.Outcome, r.Key, r.StateHash, r.Classification, r.ObservedAt})
}

// UnmarshalJSON reads a record, and refuses one whose key or hash does not
// match its contents.
func (r *Record) UnmarshalJSON(data []byte) error {
	var got Record
	var difference, key, hash, class json.RawMessage // these may be null
	err := strictjson.Fields(data,
		strictjson.Field{Name: "engine", Dest: &got.Resource.Engine},
		strictjson.Field{Name: "kind", Dest: &got.Resource.Kind},
		strictjson.Field{Name: "namespace", Dest: &got.Resource.Namespace},
		strictjson.Field{Name: "name", Dest: &got.Resource.Name},
		strictjson.Field{Name: "generation", Dest: &got.Generation},
		strictjson.Field{Name: "operation_id", Dest: &got.OperationID},
		strictjson.Field{Name: "difference", Dest: &difference},
		strictjson.Field{Name: "outcome", Dest: &got.Outcome},
		strictjson.Field{Name: "key", Dest: &key},
		strictjson.Field{Name: "state_hash", Dest: &hash},
		strictjson.Field{Name: "classification", Dest: &class},
		strictjson.Field{Name: "observed_at", Dest: &got.ObservedAt},
	)
	if err != nil {
		return err
	}
	for name, f := range map[string]struct {
		raw  json.RawMessage
		dest any
	}{
		"difference":     {difference, &got.Difference},
		"key":            {key, &got.Key},
		"state_hash":     {hash, &got.StateHash},
		"classification": {class, &got.Classification},
	} {
		if err := json.Unmarshal(f.raw, f.dest); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if err := got.Validate(); err != nil {
		return err
	}
	*r = got
	return nil
}

// UnmarshalJSON reads a difference with exactly its four fields.
func (d *Difference) UnmarshalJSON(data []byte) error {
	return strictjson.Fields(data,
		strictjson.Field{Name: "field", Dest: &d.Field},
		strictjson.Field{Name: "side", Dest: &d.Side},
		strictjson.Field{Name: "declared", Dest: &d.Declared},
		strictjson.Field{Name: "observed", Dest: &d.Observed},
	)
}
