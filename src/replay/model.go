// Package replay runs a sequence of operations and faults against a disposable
// cluster, and saves a run so that it can be repeated.
//
// The package decides what to do and judges the result. It reaches the cluster
// only through the Cluster interface. There is no implementation of that for a
// real cluster yet: see design/operations.md.
package replay

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strconv"

	"github.com/MannanSaood/voight/src/contract"
)

// ErrInput means that a sequence or a list of faults contradicts itself.
var ErrInput = errors.New("invalid input")

type Operation struct {
	ID            string         `json:"id"`
	Type          string         `json:"type"`
	Target        Target         `json:"target"`
	Arguments     map[string]any `json:"arguments"`
	Precondition  string         `json:"precondition"`
	Postcondition string         `json:"postcondition"`
}

type Target struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

type Sequence struct {
	MaxWaitSeconds int64       `json:"max_wait_seconds"` // used where a bound is unknown
	Operations     []Operation `json:"operations"`
}

type Fault struct {
	ID              string         `json:"id"`
	Type            string         `json:"type"`
	At              At             `json:"at"`
	DurationSeconds int64          `json:"duration_seconds"`
	Arguments       map[string]any `json:"arguments"`
}

type At struct {
	Operation string `json:"operation"`
	When      string `json:"when"` // before, during or after
}

func ReadSequence(data []byte) (Sequence, error) {
	var s Sequence
	if err := contract.Decode("sequence.schema.json", data, &s); err != nil {
		return s, err
	}
	return s, s.validate()
}

func (s Sequence) validate() error {
	seen := map[string]bool{}
	for _, op := range s.Operations {
		if seen[op.ID] {
			return fmt.Errorf("%w: two operations have the ID %q", ErrInput, op.ID)
		}
		seen[op.ID] = true
		r, ok := rules[op.Type]
		if !ok {
			return fmt.Errorf("%w: operation type %q", ErrInput, op.Type)
		}
		if op.Target.Kind != r.kind {
			return fmt.Errorf("%w: operation %s: %s needs a target of kind %s", ErrInput, op.ID, op.Type, r.kind)
		}
		for _, name := range r.arguments {
			if op.Arguments[name] == nil {
				return fmt.Errorf("%w: operation %s: %s needs the argument %q", ErrInput, op.ID, op.Type, name)
			}
		}
		for name := range op.Arguments {
			if !slices.Contains(r.arguments, name) {
				return fmt.Errorf("%w: operation %s: %s has no argument %q", ErrInput, op.ID, op.Type, name)
			}
		}
	}
	return nil
}

// ReadFaults reads a JSON list of faults for a sequence.
func ReadFaults(data []byte, s Sequence) ([]Fault, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	faults := []Fault{}
	for _, r := range raw {
		var f Fault
		if err := contract.Decode("fault.schema.json", r, &f); err != nil {
			return nil, err
		}
		faults = append(faults, f)
	}
	return faults, validateFaults(faults, s)
}

func validateFaults(faults []Fault, s Sequence) error {
	seen := map[string]bool{}
	for _, f := range faults {
		if seen[f.ID] {
			return fmt.Errorf("%w: two faults have the ID %q", ErrInput, f.ID)
		}
		seen[f.ID] = true
		if !slices.ContainsFunc(s.Operations, func(op Operation) bool { return op.ID == f.At.Operation }) {
			return fmt.Errorf("%w: fault %s is tied to %q, which is not an operation", ErrInput, f.ID, f.At.Operation)
		}
	}
	return nil
}

// Choose picks a target for a fault. The choice depends on the run seed, the
// fault's ID and the names, and not on the order in which the names arrive.
func Choose(runSeed int64, faultID string, names []string) (string, bool) {
	if len(names) == 0 {
		return "", false
	}
	sorted := slices.Sorted(slices.Values(names))
	h := fnv.New64a()
	h.Write([]byte(faultID))
	return sorted[rand.New(rand.NewPCG(uint64(runSeed), h.Sum64())).IntN(len(sorted))], true
}

func integer(v any) (int64, bool) {
	n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
	return n, err == nil
}
