package graph

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/MannanSaood/voight/src/strictjson"
)

// The ways a graph or a Fact can be invalid. Test for them with errors.Is.
var (
	ErrShape     = strictjson.ErrShape
	ErrBareValue = errors.New("value is not wrapped in a Fact")
	ErrReason    = errors.New("unknown Fact has no listed reason")
	ErrMissing   = errors.New("unknown Fact does not say what is missing")
	ErrSource    = errors.New("known Fact has no source")
	ErrType      = errors.New("type is not in design/graph-schema.md")
	ErrReference = errors.New("bad ID or edge end")
	ErrRule      = errors.New("breaks a rule of its type")
)

// Reason says why a value is unknown. The list is frozen in
// contracts/fact.schema.json.
type Reason string

const (
	Permission         Reason = "permission"
	Unreachable        Reason = "unreachable"
	NoEngineSignal     Reason = "no_engine_signal"
	NotDeclarable      Reason = "not_declarable"
	SecretNotRead      Reason = "secret_not_read"
	UnsupportedVersion Reason = "unsupported_version"
	StatusBehind       Reason = "status_behind"
	NoHistory          Reason = "no_history"
	NotProbed          Reason = "not_probed"
)

// Reasons returns every permitted reason.
func Reasons() []Reason {
	return []Reason{Permission, Unreachable, NoEngineSignal, NotDeclarable, SecretNotRead,
		UnsupportedVersion, StatusBehind, NoHistory, NotProbed}
}

// Fact is a value that is either known, with its source, or unknown, with a
// reason. Its fields are private, so the only ways to make one are Known,
// Unknown and reading JSON. The zero Fact is invalid and cannot be written.
type Fact struct {
	value   json.RawMessage // set only when known
	source  string
	reason  Reason
	missing string
}

// Known wraps a value and where it was read. The value must have a JSON form
// and must not be null: write "absent" for something known not to exist.
func Known(value any, source string) (Fact, error) {
	raw, err := strictjson.Canonical(value)
	if err != nil {
		return Fact{}, err
	}
	f := Fact{value: raw, source: source}
	return f, f.validate()
}

// Unknown records why a value could not be had, and a short name for it.
func Unknown(reason Reason, missing string) (Fact, error) {
	f := Fact{reason: reason, missing: missing}
	return f, f.validate()
}

// IsKnown reports whether the Fact holds a value.
func (f Fact) IsKnown() bool { return f.value != nil }

// Value returns the value, and false if it is unknown. Numbers are json.Number,
// so a large one keeps every digit. The caller gets its own copy.
func (f Fact) Value() (any, bool) {
	if !f.IsKnown() {
		return nil, false
	}
	v, err := strictjson.Decode(f.value)
	return v, err == nil
}

// Source says where a known value was read. It is empty for an unknown.
func (f Fact) Source() string { return f.source }

// Reason says why the value is unknown. It is empty for a known value.
func (f Fact) Reason() Reason { return f.reason }

// Missing names what an unknown Fact lacks. It is empty for a known value.
func (f Fact) Missing() string { return f.missing }

func (f Fact) validate() error {
	if f.IsKnown() {
		if bytes.Equal(f.value, []byte("null")) {
			return fmt.Errorf("%w: null", ErrBareValue)
		}
		if f.source == "" {
			return ErrSource
		}
		return nil
	}
	if !slices.Contains(Reasons(), f.reason) {
		return fmt.Errorf("%w: %q", ErrReason, f.reason)
	}
	if f.missing == "" {
		return ErrMissing
	}
	return nil
}

// MarshalJSON writes the form in contracts/fact.schema.json.
func (f Fact) MarshalJSON() ([]byte, error) {
	if err := f.validate(); err != nil {
		return nil, err
	}
	if f.IsKnown() {
		return strictjson.Encode(struct {
			State  string          `json:"state"`
			Value  json.RawMessage `json:"value"`
			Source string          `json:"source"`
		}{"known", f.value, f.source})
	}
	return strictjson.Encode(struct {
		State   string `json:"state"`
		Reason  Reason `json:"reason"`
		Missing string `json:"missing"`
	}{"unknown", f.reason, f.missing})
}

// UnmarshalJSON reads a Fact, and refuses a bare value or an incomplete Fact.
func (f *Fact) UnmarshalJSON(data []byte) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil || m == nil {
		return fmt.Errorf("%w: %s", ErrBareValue, data)
	}
	raw, ok := m["state"]
	if !ok {
		return fmt.Errorf("%w: an object with no state", ErrBareValue)
	}
	var state string
	if err := json.Unmarshal(raw, &state); err != nil {
		return fmt.Errorf("%w: state: %w", ErrShape, err)
	}

	var got Fact
	switch state {
	case "known":
		var value json.RawMessage
		if err := strictjson.Fields(data, strictjson.Field{Name: "state", Dest: &state}, strictjson.Field{Name: "value", Dest: &value}, strictjson.Field{Name: "source", Dest: &got.source}); err != nil {
			return err
		}
		v, err := strictjson.Decode(value)
		if err != nil {
			return err
		}
		if got.value, err = strictjson.Canonical(v); err != nil {
			return err
		}
	case "unknown":
		if err := strictjson.Fields(data, strictjson.Field{Name: "state", Dest: &state}, strictjson.Field{Name: "reason", Dest: &got.reason}, strictjson.Field{Name: "missing", Dest: &got.missing}); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: state is %q", ErrShape, state)
	}
	if err := got.validate(); err != nil {
		return err
	}
	*f = got
	return nil
}
