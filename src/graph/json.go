package graph

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// field is one expected key of a JSON object, and where to put its value.
type field struct {
	name string
	dest any
}

// fields reads a JSON object that must have exactly the given keys. The
// standard decoder accepts a missing key, a null and a key in the wrong case,
// and any of those would turn a gap in the input into a default.
func fields(data []byte, want ...field) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("%w: %w", ErrShape, err)
	}
	for _, f := range want {
		raw, ok := m[f.name]
		if !ok {
			return fmt.Errorf("%w: %q is missing", ErrShape, f.name)
		}
		delete(m, f.name)
		// A Fact's value reports its own null, as a bare value.
		if _, isRaw := f.dest.(*json.RawMessage); !isRaw && string(raw) == "null" {
			return fmt.Errorf("%w: %q is null", ErrShape, f.name)
		}
		if err := json.Unmarshal(raw, f.dest); err != nil {
			return fmt.Errorf("%s: %w", f.name, err)
		}
	}
	for name := range m {
		return fmt.Errorf("%w: %q is not expected", ErrShape, name)
	}
	return nil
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

// canonical gives a value one JSON form: map keys sorted, numbers as written.
func canonical(value any) (json.RawMessage, error) {
	raw, err := encode(value)
	if err != nil {
		return nil, err
	}
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	return encode(v)
}

// decode reads exactly one JSON value, keeping numbers as written.
func decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: more than one JSON value", ErrShape)
	}
	return v, nil
}

// encode is json.Marshal without the escaping of <, > and &.
func encode(v any) ([]byte, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}
