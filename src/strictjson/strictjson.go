// Package strictjson reads JSON without filling gaps. The standard decoder
// accepts a missing key, a null and a key in the wrong case, and any of those
// would turn a gap in the input into a default.
package strictjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// ErrShape means that a JSON object does not have exactly the expected fields.
var ErrShape = errors.New("wrong set of fields")

// Field is one expected key of a JSON object, and where to put its value.
type Field struct {
	Name string
	Dest any
}

// Fields reads a JSON object that must have exactly the given keys. A null is
// refused, unless the destination is a json.RawMessage.
func Fields(data []byte, want ...Field) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("%w: %w", ErrShape, err)
	}
	for _, f := range want {
		raw, ok := m[f.Name]
		if !ok {
			return fmt.Errorf("%w: %q is missing", ErrShape, f.Name)
		}
		delete(m, f.Name)
		if _, isRaw := f.Dest.(*json.RawMessage); !isRaw && string(raw) == "null" {
			return fmt.Errorf("%w: %q is null", ErrShape, f.Name)
		}
		if err := json.Unmarshal(raw, f.Dest); err != nil {
			return fmt.Errorf("%s: %w", f.Name, err)
		}
	}
	for name := range m {
		return fmt.Errorf("%w: %q is not expected", ErrShape, name)
	}
	return nil
}

// Canonical gives a value one JSON form: map keys sorted, numbers as written.
func Canonical(value any) (json.RawMessage, error) {
	raw, err := Encode(value)
	if err != nil {
		return nil, err
	}
	v, err := Decode(raw)
	if err != nil {
		return nil, err
	}
	return Encode(v)
}

// Decode reads exactly one JSON value, keeping numbers as written.
func Decode(raw []byte) (any, error) {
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

// Encode is json.Marshal without the escaping of <, > and &.
func Encode(v any) ([]byte, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(b.Bytes(), "\n"), nil
}
