// Package join finds the traces that belong to a record. It compares one
// resource attribute and nothing else.
package join

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"

	"github.com/MannanSaood/voight/src/record"
)

// ErrTraces means that the input is not OTLP JSON, with one object on each line.
var ErrTraces = errors.New("bad trace file")

const maxLine = 16 << 20

// Result has the IDs of the matching traces, sorted. NoKey counts the traces in
// which no resource carries the attribute.
type Result struct {
	Traces []string `json:"traces"`
	NoKey  int      `json:"no_key"`
}

type line struct {
	ResourceSpans []struct {
		Resource struct {
			Attributes []struct {
				Key   string `json:"key"`
				Value struct {
					StringValue *string `json:"stringValue"`
				} `json:"value"`
			} `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Spans []struct {
				TraceID string `json:"traceId"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

// Match returns the traces whose resource has the key of the record's resource.
func Match(r record.Record, traces io.Reader) (Result, error) {
	want := r.Resource.Key()
	hasKey := map[string]bool{} // by trace: does any of its resources carry a key?
	matched := map[string]bool{}

	lines := bufio.NewScanner(traces)
	lines.Buffer(nil, maxLine)
	for n := 1; lines.Scan(); n++ {
		if len(lines.Bytes()) == 0 {
			continue
		}
		var l line
		if err := json.Unmarshal(lines.Bytes(), &l); err != nil {
			return Result{}, fmt.Errorf("%w: line %d: %w", ErrTraces, n, err)
		}
		for _, rs := range l.ResourceSpans {
			key := ""
			for _, a := range rs.Resource.Attributes {
				if a.Key == record.AttributeName && a.Value.StringValue != nil {
					key = *a.Value.StringValue
				}
			}
			for _, ss := range rs.ScopeSpans {
				for _, span := range ss.Spans {
					hasKey[span.TraceID] = hasKey[span.TraceID] || key != ""
					if key == want {
						matched[span.TraceID] = true
					}
				}
			}
		}
	}
	if err := lines.Err(); err != nil {
		return Result{}, fmt.Errorf("%w: %w", ErrTraces, err)
	}
	out := Result{Traces: slices.Sorted(maps.Keys(matched))}
	for _, has := range hasKey {
		if !has {
			out.NoKey++
		}
	}
	return out, nil
}
