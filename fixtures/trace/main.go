// Command trace appends one trace to a file, as one line of OTLP JSON. It stands
// in for an application. Like an OpenTelemetry SDK, it takes its resource
// attributes from OTEL_RESOURCE_ATTRIBUTES and knows nothing about the platform.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: trace <file>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "trace:", err)
		os.Exit(1)
	}
}

func run(path string) error {
	attributes := []map[string]any{}
	add := func(k, v string) {
		attributes = append(attributes, map[string]any{"key": k, "value": map[string]string{"stringValue": v}})
	}
	add("service.name", "fixture-trace")
	for _, pair := range strings.Split(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"), ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok {
			continue
		}
		v, err := url.PathUnescape(v) // the specification percent-encodes values
		if err != nil {
			return err
		}
		add(k, v)
	}

	id := func(n int) string { b := make([]byte, n); _, _ = rand.Read(b); return hex.EncodeToString(b) }
	now := fmt.Sprint(time.Now().UnixNano())
	b, err := json.Marshal(map[string]any{"resourceSpans": []any{map[string]any{
		"resource": map[string]any{"attributes": attributes},
		"scopeSpans": []any{map[string]any{"scope": map[string]any{"name": "fixture"}, "spans": []any{map[string]any{
			"traceId": id(16), "spanId": id(8), "name": "send", "kind": 4, "startTimeUnixNano": now, "endTimeUnixNano": now,
		}}}},
	}}})
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
