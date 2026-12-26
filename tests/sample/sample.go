// Package sample makes the saved output of an adapter from what it read,
// and spoils it for tests.
package sample

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/MannanSaood/voight/contracts"
	"github.com/MannanSaood/voight/src/adapters/second"
	"github.com/MannanSaood/voight/src/adapters/strimzi"
	"github.com/MannanSaood/voight/src/conformance"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
)

func Output(t *testing.T, s *snapshot.Snapshot) conformance.Input {
	t.Helper()
	g, err := strimzi.Graph(s)
	if err != nil {
		t.Fatal(err)
	}
	r, err := report.Build(s, report.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return save(t, g, r)
}

// Second is Output for the second engine.
func Second(t *testing.T, s *second.State) conformance.Input {
	t.Helper()
	g, err := s.Graph()
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Report(report.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return save(t, g, r)
}

func save(t *testing.T, g *graph.Graph, r *report.Report) conformance.Input {
	t.Helper()
	var saved bytes.Buffer
	if err := g.Write(&saved); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return conformance.Input{Graph: saved.Bytes(), Report: b, Contracts: contracts.Files}
}

func change(t *testing.T, doc []byte, f func(map[string]any)) []byte {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(doc))
	d.UseNumber()
	var v map[string]any
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	f(v)
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Edit changes the observed facts of the first node.
func Edit(t *testing.T, doc []byte, f func(facts map[string]any)) []byte {
	return change(t, doc, func(v map[string]any) { f(v["nodes"].([]any)[0].(map[string]any)["observed"].(map[string]any)) })
}

// CopySide gives the first divergence two sides from one source.
func CopySide(t *testing.T, doc []byte) []byte {
	return change(t, doc, func(v map[string]any) {
		d := v["divergences"].([]any)[0].(map[string]any)["difference"].(map[string]any)
		d["declared"].(map[string]any)["source"] = d["observed"].(map[string]any)["source"]
	})
}

// Repeat lists the first divergence twice.
func Repeat(t *testing.T, doc []byte) []byte {
	return change(t, doc, func(v map[string]any) {
		d := v["divergences"].([]any)
		v["divergences"] = append(d, d[0])
	})
}
