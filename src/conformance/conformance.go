// Package conformance checks the saved output of an adapter against one set of
// rules, so that two engines can be compared.
package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
)

const (
	Pass    = "pass"
	Fail    = "fail"
	Unknown = "unknown"
)

type Result struct {
	Rule   string `json:"rule"`
	Result string `json:"result"`
	Why    string `json:"why"`
}

// Input is what one adapter produced, as saved.
type Input struct {
	Graph, Report []byte
	Contracts     fs.FS
	// ReadBy names the two people who read the table of meanings.
	ReadBy []string
}

// MaxText is the longest text that counts as one value. A longer one, one with
// line breaks, or one that holds JSON, is data that did not fit.
const MaxText = 256

// Check returns a result for every rule.
func Check(in Input) []Result {
	var out []Result
	add := func(rule string, faults []string) {
		r := Result{Rule: rule, Result: Pass}
		if len(faults) > 0 {
			r.Result, r.Why = Fail, fmt.Sprintf("%d faults, the first: %s", len(faults), faults[0])
		}
		out = append(out, r)
	}
	g, errG := object(in.Graph)
	r, errR := object(in.Report)
	if errG != nil || errR != nil {
		bad := fmt.Sprintf("the saved output could not be read: %v %v", errG, errR)
		for _, rule := range Rules() {
			out = append(out, Result{rule, Fail, bad})
		}
		return out
	}
	add("types-known", types(g))
	add("facts-wrapped", wrapped(g))
	meaning := Result{"meaning-kept", Unknown, "two people must read the table of meanings"}
	if names := slices.Compact(slices.Sorted(slices.Values(in.ReadBy))); len(names) >= 2 && !slices.Contains(names, "") {
		meaning = Result{"meaning-kept", Pass, "read by " + strings.Join(names, " and ")}
	}
	out = append(out, meaning)
	add("key-stable", keys(r))
	add("declared-and-observed-separate", separate(g, r))
	add("unknowns-have-reasons", unknowns(g, r))
	add("no-free-text-facts", freeText(g, r))
	add("contracts-unchanged", contracts(in.Contracts))
	return out
}

func Rules() []string {
	return []string{"types-known", "facts-wrapped", "meaning-kept", "key-stable", "declared-and-observed-separate", "unknowns-have-reasons", "no-free-text-facts", "contracts-unchanged"}
}

// Conforms is true only if every rule passed. An unknown one is not a pass.
func Conforms(results []Result) bool {
	return len(results) == len(Rules()) && !slices.ContainsFunc(results, func(r Result) bool { return r.Result != Pass })
}

func object(b []byte) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v map[string]any
	return v, d.Decode(&v)
}

func list(v any) []map[string]any {
	var out []map[string]any
	items, _ := v.([]any)
	for _, x := range items {
		m, _ := x.(map[string]any)
		out = append(out, m)
	}
	return out
}

func types(g map[string]any) []string {
	var bad []string
	for _, n := range list(g["nodes"]) {
		if t, _ := n["type"].(string); !slices.Contains(graph.NodeTypes(), graph.NodeType(t)) {
			bad = append(bad, fmt.Sprintf("node type %q", t))
		}
	}
	for _, e := range list(g["edges"]) {
		if t, _ := e["type"].(string); !slices.Contains(graph.EdgeTypes(), graph.EdgeType(t)) {
			bad = append(bad, fmt.Sprintf("edge type %q", t))
		}
	}
	return bad
}

// facts calls f with every value that must be a Fact, and where it is.
func facts(g map[string]any, f func(where string, v any)) {
	each := func(owner map[string]any, field string) {
		m, _ := owner[field].(map[string]any)
		for name, v := range m {
			f(fmt.Sprintf("%v %s.%s", owner["id"], field, name), v)
		}
	}
	for _, n := range list(g["nodes"]) {
		each(n, "declared")
		each(n, "observed")
	}
	for _, e := range list(g["edges"]) {
		each(e, "facts")
	}
}

func inReport(r map[string]any, f func(where string, v any)) {
	for _, x := range records(r) {
		d, _ := x["difference"].(map[string]any)
		for _, side := range []string{"declared", "observed"} {
			f(fmt.Sprintf("%v %s", x["key"], side), d[side])
		}
		f(fmt.Sprintf("%v generation", x["key"]), x["generation"])
	}
}

func records(r map[string]any) []map[string]any {
	return append(list(r["divergences"]), list(r["unverifiable"])...)
}

func state(v any) (map[string]any, string) {
	m, _ := v.(map[string]any)
	s, _ := m["state"].(string)
	return m, s
}

func wrapped(g map[string]any) []string {
	var bad []string
	facts(g, func(where string, v any) {
		m, s := state(v)
		source, _ := m["source"].(string)
		if s != "unknown" && (s != "known" || m["value"] == nil || source == "") {
			bad = append(bad, where)
		}
	})
	slices.Sort(bad)
	return bad
}

// keys checks that each key follows from the record itself, and is used once.
func keys(r map[string]any) []string {
	var bad []string
	seen := map[string]bool{}
	for _, x := range records(r) {
		key, _ := x["key"].(string)
		d, _ := x["difference"].(map[string]any)
		parts, err := record.ParseKey(key)
		want := []any{x["engine"], x["kind"], x["namespace"], x["name"], d["field"], d["side"]}
		same := err == nil && len(parts) == len(want)
		for i := 0; same && i < len(want); i++ {
			same = want[i] == any(parts[i])
		}
		if !same || seen[key] {
			bad = append(bad, fmt.Sprintf("key %q", key))
		}
		seen[key] = true
	}
	return bad
}

// separate checks that the two sides were read in different ways. If one was
// copied from the other, a difference could never show.
func separate(g, r map[string]any) []string {
	var bad []string
	source := func(v any) string { m, _ := state(v); s, _ := m["source"].(string); return s }
	for _, x := range list(r["divergences"]) {
		d, _ := x["difference"].(map[string]any)
		if a, b := source(d["declared"]), source(d["observed"]); a == "" || a == b {
			bad = append(bad, fmt.Sprintf("%v: both sides come from %q", x["key"], a))
		}
	}
	for _, n := range list(g["nodes"]) {
		declared, _ := n["declared"].(map[string]any)
		observed, _ := n["observed"].(map[string]any)
		for name := range declared {
			if a := source(declared[name]); a != "" && a == source(observed[name]) {
				bad = append(bad, fmt.Sprintf("%v %s: both sides come from %q", n["id"], name, a))
			}
		}
	}
	slices.Sort(bad)
	return bad
}

func unknowns(g, r map[string]any) []string {
	var bad []string
	check := func(where string, v any) {
		m, s := state(v)
		reason, _ := m["reason"].(string)
		missing, _ := m["missing"].(string)
		if s == "unknown" && (!slices.Contains(graph.Reasons(), graph.Reason(reason)) || missing == "") {
			bad = append(bad, where)
		}
	}
	facts(g, check)
	inReport(r, check)
	slices.Sort(bad)
	return bad
}

func freeText(g, r map[string]any) []string {
	var bad []string
	check := func(where string, v any) {
		m, _ := state(v)
		s, isText := m["value"].(string)
		if t := strings.TrimSpace(s); isText && (len(s) > MaxText || strings.ContainsAny(s, "\r\n") || (strings.HasPrefix(t, "{") || strings.HasPrefix(t, "[")) && json.Valid([]byte(t))) {
			bad = append(bad, where)
		}
	}
	facts(g, check)
	inReport(r, check)
	slices.Sort(bad)
	return bad
}

// Frozen holds the hash of each contract that no adapter may change.
var Frozen = map[string]string{
	"fact.schema.json":   "bc4138b996c70a8725a56e12bbf95ddc9e65a88a56017fc495d4ff2980f58e4c",
	"graph.schema.json":  "3a080c212b088f0812e5f74f589686cabcf3056658e8e3d0efb82dcb36c3cbc8",
	"record.schema.json": "830b4712b413594d907e08b811849f2bb1377e8c6f5b4419598c59577630e60e",
	"report.schema.json": "1fcc6aacebd2f23a3648de745789fa0698ff76cdb20e3b6982eb3ae8856f2d84",
}

func contracts(files fs.FS) []string {
	var bad []string
	for name, want := range Frozen {
		b, err := fs.ReadFile(files, name)
		if err != nil {
			bad = append(bad, err.Error())
			continue
		}
		// Git may write another line ending on Windows.
		sum := sha256.Sum256(bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n")))
		if hex.EncodeToString(sum[:]) != want {
			bad = append(bad, name+" has changed")
		}
	}
	slices.Sort(bad)
	return bad
}

// Overlap lists the node and edge types that both graphs use, and those that
// only one does. A type whose facts are all unknown does not count as used.
func Overlap(a, b *graph.Graph) (both, onlyA, onlyB []string) {
	x, y := used(a), used(b)
	for t := range x {
		if y[t] {
			both = append(both, t)
		} else {
			onlyA = append(onlyA, t)
		}
	}
	for t := range y {
		if !x[t] {
			onlyB = append(onlyB, t)
		}
	}
	slices.Sort(both)
	slices.Sort(onlyA)
	slices.Sort(onlyB)
	return both, onlyA, onlyB
}

func used(g *graph.Graph) map[string]bool {
	out := map[string]bool{}
	note := func(name string, sets ...map[string]graph.Fact) {
		n, known := 0, false
		for _, set := range sets {
			for _, f := range set {
				n++
				known = known || f.IsKnown()
			}
		}
		if n == 0 || known {
			out[name] = true
		}
	}
	for _, n := range g.Nodes {
		note("node "+string(n.Type), n.Declared, n.Observed)
	}
	for _, e := range g.Edges {
		note("edge "+string(e.Type), e.Facts)
	}
	return out
}
