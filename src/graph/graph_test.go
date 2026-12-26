package graph

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/strictjson"
)

// The paper schema, the contract files and the Go types must list the same
// things. The paper comes first, so it is the reference.
func TestPaperContractAndCodeAgree(t *testing.T) {
	paper, err := os.ReadFile("../../design/graph-schema.md")
	if err != nil {
		t.Fatal(err)
	}
	contract := readJSON(t, "../../contracts/graph.schema.json")
	enum := func(list, key string) []string {
		return stringsOf(dig(contract, "properties", list, "items", "properties", key, "enum"))
	}

	same(t, "node types", tableNames(string(paper), "Node types"), stringsOf(NodeTypes()), enum("nodes", "type"))
	same(t, "edge types", tableNames(string(paper), "Edge types"), stringsOf(EdgeTypes()), enum("edges", "type"))
	same(t, "transition types", tableNames(string(paper), "Transition types"), stringsOf(TransitionTypes()), enum("transitions", "type"))
	same(t, "reversibility", stringsOf(classes(Upgrade)), enum("transitions", "reversibility"))

	unknown := dig(readJSON(t, "../../contracts/fact.schema.json"), "oneOf").([]any)[1].(map[string]any)
	same(t, "reasons", stringsOf(Reasons()), stringsOf(dig(unknown, "properties", "reason", "enum")))

	identity := dig(contract, "properties", "edges", "items", "allOf").([]any)[0].(map[string]any)
	same(t, "identity facts", IdentityFacts(), stringsOf(dig(identity, "then", "properties", "facts", "required")))
	for _, name := range IdentityFacts() {
		if !strings.Contains(string(paper), "`"+name+"`") {
			t.Errorf("the paper does not name the identity fact %q", name)
		}
	}
}

func TestZeroFactIsRefused(t *testing.T) {
	g := Graph{Nodes: []Node{{ID: "a", Type: Resource, Observed: map[string]Fact{"x": {}}}}}
	if err := g.Write(&bytes.Buffer{}); !errors.Is(err, ErrReason) {
		t.Errorf("got %v, want %v", err, ErrReason)
	}
	if _, err := json.Marshal(Fact{}); err == nil {
		t.Error("the zero Fact was written")
	}
}

func TestConstructors(t *testing.T) {
	var noMap map[string]int
	for name, err := range map[string]error{
		"nil":     second(Known(nil, "s")),
		"nil map": second(Known(noMap, "s")),
	} {
		if !errors.Is(err, ErrBareValue) {
			t.Errorf("%s: got %v, want %v", name, err, ErrBareValue)
		}
	}
	if _, err := Known(1, ""); !errors.Is(err, ErrSource) {
		t.Errorf("no source: got %v", err)
	}
	if _, err := Unknown("", "x"); !errors.Is(err, ErrReason) {
		t.Errorf("no reason: got %v", err)
	}
	if _, err := Unknown(Permission, ""); !errors.Is(err, ErrMissing) {
		t.Errorf("nothing missing: got %v", err)
	}
	// False, zero and the empty string are values. They must stay known.
	for _, v := range []any{false, 0, "", []int{}} {
		if f, err := Known(v, "s"); err != nil || !f.IsKnown() {
			t.Errorf("Known(%#v) = known %v, %v", v, f.IsKnown(), err)
		}
	}
}

func TestValueKeepsDigitsAndIsACopy(t *testing.T) {
	var f Fact
	if err := json.Unmarshal([]byte(`{"state":"known","value":{"n":9007199254740993,"s":"a<b"},"source":"s"}`), &f); err != nil {
		t.Fatal(err)
	}
	v, _ := f.Value()
	v.(map[string]any)["n"] = "changed"
	out, err := strictjson.Encode(f)
	if want := `{"state":"known","value":{"n":9007199254740993,"s":"a<b"},"source":"s"}`; err != nil || string(out) != want {
		t.Errorf("got %s, %v\nwant %s", out, err, want)
	}
}

func TestEmptyGraphRoundTrips(t *testing.T) {
	var a, b bytes.Buffer
	if err := (&Graph{Nodes: []Node{{ID: "a", Type: Resource}}}).Write(&a); err != nil {
		t.Fatal(err)
	}
	g, err := Read(bytes.NewReader(a.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Write(&b); err != nil || a.String() != b.String() {
		t.Errorf("%v\n%s\n%s", err, a.String(), b.String())
	}
}

func TestRefused(t *testing.T) {
	const (
		node  = `{"id":%q,"type":%q,"declared":{},"observed":{}}`
		fact  = `{"state":"known","value":1,"source":"s"}`
		facts = `"issuer":` + fact + `,"subject":` + fact + `,"consumer":` + fact + `,"expiry":` + fact
	)
	nodes := fmt.Sprintf(node+","+node+","+node, "r", "resource", "i", "instance", "m", "material")
	graph := func(nodes, edges, transitions string) string {
		return fmt.Sprintf(`{"nodes":[%s],"edges":[%s],"transitions":[%s]}`, nodes, edges, transitions)
	}
	edge := func(typ, from, to, facts string) string {
		return fmt.Sprintf(`{"id":"e","type":%q,"from":%q,"to":%q,"facts":{%s}}`, typ, from, to, facts)
	}
	move := func(typ, class string) string {
		return fmt.Sprintf(`{"id":"t","type":%q,"precondition":"a","postcondition":"b","reversibility":%q}`, typ, class)
	}
	good := edge("identity", "m", "i", facts+`,"owner":`+fact)
	if _, err := Read(strings.NewReader(graph(nodes, good, move("upgrade", "no-path")))); err != nil {
		t.Fatalf("the starting point must be valid: %v", err)
	}

	for name, c := range map[string]struct {
		in   string
		want error
	}{
		"node type":               {graph(fmt.Sprintf(node, "x", "metric"), "", ""), ErrType},
		"node ID twice":           {graph(nodes+","+fmt.Sprintf(node, "r", "resource"), "", ""), ErrReference},
		"edge ID twice":           {graph(nodes, good+","+good, ""), ErrReference},
		"edge to nowhere":         {graph(nodes, edge("runs", "r", "x", ""), ""), ErrReference},
		"edge end of wrong type":  {graph(nodes, edge("runs", "i", "r", ""), ""), ErrReference},
		"identity without owner":  {graph(nodes, edge("identity", "m", "i", facts), ""), ErrRule},
		"identity with extra":     {graph(nodes, edge("identity", "m", "i", facts+`,"owner":`+fact+`,"key":`+fact), ""), ErrRule},
		"material with facts":     {graph(`{"id":"m","type":"material","declared":{},"observed":{"data":`+fact+`}}`, "", ""), ErrRule},
		"transition type":         {graph("", "", move("delete", "one-way")), ErrType},
		"rotate as reversible":    {graph("", "", move("rotate", "reversible")), ErrRule},
		"class not listed":        {graph("", "", move("upgrade", "maybe")), ErrRule},
		"field missing":           {`{"nodes":[],"edges":[]}`, ErrShape},
		"field null":              {`{"nodes":null,"edges":[],"transitions":[]}`, ErrShape},
		"field in the wrong case": {`{"Nodes":[],"edges":[],"transitions":[]}`, ErrShape},
		"field not expected":      {`{"nodes":[],"edges":[],"transitions":[],"note":1}`, ErrShape},
		"two documents":           {graph("", "", "") + "{}", ErrShape},
		"facts null":              {graph(`{"id":"r","type":"resource","declared":null,"observed":{}}`, "", ""), ErrShape},
		"known with a reason":     {graph(`{"id":"r","type":"resource","declared":{"x":{"state":"known","value":1,"source":"s","reason":"permission"}},"observed":{}}`, "", ""), ErrShape},
	} {
		if _, err := Read(strings.NewReader(c.in)); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", name, err, c.want)
		}
	}
}

// tableNames returns the first column of the table under a heading.
func tableNames(doc, heading string) []string {
	_, rest, _ := strings.Cut(doc, "\n## "+heading+"\n")
	section, _, _ := strings.Cut(rest, "\n## ")
	var names []string
	for _, m := range regexp.MustCompile("(?m)^\\| `([^`]+)` \\|").FindAllStringSubmatch(section, -1) {
		names = append(names, m[1])
	}
	return names
}

func same(t *testing.T, what string, lists ...[]string) {
	t.Helper()
	for _, l := range lists {
		slices.Sort(l)
		if len(l) == 0 || !slices.Equal(l, lists[0]) {
			t.Errorf("%s differ: %v", what, lists)
			return
		}
	}
}

func stringsOf(list any) []string {
	raw, _ := json.Marshal(list)
	var out []string
	_ = json.Unmarshal(raw, &out)
	return out
}

func dig(v any, path ...string) any {
	for _, p := range path {
		m, _ := v.(map[string]any)
		v = m[p]
	}
	return v
}

func readJSON(t *testing.T, path string) any {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func second(_ Fact, err error) error { return err }
