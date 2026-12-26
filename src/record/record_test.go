package record

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/tests/contract"
)

const recordContract = "../../contracts/record.schema.json"

var (
	topic = Resource{"strimzi", "KafkaTopic", "kafka", "orders"}
	at    = time.Date(2026, 12, 22, 13, 30, 0, 0, time.FixedZone("IST", 19800))
)

func known(v any) graph.Fact {
	f, err := graph.Known(v, "test")
	if err != nil {
		panic(err)
	}
	return f
}

func unknown(r graph.Reason) graph.Fact {
	f, err := graph.Unknown(r, "test")
	if err != nil {
		panic(err)
	}
	return f
}

func build(d *Difference) (Record, error) {
	return New(topic, known(1), unknown(graph.NoEngineSignal), d, at)
}

func TestUnreadValueIsUnverifiable(t *testing.T) {
	for _, d := range []Difference{
		{"partitions", Application, known(3), unknown(graph.Permission)},
		{"partitions", Application, unknown(graph.StatusBehind), known(3)},
		{"partitions", Application, unknown(graph.Permission), unknown(graph.Permission)},
	} {
		r, err := build(&d)
		if err != nil || r.Outcome != Unverifiable {
			t.Errorf("%+v: outcome %q, %v", d, r.Outcome, err)
		}
		out, _ := json.Marshal(r)
		if err := contract.Matches(recordContract, out); err != nil {
			t.Errorf("%v\n%s", err, out)
		}
	}
}

func TestMapOrderDoesNotChangeTheHash(t *testing.T) {
	var a, b graph.Fact
	for f, doc := range map[*graph.Fact]string{
		&a: `{"state":"known","value":{"x":1,"y":2},"source":"s"}`,
		&b: `{"source":"s","value":{"y":2,"x":1},"state":"known"}`,
	} {
		if err := json.Unmarshal([]byte(doc), f); err != nil {
			t.Fatal(err)
		}
	}
	x, errX := build(&Difference{"f", Application, a, known(0)})
	y, errY := build(&Difference{"f", Application, b, known(0)})
	if errX != nil || errY != nil || *x.StateHash != *y.StateHash {
		t.Errorf("%v %v: %s, %s", errX, errY, *x.StateHash, *y.StateHash)
	}
}

func TestRefused(t *testing.T) {
	good := Difference{"partitions", Application, known(3), known(2)}
	for name, change := range map[string]func(*Difference){
		"empty field":              func(d *Difference) { d.Field = "" },
		"no side":                  func(d *Difference) { d.Side = "" },
		"unlisted side":            func(d *Difference) { d.Side = "broker" },
		"listener without a name":  func(d *Difference) { d.Side = Listener("") },
		"consumer without a space": func(d *Difference) { d.Side = Consumer("", "app") },
		"consumer with a slash":    func(d *Difference) { d.Side = Consumer("a", "b/c") },
		"equal values":             func(d *Difference) { d.Observed = known(3) },
		"zero Fact":                func(d *Difference) { d.Observed = graph.Fact{} },
	} {
		d := good
		change(&d)
		if _, err := build(&d); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := New(topic, known(1), known(1), nil, time.Time{}); !errors.Is(err, ErrRecord) {
		t.Errorf("no time: %v", err)
	}
	if _, err := New(Resource{Engine: "strimzi", Kind: "Kafka"}, known(1), known(1), nil, at); !errors.Is(err, ErrKey) {
		t.Errorf("no name: %v", err)
	}
}

// Each change makes a written record contradict itself. Reading must refuse it.
// inSchema says whether the contract file can see the problem as well.
func TestTamperedRecordIsRefused(t *testing.T) {
	r, err := build(&Difference{"partitions", Application, known(3), known(2)})
	if err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches(recordContract, out); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		old, new string
		inSchema bool
	}{
		{`"outcome":"diverged"`, `"outcome":"converged"`, true},
		{`"outcome":"diverged"`, `"outcome":"unverifiable"`, true},
		{`"outcome":"diverged"`, `"outcome":"fine"`, true},
		{`"classification":null`, `"classification":"severe"`, true},
		{`"classification":null`, `"classification":null,"team":"x"`, true},
		{`"side":"application"`, `"side":"broker"`, true},
		{`"name":"orders"`, `"name":""`, true},
		{`"namespace":"kafka"`, `"namespace":null`, true},
		{`Z"}`, `+05:30"}`, true},
		{`"name":"orders"`, `"name":"other"`, false},
		{`"value":2`, `"value":1`, false},
	} {
		bad := strings.Replace(string(out), c.old, c.new, 1)
		if bad == string(out) {
			t.Fatalf("%s is not in the record", c.old)
		}
		var back Record
		if json.Unmarshal([]byte(bad), &back) == nil {
			t.Errorf("%s: read without an error", c.new)
		}
		if refused := contract.Matches(recordContract, []byte(bad)) != nil; refused != c.inSchema {
			t.Errorf("%s: the contract refuses it: %v, want %v", c.new, refused, c.inSchema)
		}
	}
}

func TestParseKeyRefusesOtherSpellings(t *testing.T) {
	for _, key := range []string{"", "a|b|c|d|e", "a|b|c|d|e|f|g", "a|b|c|d%|e|f", "a|b|c|d%7c|e|f", "a|b|c|%41|e|f"} {
		if _, err := ParseKey(key); !errors.Is(err, ErrKey) {
			t.Errorf("%q: %v", key, err)
		}
	}
}

func TestUndeclaredName(t *testing.T) {
	if n, err := UndeclaredName("my-cluster", "User:bob"); err != nil || n != "my-cluster:User:bob" {
		t.Errorf("%q, %v", n, err)
	}
	for _, c := range [][2]string{{"", "x"}, {"c", ""}, {"a:b", "x"}} {
		if _, err := UndeclaredName(c[0], c[1]); err == nil {
			t.Errorf("%q accepted", c)
		}
	}
}

func TestOneAttributeWithTheResourceOnly(t *testing.T) {
	r, err := build(&Difference{"partitions", Application, known(3), known(2)})
	if err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(r.Resource.Attribute())
	want := `{"key":"orchestration.resource.key","value":{"stringValue":"strimzi|KafkaTopic|kafka|orders"}}`
	if err != nil || string(out) != want {
		t.Errorf("got %s, %v\nwant %s", out, err, want)
	}
	if !strings.HasPrefix(*r.Key, r.Resource.Key()+"|") {
		t.Errorf("the key %s does not start with the resource key", *r.Key)
	}
}

func FuzzKeyRoundTrip(f *testing.F) {
	f.Add("a|b", "50%", "%7C")
	f.Fuzz(func(t *testing.T, a, b, c string) {
		in := []string{a, b, c, b, a, c}
		out, err := ParseKey(join(in...))
		if err != nil {
			t.Fatal(err)
		}
		for i := range in {
			if in[i] != out[i] {
				t.Fatalf("%q became %q", in, out)
			}
		}
	})
}
