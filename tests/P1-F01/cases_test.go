// Package p1f01 holds the acceptance cases for P1-F01.
package p1f01

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/tests/contract"
)

const graphContract = "../../contracts/graph.schema.json"

func TestCases(t *testing.T) {
	t.Run("cluster-round-trip", func(t *testing.T) {
		g := roundTrip(t, "cluster.json")
		for _, want := range graph.EdgeTypes() {
			// uses and identity belong to the certificate samples.
			if want == graph.Uses || want == graph.Identity {
				continue
			}
			if !hasEdge(g, want) {
				t.Errorf("the sample has no %q edge", want)
			}
		}
		if len(g.Transitions) == 0 {
			t.Error("the sample has no transition")
		}
	})

	t.Run("cert-manager-edge", func(t *testing.T) {
		e := identityEdge(t, roundTrip(t, "cert-manager.json"))
		owner, known := e.Facts["owner"].Value()
		if s, _ := owner.(string); !known || !strings.Contains(s, "|Certificate|") {
			t.Errorf("owner = %v, known %v; want the Certificate", owner, known)
		}
	})

	t.Run("strimzi-ca-edge", func(t *testing.T) {
		g := roundTrip(t, "strimzi-ca.json")
		owner := identityEdge(t, g).Facts["owner"]
		if owner.IsKnown() || owner.Reason() != graph.SecretNotRead {
			t.Errorf("owner known %v, reason %q; want unknown, %q", owner.IsKnown(), owner.Reason(), graph.SecretNotRead)
		}
		for _, n := range g.Nodes {
			if strings.Contains(n.ID, "|Certificate|") {
				t.Errorf("the healthy case must not need a Certificate, found %s", n.ID)
			}
		}
	})

	t.Run("reject-unknown-without-reason", func(t *testing.T) {
		rejected(t, "strimzi-ca.json", `"reason": "secret_not_read"`, `"reason": ""`, graph.ErrReason)
		rejected(t, "strimzi-ca.json", `"reason": "secret_not_read",`, ``, graph.ErrShape)
		rejected(t, "strimzi-ca.json", `"reason": "secret_not_read"`, `"reason": "no idea"`, graph.ErrReason)
		rejected(t, "strimzi-ca.json", `"missing": "Secret owner"`, `"missing": ""`, graph.ErrMissing)
	})

	t.Run("reject-bare-value", func(t *testing.T) {
		rejected(t, "strimzi-ca.json", `"declared": {},`, `"declared": {"replicas": 3},`, graph.ErrBareValue)
		rejected(t, "strimzi-ca.json", `"declared": {},`, `"declared": {"replicas": null},`, graph.ErrBareValue)
	})

	t.Run("reject-new-edge-type", func(t *testing.T) {
		rejected(t, "strimzi-ca.json", `"type": "uses"`, `"type": "emits"`, graph.ErrType)
	})
}

// roundTrip loads a sample, checks it against the contract file, and requires
// the graph to write back exactly the bytes it was read from.
func roundTrip(t *testing.T, name string) *graph.Graph {
	t.Helper()
	in := read(t, name)
	g, err := graph.Read(bytes.NewReader(in))
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if err := contract.Matches(graphContract, in); err != nil {
		t.Fatalf("%s does not match the contract: %v", name, err)
	}
	var out bytes.Buffer
	if err := g.Write(&out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(in, out.Bytes()) {
		t.Fatalf("%s changed when written back:\n%s", name, out.String())
	}
	return g
}

// rejected makes one change to a valid sample, and requires both the validator
// and the contract file to refuse the result.
func rejected(t *testing.T, name, old, new string, want error) {
	t.Helper()
	in := string(read(t, name))
	if !strings.Contains(in, old) {
		t.Fatalf("%s does not contain %s", name, old)
	}
	bad := strings.Replace(in, old, new, 1)
	if _, err := graph.Read(strings.NewReader(bad)); !errors.Is(err, want) {
		t.Errorf("after %s: got error %v, want %v", new, err, want)
	}
	if contract.Matches(graphContract, []byte(bad)) == nil {
		t.Errorf("after %s: the contract file accepts it", new)
	}
}

func identityEdge(t *testing.T, g *graph.Graph) graph.Edge {
	t.Helper()
	for _, e := range g.Edges {
		if e.Type == graph.Identity {
			return e
		}
	}
	t.Fatal("no identity edge")
	return graph.Edge{}
}

func hasEdge(g *graph.Graph, want graph.EdgeType) bool {
	for _, e := range g.Edges {
		if e.Type == want {
			return true
		}
	}
	return false
}

func read(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
