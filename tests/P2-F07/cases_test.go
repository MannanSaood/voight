// Package p2f07 holds the acceptance cases for P2-F07. The inputs of the cases
// that are not about a recorded cluster are written by hand.
package p2f07

import (
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("seed-4-one-record", func(t *testing.T) {
		s, want := fixture.Seeded(t, "seed-4")
		want.Matches(t, fixture.One(t, fixture.Must(t)(check(s))))
	})

	t.Run("outside-window-clean", func(t *testing.T) {
		// The default window for Strimzi 1.4.0 is 30 days.
		for days, want := range map[int]int{31: 0, 30: 1, 5: 1, -1: 1} {
			s := fixture.Healthy()
			fixture.SetChain(s, snapshot.Got(fixture.Chain(fixture.CAStart, fixture.At.AddDate(0, 0, days))))
			d := fixture.Diverged(fixture.Must(t)(check(s)))
			if len(d) != want {
				t.Errorf("%d days left: %d divergences, want %d", days, len(d), want)
			}
			if len(d) == 1 && !strings.Contains(strings.Join(d[0].Evidence, " "), "source of the window: default of spec.clusterCa.renewalDays") {
				t.Errorf("evidence = %v", d[0].Evidence)
			}
		}
		// A window on the resource wins over the default.
		s := fixture.Healthy()
		kafka, _, _ := s.Declared.Kafka.Get()
		kafka.Spec["clusterCa"] = map[string]any{"renewalDays": json.Number("60")}
		fixture.SetChain(s, snapshot.Got(fixture.Chain(fixture.CAStart, fixture.At.AddDate(0, 0, 45))))
		if d := fixture.Diverged(fixture.Must(t)(check(s))); len(d) != 1 {
			t.Errorf("%d divergences with a window of 60 days", len(d))
		}
	})

	t.Run("both-shapes-one-edge-type", func(t *testing.T) {
		edges, _, err := identity.Check(fixture.Healthy())
		if err != nil || len(edges) != 1 { // one TLS listener, and one without TLS
			t.Fatalf("%v, %d edges", err, len(edges))
		}
		edge, found := webhook(t, shape(t))
		if len(fixture.Diverged(found)) != 0 {
			t.Errorf("%d divergences", len(fixture.Diverged(found)))
		}
		names := []string{"consumer", "expiry", "issuer", "owner", "subject"}
		for _, e := range []identity.Edge{edges[0], edge} {
			if !slices.Equal(slices.Sorted(maps.Keys(e.Facts)), names) {
				t.Errorf("%s has the facts %v", e.Listener, slices.Sorted(maps.Keys(e.Facts)))
			}
		}
		if v, _ := edge.Facts["owner"].Value(); v != "Certificate admission" {
			t.Errorf("owner = %v", v)
		}
	})

	t.Run("cert-manager-owner-missing", func(t *testing.T) {
		e := shape(t)
		e.Certificates = []identity.CertificateObject{}
		_, found := webhook(t, e)
		f := fixture.One(t, found)
		if v, _ := f.Record.Difference.Observed.Value(); f.Record.Difference.Field != "identity.https.owner" || v != "absent" {
			t.Errorf("%s, observed %v", *f.Record.Key, v)
		}
	})

	t.Run("strimzi-owner-unverifiable-not-divergent", func(t *testing.T) {
		found := fixture.Find(fixture.Must(t)(check(fixture.Healthy())), "identity.tls.owner")
		if len(found) != 1 || found[0].Record.Outcome != record.Unverifiable || found[0].Record.Difference.Observed.Reason() != graph.SecretNotRead {
			t.Errorf("%+v", found)
		}
	})

	t.Run("unreachable-listener-unverifiable", func(t *testing.T) {
		s := fixture.Healthy()
		fixture.SetChain(s, snapshot.Not[[]snapshot.Certificate](fixture.Unknown(graph.Unreachable, "listener")))
		found := fixture.Must(t)(check(s))
		got := fixture.Find(found, "identity.tls.expiry")
		if len(fixture.Diverged(found)) != 0 || len(got) != 1 || got[0].Record.Difference.Observed.Reason() != graph.Unreachable {
			t.Errorf("%+v", got)
		}
	})

	fixture.HealthyZero(t, check)
}

func check(s *snapshot.Snapshot) ([]finding.Finding, error) {
	_, found, err := identity.Check(s)
	return found, err
}

func shape(t *testing.T) identity.Endpoint {
	t.Helper()
	b, err := os.ReadFile("cert-manager-shape.json")
	if err != nil {
		t.Fatal(err)
	}
	var e identity.Endpoint
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatal(err)
	}
	return e
}

func webhook(t *testing.T, e identity.Endpoint) (identity.Edge, []finding.Finding) {
	t.Helper()
	edge, found, err := identity.CheckEndpoint(fixture.Healthy(), e)
	if err != nil {
		t.Fatal(err)
	}
	return edge, found
}
