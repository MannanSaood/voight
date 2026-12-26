// Package identity builds one identity edge for each TLS endpoint: who issued
// its certificate, for whom, until when, and who owns it. The same edge serves
// Strimzi's own CA and cert-manager.
package identity

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// Edge is the identity edge of one endpoint. Facts has the five facts of the
// edge type in contracts/graph.schema.json.
type Edge struct {
	Listener   string                `json:"listener"`
	Facts      map[string]graph.Fact `json:"facts"`
	IssuerKind graph.Fact            `json:"issuer_kind"`
	Window     graph.Fact            `json:"window"` // days before expiry in which renewal is due
	Consumers  []Consumer            `json:"consumers"`

	// CA is the start date of the presented CA certificate. Consumers are
	// judged by it.
	CA graph.Fact `json:"ca_start"`
	// Material is the Secret that a client needs in order to trust the endpoint.
	Material string `json:"material"`
}

// Consumer is a workload that relies on the endpoint. OnEdge is unknown when no
// permitted read shows which certificate it holds.
type Consumer struct {
	Workload string     `json:"workload"`
	OnEdge   graph.Fact `json:"on_edge"`
	Evidence []string   `json:"evidence"`
}

// CertificateObject is a cert-manager Certificate, supplied by the caller. The
// platform has no access to them.
type CertificateObject struct {
	Name   string `json:"name"`
	Secret string `json:"secret"`
	Issuer string `json:"issuer"`
}

// Endpoint is anything that presents a certificate.
type Endpoint struct {
	Kind     string                                 `json:"kind"`
	Name     string                                 `json:"name"`
	Listener string                                 `json:"listener"`
	Chain    snapshot.Maybe[[]snapshot.Certificate] `json:"chain"`
	Secret   string                                 `json:"secret"` // holds the endpoint's own certificate
	// Certificates is nil if none were supplied. An empty list means that there
	// are none.
	Certificates []CertificateObject `json:"certificates"`
}

// Check returns an edge for each TLS listener, and the findings about them.
func Check(s *snapshot.Snapshot) ([]Edge, []finding.Finding, error) {
	l := finding.New(s)
	edges := []Edge{}
	kafka, _, kafkaRead := s.Declared.Kafka.Get()
	var generation *graph.Fact
	if kafkaRead {
		generation = &kafka.Generation
	}

	listeners, why, ok := s.Observed.Listeners.Get()
	if !ok {
		l.Add("Kafka", s.Cluster.Name, generation, "identity.*.expiry", record.Listener("*"), finding.Unknown(why.Reason(), "listeners"), why)
	}
	for _, listener := range listeners {
		if !listener.TLS {
			continue
		}
		window := windowOf(s, listener.Name)
		e := build(l, s.Cluster.TakenAt, generation, window, strimziIssuer(s, listener.Name), Endpoint{
			Kind: "Kafka", Name: s.Cluster.Name, Listener: listener.Name, Chain: listener.Chain,
		})
		e.Material = s.Cluster.Name + "-cluster-ca-cert"
		edges = append(edges, e)
	}
	l.Add("Kafka", s.Cluster.Name, generation, "identity.clients-ca.expiry", record.Operator,
		finding.Unknown(graph.NotDeclarable, "renewal date of the CA that signs clients"),
		finding.Unknown(graph.NoEngineSignal, "a server does not present the CA that signs clients"))
	found, err := l.Done()
	return edges, found, err
}

// CheckEndpoint builds the edge for an endpoint outside Kafka, from recorded
// input. No window is known for one.
func CheckEndpoint(s *snapshot.Snapshot, e Endpoint) (Edge, []finding.Finding, error) {
	l := finding.New(s)
	kind := finding.Unknown(graph.NotProbed, "a label or a Certificate object")
	edge := build(l, s.Cluster.TakenAt, nil, finding.Unknown(graph.NotProbed, "renewal setting"), kind, e)
	found, err := l.Done()
	return edge, found, err
}

func build(l *finding.List, now time.Time, generation *graph.Fact, window, issuerKind graph.Fact, e Endpoint) Edge {
	side := record.Listener(e.Listener)
	field := "identity." + e.Listener
	edge := Edge{Listener: e.Listener, IssuerKind: issuerKind, Window: window, Consumers: []Consumer{}, Material: e.Secret}

	owner := finding.Unknown(graph.SecretNotRead, "owner of the certificate's Secret")
	if e.Certificates != nil {
		i := slices.IndexFunc(e.Certificates, func(c CertificateObject) bool { return c.Secret == e.Secret })
		if i >= 0 {
			owner = finding.Known("Certificate "+e.Certificates[i].Name, "supplied Certificate objects")
			edge.IssuerKind = finding.Known("cert-manager", "supplied Certificate object")
		} else {
			owner = finding.Absent("supplied Certificate objects")
		}
		if i < 0 {
			l.Add(e.Kind, e.Name, generation, field+".owner", side, finding.Known("present", "cert-manager: a Certificate owns its Secret"), owner)
		}
	} else {
		l.Add(e.Kind, e.Name, generation, field+".owner", side, finding.Unknown(graph.NotDeclarable, "owner of the certificate's Secret"), owner)
	}
	edge.Facts = map[string]graph.Fact{"owner": owner, "consumer": finding.Unknown(graph.NoEngineSignal, "consumers")}

	chain, why, ok := e.Chain.Get()
	if ok && len(chain) == 0 {
		why, ok = finding.Unknown(graph.NoEngineSignal, "presented certificate"), false
	}
	if !ok {
		edge.Facts["issuer"], edge.Facts["subject"], edge.Facts["expiry"], edge.CA = why, why, why, why
		l.Add(e.Kind, e.Name, generation, field+".expiry", side, window, why)
		return edge
	}

	const read = "TLS handshake"
	first := chain[0] // the endpoint is as good as whichever expires first
	edge.CA = finding.Unknown(graph.NoEngineSignal, "the endpoint does not present its CA")
	for _, c := range chain {
		if c.NotAfter.Before(first.NotAfter) {
			first = c
		}
		if c.CA && c.Subject == chain[0].Issuer {
			edge.CA = finding.Known(c.NotBefore.UTC().Format(time.RFC3339), read)
		}
	}
	expiry := finding.Known(first.NotAfter.UTC().Format(time.RFC3339), read+": "+first.Subject)
	edge.Facts["issuer"] = finding.Known(chain[0].Issuer, read)
	edge.Facts["subject"] = finding.Known(chain[0].Subject, read)
	edge.Facts["expiry"] = expiry

	days, ok := wholeNumber(window)
	if !ok {
		return edge // the date is on the edge, but nothing says when renewal is due
	}
	if due := first.NotAfter.AddDate(0, 0, -int(days)); !now.Before(due) {
		l.Add(e.Kind, e.Name, generation, field+".expiry", side,
			finding.Known(fmt.Sprintf("valid for more than %d days", days), window.Source()), expiry,
			fmt.Sprintf("renewal was due from %s", due.UTC().Format(time.RFC3339)), "source of the window: "+window.Source())
	}
	return edge
}

// The defaults below hold for this version only. See
// api/src/main/java/io/strimzi/api/kafka/model/common/CertificateAuthority.java
// in Strimzi.
const (
	defaultsFor    = "1.4.0"
	defaultRenewal = 30
)

// windowOf returns the rotation window for a listener, in days.
func windowOf(s *snapshot.Snapshot, listener string) graph.Fact {
	kafka, why, ok := s.Declared.Kafka.Get()
	if !ok {
		return finding.Unknown(why.Reason(), "Kafka spec.clusterCa.renewalDays")
	}
	if suppliedByUser(kafka, listener) {
		return finding.Unknown(graph.NoEngineSignal, "renewal setting of a certificate that the user supplied")
	}
	ca, _ := kafka.Spec["clusterCa"].(map[string]any)
	if ca["generateCertificateAuthority"] == false {
		return finding.Unknown(graph.NoEngineSignal, "renewal setting of a CA that Strimzi does not manage")
	}
	if days := ca["renewalDays"]; days != nil {
		return finding.Known(days, "Kafka spec.clusterCa.renewalDays")
	}
	if v, _ := s.Cluster.StrimziVersion.Value(); v == defaultsFor {
		return finding.Known(defaultRenewal, "default of spec.clusterCa.renewalDays in Strimzi "+defaultsFor)
	}
	return finding.Unknown(graph.UnsupportedVersion, "default of spec.clusterCa.renewalDays for this version")
}

// strimziIssuer uses only what Strimzi declares or labels, never the text of a
// certificate's name.
func strimziIssuer(s *snapshot.Snapshot, listener string) graph.Fact {
	unknown := finding.Unknown(graph.NoEngineSignal, "evidence of who issued the certificate")
	kafka, _, ok := s.Declared.Kafka.Get()
	if !ok || suppliedByUser(kafka, listener) {
		return unknown
	}
	ca, _ := kafka.Spec["clusterCa"].(map[string]any)
	if ca["type"] == "cert-manager" {
		return finding.Known("cert-manager", "Kafka spec.clusterCa.type")
	}
	pods, _, _ := s.Observed.Pods.Get()
	for _, p := range pods {
		if p.Labels["strimzi.io/cluster"] == s.Cluster.Name && p.Annotations["strimzi.io/cluster-ca-cert-generation"] != "" {
			return finding.Known("strimzi", "strimzi.io/cluster-ca-cert-generation on pod "+p.Name)
		}
	}
	return unknown
}

func suppliedByUser(kafka snapshot.Resource, listener string) bool {
	inner, _ := kafka.Spec["kafka"].(map[string]any)
	listeners, _ := inner["listeners"].([]any)
	for _, x := range listeners {
		m, _ := x.(map[string]any)
		configuration, _ := m["configuration"].(map[string]any)
		if m["name"] == listener && configuration["brokerCertChainAndKey"] != nil {
			return true
		}
	}
	return false
}

func wholeNumber(f graph.Fact) (int64, bool) {
	v, _ := f.Value()
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}
