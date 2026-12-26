package build_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func order(p *build.Plan) string {
	var out []string
	for _, s := range p.Steps {
		out = append(out, s.Engine+" "+s.To)
	}
	return strings.Join(out, ", ")
}

func TestOrder(t *testing.T) {
	for name, x := range map[string]struct {
		snap       *snapshot.Snapshot
		kubernetes string
		target     map[string]string
		verdict    string
		order      string
	}{
		// Strimzi 1.3.1 needs Kubernetes 1.32.
		"kubernetes before strimzi":       {sample.At("1.2.0", "4.3.0"), "1.31.0", map[string]string{build.Strimzi: "1.3.1", build.Kubernetes: "1.33.0"}, build.Incomplete, "kubernetes 1.32, kubernetes 1.33.0, strimzi 1.3.1"},
		"kafka before its operator, down": {sample.At("1.3.1", "4.3.2"), "1.37.1", map[string]string{build.Strimzi: "1.2.0", build.Kafka: "4.3.1"}, build.Go, "kafka 4.3.1, strimzi 1.2.0"},
		// Kafka 4.2 does not run on Strimzi 1.4.0, nor 4.4 on 1.3.1.
		"no order": {sample.At("1.3.1", "4.2.2"), "1.37.1", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.4.0"}, build.Incomplete, ""},
		// Kafka has to move first, although the operator usually does.
		"kafka first":        {sample.At("1.3.1", "4.2.2"), "1.37.1", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.3.2"}, build.Go, "kafka 4.3.2, strimzi 1.4.0"},
		"a new major":        {fixture.Healthy(), "1.37.1", map[string]string{build.Kubernetes: "2.1.0"}, build.Incomplete, "kubernetes 2.1.0"},
		"kubernetes unknown": {sample.At("1.3.1", "4.3.2"), "", map[string]string{build.Strimzi: "1.4.0"}, build.Incomplete, "strimzi 1.4.0"},
		"strimzi unknown":    {unknownStrimzi(), "1.37.1", map[string]string{build.Strimzi: "1.4.0"}, build.Incomplete, ""},
		"another engine":     {fixture.Healthy(), "1.37.1", map[string]string{"nomad": "2.0.0"}, build.Incomplete, ""},
	} {
		target := sample.Target(x.kubernetes, x.target)
		if x.kubernetes == "" {
			delete(target.Current, build.Kubernetes)
		}
		target.Current["nomad"] = "1.0.0"
		p := sample.Plan(t, x.snap, target, sample.Facts(t))
		if p.Verdict != x.verdict || order(p) != x.order {
			t.Errorf("%s: %s, %q\n%+v", name, p.Verdict, order(p), p.Reasons)
		}
		if name == "kafka first" && !strings.Contains(fmt.Sprint(p.Steps[0].Facts), "strimzi-1.4.0-kafka-too-old") {
			t.Errorf("the reason for the order is not named: %v", p.Steps[0].Facts)
		}
	}
}

func unknownStrimzi() *snapshot.Snapshot {
	s := fixture.Healthy()
	s.Cluster.StrimziVersion = fixture.Unknown(graph.Permission, "operator image")
	return s
}

// What the verifier was refused may hide a difference.
func TestARefusedReadIsNeverGo(t *testing.T) {
	for name, refuse := range map[string]func(*snapshot.Snapshot){
		"topics":    func(s *snapshot.Snapshot) { s.Observed.Topics = fixture.Refused[[]snapshot.Topic]("topics") },
		"acls":      func(s *snapshot.Snapshot) { s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls") },
		"groups":    func(s *snapshot.Snapshot) { s.Observed.Groups = fixture.Refused[[]snapshot.Group]("groups") },
		"listeners": func(s *snapshot.Snapshot) { s.Observed.Listeners = fixture.Refused[[]snapshot.Listener]("listeners") },
		"kafka":     func(s *snapshot.Snapshot) { s.Declared.Kafka = fixture.Refused[snapshot.Resource]("kafka") },
	} {
		s := sample.At("1.3.1", "4.3.2")
		refuse(s)
		if p := sample.Plan(t, s, sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0"}), sample.Facts(t)); p.Verdict != build.Incomplete {
			t.Errorf("%s: %s", name, p.Verdict)
		}
	}
}

func TestWhoRenewsACertificate(t *testing.T) {
	target := sample.Target("1.37.1", map[string]string{})
	for name, x := range map[string]struct {
		edit    func(map[string]any)
		planned bool
		verdict string
		step    string
	}{
		"operator":          {func(map[string]any) {}, false, build.Go, "rotate-strimzi-managed-ca"},
		"team, planned":     {func(k map[string]any) { k["clusterCa"] = map[string]any{"generateCertificateAuthority": false} }, true, build.Go, "rotate-own-ca"},
		"team, not planned": {func(k map[string]any) { k["clusterCa"] = map[string]any{"generateCertificateAuthority": false} }, false, build.NoGo, ""},
		"cert-manager":      {func(k map[string]any) { k["clusterCa"] = map[string]any{"type": "cert-manager"} }, true, build.Incomplete, "rotate-cert-manager-certificate"},
		"listener's own, planned": {func(k map[string]any) {
			listener(k)["configuration"] = map[string]any{"brokerCertChainAndKey": map[string]any{"secretName": "x"}}
		}, true, build.Incomplete, "rotate-certificate-of-unknown-issuer"},
	} {
		s := sample.Expire(fixture.Healthy(), target.Window.Start)
		k, _, _ := s.Declared.Kafka.Get()
		x.edit(k.Spec)
		target.Rotations = []string{}
		if x.planned {
			target.Rotations = []string{"tls"}
		}
		p := sample.Plan(t, s, target, sample.Facts(t))
		step := ""
		if len(p.Steps) > 0 {
			step = p.Steps[0].ID
		}
		if p.Verdict != x.verdict || step != x.step {
			t.Errorf("%s: %s, %q, %+v", name, p.Verdict, step, p.Reasons)
		}
	}
	target.Rotations = []string{"plain"}
	if _, err := build.Make(fixture.Healthy(), target, sample.Facts(t)); err == nil {
		t.Error("a rotation of a listener without TLS was accepted")
	}
}

func listener(spec map[string]any) map[string]any {
	return spec["kafka"].(map[string]any)["listeners"].([]any)[1].(map[string]any)
}

func TestReadTargetRefuses(t *testing.T) {
	const good = `{"window":{"start":"2026-12-28T00:00:00Z","end":"2026-12-29T00:00:00Z"},"current":{"kubernetes":"1.37.1"},"target":{"strimzi":"1.4.0"},"rotations":[]}`
	if _, err := build.ReadTarget([]byte(good)); err != nil {
		t.Fatal(err)
	}
	for _, x := range [][2]string{{"2026-12-29", "2026-12-28"}, {`"kubernetes":"1.37.1"`, `"strimzi":"1.3.1"`}, {`"kubernetes":"1.37.1"`, `"kafka":"4.3.2"`}, {`"1.4.0"`, `"none known"`}} {
		if _, err := build.ReadTarget([]byte(strings.Replace(good, x[0], x[1], 1))); err == nil {
			t.Errorf("%s was accepted", x[1])
		}
	}
}

// An order that the facts support is taken before one they are silent about.
func TestAKnownOrderIsPreferred(t *testing.T) {
	target := sample.Target("1.35.4", map[string]string{build.Kubernetes: "1.36.0", build.CertManager: "1.21.0"})
	target.Current[build.CertManager] = "1.20.2"
	if p := sample.Plan(t, fixture.Healthy(), target, sample.Facts(t)); p.Verdict != build.Go || order(p) != "cert-manager 1.21.0, kubernetes 1.36.0" {
		t.Errorf("%s, %q, %+v", p.Verdict, order(p), p.Reasons)
	}
}

// The tool cannot tell whether the condition holds, so it does not refuse.
func TestAConditionIsLeftToAPerson(t *testing.T) {
	p := sample.Plan(t, fixture.Healthy(), sample.Target("1.37.1", map[string]string{build.Strimzi: "0.45.0"}), sample.Facts(t))
	if p.Verdict != build.Incomplete || !strings.Contains(fmt.Sprint(p.Reasons), "which a person must judge") {
		t.Errorf("%s, %+v", p.Verdict, p.Reasons)
	}
}

func TestTheStricterOfTwoFactsDecides(t *testing.T) {
	for _, first := range []bool{true, false} {
		set := sample.Facts(t)
		other, _ := set.Get("strimzi-upgrade")
		other.ID, other.Reversibility = "another", graph.OneWay
		if first {
			set = append(facts.Set{other}, set...)
		} else {
			set = append(set, other)
		}
		p := sample.Plan(t, sample.At("1.3.1", "4.3.2"), sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0"}), set)
		if class, _ := p.Steps[0].Class(); class != graph.OneWay || p.Steps[0].ReverseCommand != nil {
			t.Errorf("another fact first: %v, class %s", first, class)
		}
	}
}
