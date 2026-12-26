package report_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func build(t *testing.T, s *snapshot.Snapshot, o report.Options) *report.Report {
	t.Helper()
	r, err := report.Build(s, o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestHandwrittenHealthyClusterHasNoDivergence(t *testing.T) {
	r := build(t, fixture.Healthy(), report.Options{})
	for _, d := range r.Divergences {
		t.Errorf("%s: %v, %v", *d.Record.Key, d.Record.Difference.Declared, d.Record.Difference.Observed)
	}
	if len(r.Unverifiable) == 0 || r.ExitCode() != 0 {
		t.Errorf("%d unverifiable, exit code %d", len(r.Unverifiable), r.ExitCode())
	}
}

// The expected record of each seed comes from the P2-F02 specification.
func TestHandwrittenSeeds(t *testing.T) {
	for n, want := range map[int][3]string{
		1: {"strimzi|KafkaTopic|kafka|orders|config.retention.ms|application", "drift", "1000"},
		2: {"strimzi|KafkaUser|kafka|my-cluster:User:CN=ghost|acl.allow:write:topic:literal:orders:*|application", "drift", "allow:write"},
		3: {"strimzi|Kafka|kafka|my-cluster|identity.tls.consumer|consumer:kafka/stale", "identity_gap", "earlier CA"},
		4: {"strimzi|Kafka|kafka|my-cluster|identity.tls.expiry|listener:tls", "identity_gap", "2027-01-01"},
	} {
		r := build(t, fixture.Seed(fixture.Healthy(), n), report.Options{})
		if len(r.Divergences) != 1 {
			for _, d := range r.Divergences {
				t.Log(*d.Record.Key)
			}
			t.Fatalf("seed %d: %d divergences, want 1", n, len(r.Divergences))
		}
		d := r.Divergences[0]
		v, _ := d.Record.Difference.Observed.Value()
		if *d.Record.Key != want[0] || string(*d.Record.Classification) != want[1] || !strings.Contains(v.(string), want[2]) || r.ExitCode() != 1 {
			t.Errorf("seed %d: %s %s %v, exit code %d", n, *d.Record.Key, *d.Record.Classification, v, r.ExitCode())
		}
	}
}

// Whatever part cannot be read, a healthy cluster must not look broken, and an
// open divergence must keep its row.
// The operator does not look at a paused resource, so its status stays behind.
// That must not pass for a change on its way.
func TestPausedResourceIsNotInFlight(t *testing.T) {
	for paused, want := range map[string]int{"true": 1, "false": 0} {
		s := fixture.Seed(fixture.Healthy(), 4)
		kafka, _, _ := s.Declared.Kafka.Get()
		kafka.Generation = fixture.Known(2)
		kafka.Annotations["strimzi.io/pause-reconciliation"] = paused
		s.Declared.Kafka = snapshot.Got(kafka)
		if r := build(t, s, report.Options{}); len(r.Divergences) != 1 || r.ExitCode() != want {
			t.Errorf("paused %s: %d divergences, exit code %d, want %d", paused, len(r.Divergences), r.ExitCode(), want)
		}
	}
}

func TestAnyRefusedPartGivesNoFalseDivergenceAndClosesNothing(t *testing.T) {
	refuse := map[string]func(*snapshot.Snapshot){
		"kafka":           func(s *snapshot.Snapshot) { s.Declared.Kafka = fixture.Refused[snapshot.Resource]("kafka") },
		"declared topics": func(s *snapshot.Snapshot) { s.Declared.Topics = fixture.Refused[[]snapshot.Resource]("topics") },
		"users":           func(s *snapshot.Snapshot) { s.Declared.Users = fixture.Refused[[]snapshot.Resource]("users") },
		"topics":          func(s *snapshot.Snapshot) { s.Observed.Topics = fixture.Refused[[]snapshot.Topic]("topics") },
		"configs":         func(s *snapshot.Snapshot) { s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("configs") },
		"acls":            func(s *snapshot.Snapshot) { s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("acls") },
		"groups":          func(s *snapshot.Snapshot) { s.Observed.Groups = fixture.Refused[[]snapshot.Group]("groups") },
		"brokers":         func(s *snapshot.Snapshot) { s.Observed.Brokers = fixture.Refused[[]snapshot.Broker]("brokers") },
		"pods":            func(s *snapshot.Snapshot) { s.Observed.Pods = fixture.Refused[[]snapshot.Pod]("pods") },
		"listeners":       func(s *snapshot.Snapshot) { s.Observed.Listeners = fixture.Refused[[]snapshot.Listener]("listeners") },
		"chain":           func(s *snapshot.Snapshot) { fixture.SetChain(s, fixture.Refused[[]snapshot.Certificate]("chain")) },
	}
	// The part that each seed's row depends on.
	needs := map[int][]string{
		1: {"declared topics", "topics", "configs"}, 2: {"users", "kafka", "acls"},
		3: {"kafka", "pods", "groups", "listeners", "chain"}, 4: {"kafka", "listeners", "chain"},
	}
	for part, f := range refuse {
		s := fixture.Healthy()
		f(s)
		if r := build(t, s, report.Options{}); len(r.Divergences) != 0 {
			t.Errorf("without %s: %s", part, *r.Divergences[0].Record.Key)
		}
		for n, parts := range needs {
			path := filepath.Join(t.TempDir(), "ledger.json")
			build(t, fixture.Seed(fixture.Healthy(), n), report.Options{Ledger: path})
			opened, _ := os.ReadFile(path)
			later := fixture.Healthy() // the seed is gone, but can this run see that?
			later.Cluster.TakenAt = fixture.At.Add(time.Hour)
			f(later)
			build(t, later, report.Options{Ledger: path})
			left, _ := os.ReadFile(path)
			needed := false
			for _, p := range parts {
				needed = needed || p == part
			}
			if kept := string(left) == string(opened); kept != needed {
				t.Errorf("seed %d, without %s: row kept %v, want %v", n, part, kept, needed)
			}
		}
	}
}

func TestTextSaysWhatIsNotKnown(t *testing.T) {
	s := fixture.Seed(fixture.Healthy(), 1)
	var b strings.Builder
	if err := build(t, s, report.Options{}).WriteText(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"open for: age unknown", "derived from", "drift, or a change that was never applied", "items could not be verified"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("%q is not in the report", want)
		}
	}
	if strings.Contains(b.String(), " ()") || strings.Contains(b.String(), "%!") {
		t.Errorf("bad text:\n%s", b.String())
	}
	t.Log(b.String())
}

func TestUnknownVersionUsesNoDefaults(t *testing.T) {
	s := fixture.Seed(fixture.Healthy(), 4)
	s.Cluster.StrimziVersion = fixture.Unknown(graph.NoEngineSignal, "strimzi version")
	if r := build(t, s, report.Options{}); len(r.Divergences) != 0 {
		t.Error("a renewal window was assumed for an unknown version")
	}
}
