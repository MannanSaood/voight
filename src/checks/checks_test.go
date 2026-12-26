// Package checks_test covers rules of the checks that no acceptance case names.
package checks_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/acls"
	"github.com/MannanSaood/voight/src/checks/consumers"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/checks/topics"
	"github.com/MannanSaood/voight/src/classify"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestTopicThatIsNotManaged(t *testing.T) {
	s := fixture.Seed(fixture.Healthy(), 1)
	declared, _, _ := s.Declared.Topics.Get()
	declared[0].Annotations = map[string]string{"strimzi.io/managed": "false"}
	found := fixture.Must(t)(topics.Check(s))
	if d := fixture.Diverged(found); len(d) != 0 {
		t.Errorf("reported %s", *d[0].Record.Key)
	}
	if e := fixture.Find(found, "exists"); len(e) != 1 || e[0].Record.Outcome != record.Unverifiable {
		t.Errorf("%+v", e)
	}
}

func TestACLsWithoutAuthorisation(t *testing.T) {
	s := fixture.Healthy()
	kafka, _, _ := s.Declared.Kafka.Get()
	delete(kafka.Spec["kafka"].(map[string]any), "authorization")
	s.Observed.ACLs = snapshot.Got([]snapshot.ACL{})
	found := fixture.Must(t)(acls.Check(s))
	if d := fixture.Diverged(found); len(d) != 0 || len(found) == 0 {
		t.Errorf("%d divergences, %d findings", len(d), len(found))
	}
}

func TestSuperUsersAreListed(t *testing.T) {
	s := fixture.Healthy()
	kafka, _, _ := s.Declared.Kafka.Get()
	kafka.Spec["kafka"].(map[string]any)["authorization"] = map[string]any{"type": "simple", "superUsers": []any{"CN=root"}}
	found := fixture.Find(fixture.Must(t)(acls.Check(s)), "acl.superuser")
	if len(found) != 1 || !strings.Contains(*found[0].Record.Key, "CN=root") || found[0].Record.Outcome != record.Unverifiable {
		t.Errorf("%+v", found)
	}
}

func expiry(t *testing.T, s *snapshot.Snapshot) []finding.Finding {
	_, found, err := identity.Check(s)
	return fixture.Find(fixture.Must(t)(found, err), "identity.tls.expiry")
}

func TestCAThatExpiresBeforeItsCertificate(t *testing.T) {
	s := fixture.Healthy()
	chain := fixture.Chain(fixture.CAStart, fixture.At.AddDate(1, 0, 0))
	chain[1].NotAfter = fixture.At.AddDate(0, 0, 5)
	fixture.SetChain(s, snapshot.Got(chain))
	if f := fixture.One(t, expiry(t, s)); !strings.Contains(strings.Join(f.Evidence, " "), "renewal was due") {
		t.Errorf("%v", f.Evidence)
	}
}

// The default window is about a CA that the operator makes.
func TestNoDefaultWindowForAUsersOwnCA(t *testing.T) {
	s := fixture.Seed(fixture.Healthy(), 4)
	kafka, _, _ := s.Declared.Kafka.Get()
	kafka.Spec["clusterCa"] = map[string]any{"generateCertificateAuthority": false}
	if d := fixture.Diverged(expiry(t, s)); len(d) != 0 {
		t.Errorf("reported %s", *d[0].Record.Key)
	}
}

func TestNoDefaultWindowForAnotherVersion(t *testing.T) {
	s := fixture.Seed(fixture.Healthy(), 4)
	s.Cluster.StrimziVersion = fixture.Known("9.9.9")
	if d := fixture.Diverged(expiry(t, s)); len(d) != 0 {
		t.Errorf("reported %s", *d[0].Record.Key)
	}
}

// The CA that counts is the one that signed the listener's own certificate.
func TestEdgeUsesTheIssuingCA(t *testing.T) {
	s := fixture.Healthy()
	chain := fixture.Chain(fixture.CAStart, fixture.At.AddDate(1, 0, 0))
	root := chain[1]
	root.Subject, root.NotBefore = "CN=root", fixture.At
	fixture.SetChain(s, snapshot.Got(append(chain, root)))
	edges, _, err := identity.Check(s)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := edges[0].CA.Value(); v != fixture.CAStart.UTC().Format(time.RFC3339) {
		t.Errorf("CA starts %v", v)
	}
}

func consumer(t *testing.T, pods ...snapshot.Pod) []finding.Finding {
	s := fixture.Healthy()
	fixture.EditPods(s, func(v []snapshot.Pod) []snapshot.Pod { return append(v[:len(v)-1], pods...) })
	edges, _, err := identity.Check(s)
	if err != nil {
		t.Fatal(err)
	}
	return fixture.Diverged(fixture.Must(t)(consumers.Check(s, edges)))
}

func TestStaleEnvironmentVariable(t *testing.T) {
	old := fixture.CAStart.Add(-time.Hour)
	if d := consumer(t, fixture.Consumer("app", "10.0.0.50", snapshot.ViaEnv, old)); len(d) != 1 {
		t.Errorf("%d divergences", len(d))
	}
	if d := consumer(t, fixture.Consumer("app", "10.0.0.50", snapshot.ViaVolume, old)); len(d) != 0 {
		t.Errorf("a volume was reported: %d", len(d))
	}
}

func TestAWorkloadIsAsGoodAsItsWorstPod(t *testing.T) {
	stale := fixture.Consumer("app", "10.0.0.50", snapshot.ViaSubPath, fixture.CAStart.Add(-time.Hour))
	fresh := fixture.Consumer("app", "10.0.0.51", snapshot.ViaSubPath, fixture.CAStart.Add(time.Hour))
	for _, pods := range [][]snapshot.Pod{{stale, fresh}, {fresh, stale}} {
		if d := consumer(t, pods...); len(d) != 1 {
			t.Errorf("%d divergences", len(d))
		}
	}
}

func TestExactlyAtItsBoundIsNotLate(t *testing.T) {
	for after, late := range map[time.Duration]bool{600 * time.Second: false, 601 * time.Second: true} {
		s := fixture.Seed(fixture.Healthy(), 1)
		declared, _, _ := s.Declared.Topics.Get()
		declared[0].Status.Conditions = []snapshot.Condition{{Type: "Ready", Status: "False", LastTransitionTime: fixture.At.Add(-after).Format(time.RFC3339)}}
		r, err := report.Build(s, report.Options{Overrides: []bound.Override{{Cluster: "kafka/my-cluster", Kind: "KafkaTopic", Operation: bound.ConfigChange, Seconds: 600, Owner: "x", Reason: "x"}}})
		if err != nil {
			t.Fatal(err)
		}
		if d := r.Divergences[0]; d.Escalated != late || (*d.Record.Classification == "in_flight") == late {
			t.Errorf("after %v: %s, escalated %v", after, *d.Record.Classification, d.Escalated)
		}
	}
}

// If one topic's settings could not be read, its open difference must stay in
// the ledger, or its age would start again.
func TestAPartlyReadTopicKeepsItsAge(t *testing.T) {
	ledger := filepath.Join(t.TempDir(), "ledger.json")
	run := func(minute int, edit func(*snapshot.Snapshot)) *report.Report {
		s := fixture.Healthy()
		edit(s)
		s.Cluster.TakenAt = fixture.At.Add(time.Duration(minute) * time.Minute)
		r, err := report.Build(s, report.Options{Ledger: ledger})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	// Nothing declares this setting, so its key is gone while it cannot be read.
	seed := func(s *snapshot.Snapshot) { fixture.SetConfig(s, "max.message.bytes", "5", snapshot.SourceTopic) }
	run(0, func(*snapshot.Snapshot) {})
	run(1, seed)
	run(2, func(s *snapshot.Snapshot) {
		configs, _, _ := s.Observed.Configs.Get()
		for i := range configs {
			configs[i].Entries = snapshot.Not[[]snapshot.Config](fixture.Unknown(graph.Permission, "settings"))
		}
	})
	age, _ := run(3, seed).Divergences[0].Age.Value()
	if b, _ := json.Marshal(age); string(b) != "120" {
		t.Errorf("age %s, want 120", b)
	}
}

// An identity gap is never in flight, so only its age decides.
func TestAnIdentityGapAtItsBoundIsNotLate(t *testing.T) {
	key := "x"
	f := finding.Finding{Record: record.Record{Key: &key, Outcome: record.Diverged, Difference: &record.Difference{Field: "identity.tls.expiry"}}}
	for age, late := range map[int]bool{600: false, 601: true} {
		r := classify.Classify(f, classify.Clock{}, ledger.Age{Seconds: fixture.Known(age)}, bound.Result{Seconds: fixture.Known(600)})
		if r.Escalated != late {
			t.Errorf("at %d s: escalated %v", age, r.Escalated)
		}
	}
}
