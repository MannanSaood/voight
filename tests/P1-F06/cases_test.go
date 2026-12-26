// Package p1f06 holds the acceptance cases for P1-F06.
package p1f06

import (
	"os"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/unverifiable"
	"github.com/MannanSaood/voight/tests/fixture"
)

// The definitions are the files of the Strimzi 1.4.0 release, which are what an
// installation applies. They were not read back from a cluster.
var definitions = map[string]string{
	"Kafka": "040-Crd-kafka.yaml", "KafkaTopic": "043-Crd-kafkatopic.yaml", "KafkaUser": "044-Crd-kafkauser.yaml",
}

func TestCases(t *testing.T) {
	t.Run("every-field-covered", func(t *testing.T) {
		for kind, file := range definitions {
			paths := fields(t, file)
			if len(paths) < 4 {
				t.Fatalf("%s: only %d fields were found in the definition", kind, len(paths))
			}
			for _, p := range paths {
				if _, ok := unverifiable.Find(kind, p); !ok {
					t.Errorf("%s %s has no line in the coverage file", kind, p)
				}
			}
		}
		operations := []string{"readStrimzi", "readPods", "describeCluster", "describeTopics", "describeConfigs", "describeAcls", "describeGroups", "handshake"}
		probed := map[string]bool{}
		for _, e := range unverifiable.Coverage() {
			if e.Probe == nil && !slices.Contains(graph.Reasons(), e.Reason) {
				t.Errorf("%s has no probe and no valid reason", e.Path)
			}
			if e.Probe != nil {
				if !slices.Contains(operations, *e.Probe) || e.Reason != "" {
					t.Errorf("%+v", e)
				}
				probed[*e.Probe] = true
			}
		}
		for _, p := range []string{"describeTopics", "describeConfigs", "describeAcls", "handshake"} {
			if !probed[p] {
				t.Errorf("no field is checked by %s", p)
			}
		}
	})

	t.Run("unmapped-field-listed", func(t *testing.T) {
		s := fixture.Healthy()
		users, _, _ := s.Declared.Users.Get()
		found, err := unverifiable.Fields(s, "KafkaUser", users[0])
		if err != nil {
			t.Fatal(err)
		}
		// The quotas are not set, and are listed all the same.
		i := slices.IndexFunc(found, func(f finding.Finding) bool { return f.Record.Difference.Field == "spec.quotas.*" })
		if i < 0 {
			t.Fatal("spec.quotas is not listed")
		}
		if r := found[i].Record; r.Outcome != record.Unverifiable || r.Difference.Observed.Reason() != graph.NotProbed {
			t.Errorf("%+v", r)
		}
	})

	t.Run("unknown-field-listed", func(t *testing.T) {
		s := fixture.Healthy()
		topics, _, _ := s.Declared.Topics.Get()
		topics[0].Spec["invented"] = map[string]any{"field": "x"}
		found, err := unverifiable.Fields(s, "KafkaTopic", topics[0])
		if err != nil {
			t.Fatal(err)
		}
		if len(found) != 1 || found[0].Record.Difference.Field != "spec.invented.field" || found[0].Record.Difference.Observed.Reason() != graph.UnsupportedVersion {
			t.Errorf("%+v", found)
		}
	})

	t.Run("one-phrase-per-reason", func(t *testing.T) {
		seen := map[string]bool{}
		for _, r := range graph.Reasons() {
			p := unverifiable.Phrase(fixture.Unknown(r, "x"))
			if p == " (x)" || seen[p] {
				t.Errorf("reason %s has the phrase %q", r, p)
			}
			seen[p] = true
		}
		for _, p := range []string{"age unknown", "bound unknown", "owner not read"} {
			if unverifiable.Say(p) == "" {
				t.Errorf("%q has no phrase", p)
			}
		}
	})

	t.Run("healthy-cluster-has-no-divergence", func(t *testing.T) {
		r, err := report.Build(fixture.Recorded(t, "fixtures", "healthy", "snapshot.json"), report.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Divergences) != 0 || len(r.Unverifiable) == 0 {
			t.Errorf("%d divergences, %d unverifiable", len(r.Divergences), len(r.Unverifiable))
		}
	})
}

// fields lists the path of every value in a definition's spec. A list adds
// nothing to a path, and a map with free keys counts as one value.
func fields(t *testing.T, file string) []string {
	t.Helper()
	f, err := os.Open(fixture.Path("fixtures", "strimzi-1.4.0", file))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var crd struct {
		Spec struct {
			Versions []struct {
				Schema struct {
					OpenAPIV3Schema schema `json:"openAPIV3Schema"`
				}
			}
		}
	}
	if err := yaml.NewYAMLOrJSONDecoder(f, 1<<20).Decode(&crd); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, v := range crd.Spec.Versions {
		out = append(out, v.Schema.OpenAPIV3Schema.Properties["spec"].paths("spec")...)
	}
	return out
}

type schema struct {
	Properties map[string]schema
	Items      *schema
}

func (s schema) paths(at string) []string {
	if s.Items != nil {
		return s.Items.paths(at)
	}
	if len(s.Properties) == 0 {
		return []string{at}
	}
	var out []string
	for name, p := range s.Properties {
		out = append(out, p.paths(at+"."+name)...)
	}
	return out
}
