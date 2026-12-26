// Package p4f01 holds the acceptance cases for P4-F01. They show that the
// entries are well formed and are found. They cannot show that a source was
// read correctly.
package p4f01

import (
	"encoding/json"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"

	corpus "github.com/MannanSaood/voight/facts"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	limit := func(to string) bool {
		found, _ := sample.Facts(t).Lookup("strimzi", facts.Downgrade, "1.4.0", to)
		for _, e := range found {
			if e.ID == "strimzi-8869" {
				return true
			}
		}
		return false
	}
	t.Run("limit-applies-at-0.45.0", func(t *testing.T) {
		if !limit("0.45.0") || !limit("0.44.0") {
			t.Error("the limit is not found")
		}
	})
	t.Run("limit-absent-at-0.46.0", func(t *testing.T) {
		if limit("0.46.0") || limit("0.45.1") || limit("1.3.1") {
			t.Error("the limit is found")
		}
	})

	t.Run("no-fact-gives-unknown", func(t *testing.T) {
		set := sample.Facts(t)
		for _, x := range [][4]string{
			{"strimzi", facts.Upgrade, "0.49.0", "1.4.0"}, {"nomad", facts.Upgrade, "1.0.0", "2.0.0"},
			{"kubernetes", facts.Upgrade, "1.36.0", "1.38.0"}, {"strimzi+kafka", facts.Skew, "1.3.1", "4.2.3"},
			{"kafka", facts.Upgrade, "4.3.2", "4.4.0-rc1"}, {"kafka", facts.Upgrade, "latest", "4.4.0"},
		} {
			found, why := set.Lookup(x[0], x[1], x[2], x[3])
			if found != nil || why.IsKnown() || why.Reason() != graph.NoEngineSignal {
				t.Errorf("%v: %v, %v", x, found, why)
			}
			for _, part := range []string{x[0], x[2], x[3]} {
				if !strings.Contains(why.Missing(), part) {
					t.Errorf("%q does not name %s", why.Missing(), part)
				}
			}
		}
		// One entry that must be read again makes the whole answer unknown.
		for i := range set {
			if set[i].ID == "strimzi-1.4.0-kafka-too-old" {
				set[i].NeedsCheck = "the list changed"
			}
		}
		if found, why := set.Lookup("strimzi+kafka", facts.Skew, "1.4.0", "4.2.0"); found != nil || !strings.Contains(why.Missing(), "strimzi-1.4.0-kafka-too-old") {
			t.Errorf("%v, %q", found, why.Missing())
		}
	})

	refused := func(field string) func(*testing.T) {
		return func(t *testing.T) {
			const name = "kafka/kafka-upgrade-to-4.4.json"
			b, err := fs.ReadFile(corpus.Files, name)
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			if err := json.Unmarshal(b, &doc); err != nil {
				t.Fatal(err)
			}
			delete(doc, field)
			b, _ = json.Marshal(doc)
			_, err = facts.Load(fstest.MapFS{name: {Data: b}})
			if err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), field) {
				t.Errorf("%v", err)
			}
		}
	}
	t.Run("entry-without-range-refused", refused("from_range"))
	t.Run("entry-without-source-refused", refused("source"))

	t.Run("all-entries-valid", func(t *testing.T) {
		set := sample.Facts(t)
		if len(set) < 50 {
			t.Errorf("%d entries", len(set))
		}
		for _, e := range set {
			b, err := fs.ReadFile(corpus.Files, e.Engine+"/"+e.ID+".json")
			if err != nil {
				t.Fatal(err)
			}
			if err := contract.Matches("../../contracts/plan-fact.schema.json", b); err != nil {
				t.Errorf("%s: %v", e.ID, err)
			}
			if e.ReadBy == "person" && e.CheckedOn == "2026-12-23" {
				t.Errorf("%s: no person read the sources on that day", e.ID)
			}
		}
	})
}
