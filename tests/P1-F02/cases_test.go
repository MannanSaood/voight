// Package p1f02 holds the acceptance cases for P1-F02.
package p1f02

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/tests/contract"
)

const recordContract = "../../contracts/record.schema.json"

var (
	orders = record.Resource{Engine: "strimzi", Kind: "KafkaTopic", Namespace: "kafka", Name: "orders"}
	run1   = time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	run2   = run1.Add(4 * time.Hour)
)

func TestCases(t *testing.T) {
	t.Run("same-divergence-same-key", func(t *testing.T) {
		a := diverged(t, orders, "config.retention.ms", record.Application, "604800000", "1000", 3, run1)
		b := diverged(t, orders, "config.retention.ms", record.Application, "604800000", "1000", 3, run2)
		if *a.Key != *b.Key || *a.StateHash != *b.StateHash {
			t.Errorf("two runs disagree:\n%s %s\n%s %s", *a.Key, *a.StateHash, *b.Key, *b.StateHash)
		}
		if want := "strimzi|KafkaTopic|kafka|orders|config.retention.ms|application"; *a.Key != want {
			t.Errorf("key = %s, want %s", *a.Key, want)
		}
	})

	t.Run("changed-value-same-key-new-hash", func(t *testing.T) {
		a := diverged(t, orders, "config.retention.ms", record.Application, "604800000", "1000", 3, run1)
		b := diverged(t, orders, "config.retention.ms", record.Application, "604800000", "2000", 3, run1)
		if *a.Key != *b.Key {
			t.Errorf("the key changed with the value: %s, %s", *a.Key, *b.Key)
		}
		if *a.StateHash == *b.StateHash {
			t.Error("the hash did not change with the value")
		}
	})

	t.Run("two-consumers-two-keys", func(t *testing.T) {
		kafka := record.Resource{Engine: "strimzi", Kind: "Kafka", Namespace: "kafka", Name: "my-cluster"}
		a := diverged(t, kafka, "identity.tls.consumer", record.Consumer("shop", "orders-app"), "new", "old", 3, run1)
		b := diverged(t, kafka, "identity.tls.consumer", record.Consumer("shop", "billing"), "new", "old", 3, run1)
		if *a.Key == *b.Key {
			t.Errorf("two consumers share the key %s", *a.Key)
		}
		if a.Resource.Key() != b.Resource.Key() {
			t.Error("both belong to one resource")
		}
	})

	t.Run("escaped-key-round-trip", func(t *testing.T) {
		// A Kafka principal may contain the separator, and the escape itself.
		name := "my-cluster:User:CN=a|b,OU=50%7C"
		r := diverged(t, record.Resource{Engine: "strimzi", Kind: "KafkaUser", Namespace: "kafka", Name: name},
			"acl.topic|literal", record.Application, "absent", "present", 3, run1)
		got, err := record.ParseKey(*r.Key)
		want := []string{"strimzi", "KafkaUser", "kafka", name, "acl.topic|literal", "application"}
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%s\nsplits into %q, %v\nwant        %q", *r.Key, got, err, want)
		}
	})

	t.Run("generation-not-in-key", func(t *testing.T) {
		a := diverged(t, orders, "partitions", record.Application, 3, 2, 7, run1)
		b := diverged(t, orders, "partitions", record.Application, 3, 2, 8, run1)
		if *a.Key != *b.Key || *a.StateHash != *b.StateHash {
			t.Error("the generation changed the key or the hash")
		}
	})

	t.Run("converged-record-has-null-difference", func(t *testing.T) {
		r, err := record.New(orders, known(t, 3), noOperation(t), nil, run1)
		if err != nil {
			t.Fatal(err)
		}
		if r.Outcome != record.Converged {
			t.Errorf("outcome = %s", r.Outcome)
		}
		var m map[string]any
		if err := json.Unmarshal(roundTrip(t, r), &m); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"difference", "key", "state_hash", "classification"} {
			if v, present := m[name]; !present || v != nil {
				t.Errorf("%s = %v, present %v; want null", name, v, present)
			}
		}
	})
}

func diverged(t *testing.T, r record.Resource, field string, side record.Side, declared, observed any, generation int, at time.Time) record.Record {
	t.Helper()
	d := &record.Difference{Field: field, Side: side, Declared: known(t, declared), Observed: known(t, observed)}
	rec, err := record.New(r, known(t, generation), noOperation(t), d, at)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Outcome != record.Diverged {
		t.Fatalf("outcome = %s", rec.Outcome)
	}
	roundTrip(t, rec)
	return rec
}

// roundTrip writes a record, checks it against the contract, and requires that
// reading it back gives the same bytes.
func roundTrip(t *testing.T, r record.Record) []byte {
	t.Helper()
	out, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches(recordContract, out); err != nil {
		t.Fatalf("does not match the contract: %v\n%s", err, out)
	}
	var back record.Record
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	again, err := json.Marshal(back)
	if err != nil || !bytes.Equal(out, again) {
		t.Fatalf("changed when written back: %v\n%s\n%s", err, out, again)
	}
	return out
}

func known(t *testing.T, v any) graph.Fact {
	t.Helper()
	f, err := graph.Known(v, "test")
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// noOperation is what a read-only tool can say about the operator's own run.
func noOperation(t *testing.T) graph.Fact {
	t.Helper()
	f, err := graph.Unknown(graph.NoEngineSignal, "operation ID")
	if err != nil {
		t.Fatal(err)
	}
	return f
}
