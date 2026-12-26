// Package p1f04 holds the acceptance cases for P1-F04.
package p1f04

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/tests/contract"
)

const overrides = `[{"cluster":"kafka/my-cluster","kind":"Kafka","operation":"rolling-restart","seconds":900,"owner":"platform-team","reason":"broker 2 drains slowly"}]`

func TestCases(t *testing.T) {
	t.Run("override-wins", func(t *testing.T) {
		if err := contract.Matches("../../contracts/bounds.schema.json", []byte(overrides)); err != nil {
			t.Fatal(err)
		}
		o, err := bound.ReadOverrides([]byte(overrides))
		if err != nil {
			t.Fatal(err)
		}
		r := bound.Resolve("kafka/my-cluster", "Kafka", bound.RollingRestart, healthy(t), o)
		if seconds(t, r) != 900 || r.Source != bound.FromOverride || !strings.Contains(r.Derivation, "broker 2 drains slowly") {
			t.Errorf("%+v", r)
		}
		if r := bound.Resolve("kafka/other", "Kafka", bound.RollingRestart, healthy(t), o); r.Source != bound.FromDefault {
			t.Errorf("the override reached another cluster: %+v", r)
		}
	})

	t.Run("default-prints-derivation", func(t *testing.T) {
		r := bound.Resolve("c", "Kafka", bound.RollingRestart, healthy(t), nil)
		if seconds(t, r) != 120+30+3*(30+300) || r.Source != bound.FromDefault {
			t.Errorf("%+v", r)
		}
		for _, part := range []string{"1140 seconds", "interval 120s", "lag limit 30s", "3 brokers x (", "grace period 30s", "timeout 300s"} {
			if !strings.Contains(r.Derivation, part) {
				t.Errorf("%q is not in %q", part, r.Derivation)
			}
		}
	})

	t.Run("missing-setting-gives-unknown", func(t *testing.T) {
		timings := healthy(t)
		refused, err := graph.Unknown(graph.Permission, "pod")
		if err != nil {
			t.Fatal(err)
		}
		timings[bound.GracePeriod] = refused
		r := bound.Resolve("c", "Kafka", bound.RollingRestart, timings, nil)
		if r.Seconds.IsKnown() || r.Source != bound.FromNothing || r.Seconds.Reason() != graph.NoEngineSignal ||
			r.Seconds.Missing() != bound.GracePeriod || strings.ContainsAny(r.Derivation, "0123456789") {
			t.Errorf("%+v", r)
		}
	})

	t.Run("override-without-reason-refused", func(t *testing.T) {
		for _, bad := range []string{
			strings.Replace(overrides, "broker 2 drains slowly", " ", 1),
			strings.Replace(overrides, `,"reason":"broker 2 drains slowly"`, "", 1),
			strings.Replace(overrides, "platform-team", "", 1),
		} {
			_, err := bound.ReadOverrides([]byte(bad))
			if !errors.Is(err, bound.ErrOverrides) || !strings.Contains(err.Error(), "kafka/my-cluster Kafka rolling-restart") {
				t.Errorf("%s: %v", bad, err)
			}
		}
		twice := "[" + strings.Trim(overrides, "[]") + "," + strings.Trim(overrides, "[]") + "]"
		if _, err := bound.ReadOverrides([]byte(twice)); err == nil || !strings.Contains(err.Error(), "entries 0 and 1") {
			t.Errorf("two entries for one pair: %v", err)
		}
	})

	t.Run("same-kind-two-operations-differ", func(t *testing.T) {
		a := bound.Resolve("c", "KafkaTopic", bound.ConfigChange, healthy(t), nil)
		b := bound.Resolve("c", "KafkaTopic", bound.RollingRestart, healthy(t), nil)
		if seconds(t, a) == seconds(t, b) {
			t.Errorf("both are %d", seconds(t, a))
		}
	})

	t.Run("healthy-defaults", func(t *testing.T) {
		for _, kind := range []string{"Kafka", "KafkaTopic", "KafkaUser"} {
			for _, op := range bound.Operations() {
				r := bound.Resolve("c", kind, op, healthy(t), nil)
				if !r.Seconds.IsKnown() && r.Seconds.Missing() == "" {
					t.Errorf("%s %s: unknown, and it does not say why", kind, op)
				}
				t.Logf("%s %s: %s", kind, op, r.Derivation)
			}
		}
	})
}

// healthy has the defaults of Strimzi 1.4.0 and Kafka 4.4.0, with three brokers.
func healthy(t *testing.T) bound.Timings {
	t.Helper()
	out := bound.Timings{}
	for name, n := range map[string]int{
		bound.OperatorInterval: 120, bound.OperatorTimeout: 300, bound.TopicInterval: 120,
		bound.UserInterval: 120, bound.UserTimeout: 300, bound.AdminTimeout: 60,
		bound.GracePeriod: 30, bound.ReplicaLag: 30, bound.Brokers: 3,
	} {
		f, err := graph.Known(n, "design/bound-derivations.md")
		if err != nil {
			t.Fatal(err)
		}
		out[name] = f
	}
	return out
}

func seconds(t *testing.T, r bound.Result) int {
	t.Helper()
	v, ok := r.Seconds.Value()
	if !ok {
		t.Fatalf("the bound is unknown: %s", r.Derivation)
	}
	n, err := strconv.Atoi(v.(json.Number).String())
	if err != nil {
		t.Fatal(err)
	}
	return n
}
