// Package p3f02 holds the acceptance cases for P3-F02. Three of them test the
// runner on a simulated cluster. No fault has been injected into a real one.
package p3f02

import (
	"context"
	"slices"
	"testing"

	"totem/src/graph"
	"totem/src/replay"
	"totem/tests/fixture"
	"totem/tests/simulated"
)

func TestCases(t *testing.T) {
	fixture.Live(t, "api-conflict", "api-throttle", "api-timeout", "watch-drop", "webhook-fail", "lease-expire",
		"broker-kill", "slow-isr", "network-partition", "node-loss")

	kill := []replay.Fault{{ID: "f", Type: "broker-kill", At: replay.At{Operation: "x", When: "during"}, DurationSeconds: 10}}

	t.Run("no-effect-is-an-error", func(t *testing.T) {
		for _, x := range []struct {
			affected graph.Fact
			exit     int
		}{{fixture.Known(3), 0}, {fixture.Known(0), 2}, {fixture.Unknown(graph.NoEngineSignal, "effect"), 2}} {
			c := simulated.New()
			c.Effects = map[string]graph.Fact{"f": x.affected}
			if r := c.Runner(t, kill, simulated.Op("x", "config-change")).Run(context.Background()); r.Exit != x.exit {
				t.Errorf("%+v: exit %d, want %d", x.affected, r.Exit, x.exit)
			}
		}
	})

	t.Run("same-seed-same-target", func(t *testing.T) {
		target := func(seed int64) string {
			c := simulated.New()
			r := c.Runner(t, kill, simulated.Op("x", "config-change"))
			r.RunSeed = seed
			r.Run(context.Background())
			return c.Targets["f"]
		}
		seen := map[string]bool{}
		for seed := range int64(30) {
			a, b := target(seed), target(seed)
			if a == "" || a != b {
				t.Fatalf("seed %d chose %q and then %q", seed, a, b)
			}
			seen[a] = true
		}
		if len(seen) != 3 {
			t.Errorf("30 seeds chose only %v", seen)
		}
		names := []string{"a", "b", "c", "d"}
		first, _ := replay.Choose(7, "f", names)
		slices.Reverse(names)
		if second, _ := replay.Choose(7, "f", names); first != second {
			t.Error("the order of the names changed the choice")
		}
	})

	fixture.Live(t, "fault-removed-after-run", "foreign-cluster-refused", "healthy-run-without-faults")
}
