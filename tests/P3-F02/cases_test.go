// Package p3f02 holds the acceptance cases for P3-F02. Three of them test the
// runner on a simulated cluster. The rest run on a disposable one.
package p3f02

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/simulated"
)

func TestCases(t *testing.T) {
	// The faults of each file share one run.
	groups := map[string][]string{
		"api":     {"api-conflict", "api-throttle", "api-timeout", "watch-drop", "webhook-fail", "lease-expire"},
		"cluster": {"broker-kill", "slow-isr", "network-partition", "node-loss"},
	}
	var bin live.Command
	if live.On() {
		bin = live.Build(t, "replay")
	}
	runs := map[string]*live.Replay{}
	for _, group := range []string{"api", "cluster"} {
		for _, name := range groups[group] {
			t.Run(name, func(t *testing.T) {
				live.Needed(t)
				if _, tried := runs[group]; !tried {
					runs[group] = nil
					runs[group] = live.Sequence(t, bin, group, "--sequence", "tests/P3-F02/live/"+group+"-sequence.json", "--faults", "tests/P3-F02/live/"+group+"-faults.json")
				}
				run := runs[group]
				if run == nil {
					t.Fatal("the run has no result")
				}
				i := slices.IndexFunc(run.Effects, func(e replay.Effect) bool { return e.Fault == name })
				if i < 0 {
					t.Fatalf("the fault was not injected: %v", run.Summary.Reasons)
				}
				n, known := run.Effects[i].Affected.Value()
				if !known || fmt.Sprint(n) == "0" {
					t.Errorf("no effect: %+v", run.Effects[i])
				}
			})
		}
	}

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

	t.Run("fault-removed-after-run", func(t *testing.T) {
		live.Needed(t)
		for group, faults := range groups {
			run := runs[group]
			if run == nil {
				t.Errorf("the run with the %s faults has no result", group)
				continue
			}
			if len(run.Effects) != len(faults) || run.Summary.DivergencesAtEnd == nil || len(run.Summary.DivergencesAtEnd) > 0 {
				t.Errorf("%s: %d effects, %+v", group, len(run.Effects), run.Summary)
			}
			for _, e := range run.Effects {
				if !e.Removed {
					t.Errorf("fault %s was not removed", e.Fault)
				}
			}
		}
	})
	t.Run("foreign-cluster-refused", live.ForeignRefused)
	t.Run("healthy-run-without-faults", func(t *testing.T) {
		live.Needed(t)
		live.Sequence(t, bin, "none", "--sequence", "tests/P3-F02/live/no-faults.json").Healthy(t)
	})
}
