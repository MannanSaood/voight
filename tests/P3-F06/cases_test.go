// Package p3f06 holds the acceptance cases for P3-F06. What each failure is, and
// why it was chosen, is in reproductions/README.md.
package p3f06

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/replay/detectability"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
)

func TestCases(t *testing.T) {
	for _, name := range []string{"mixed-replica-counts", "invalid-maintenance-window", "unrenewed-certificate"} {
		in := func(file string) string { return fixture.Path("reproductions", name, file) }
		options := func(sequence, start string) []string {
			out := []string{"--bounds", in("bounds.json"), "--sequence", sequence}
			if _, err := os.Stat(start); err == nil {
				out = append(out, "--start", start)
			}
			return out
		}

		t.Run(name+"-reproduced", func(t *testing.T) {
			live.Needed(t)
			bin := live.Build(t, "replay")
			if _, err := os.Stat(in("replay.json")); err != nil {
				// The file can only be made on a real cluster. A person looks at it
				// and commits it, so this run does not pass.
				r := live.Sequence(t, bin, "recorded", options(in("sequence.json"), in("start.json"))...)
				bin.Run(t, "save", "--run", r.Dir, "--out", live.Dir(t, "replay.json"))
				t.Skip("NOT RUN: there was no replay file, and one was recorded")
			}
			if code, out := bin.Run(t, "file", in("replay.json"), "--bounds", in("bounds.json"), "--times", "3", "--out", live.Dir(t, "runs")); code != 0 || !strings.Contains(out, "reproduced 3 of 3") {
				t.Errorf("exit %d", code)
			}
		})

		// The same operation without the cause, held to the same bound. Without
		// this, a bound that is too short would look like a failure.
		t.Run(name+"-control-is-healthy", func(t *testing.T) {
			live.Needed(t)
			sequence := in("sequence.json")
			if name == "mixed-replica-counts" {
				sequence = fixture.Path("tests", "P3-F05", "live", "control.json") // the same partition, and three replicas
			}
			live.Sequence(t, live.Build(t, "replay"), "control", options(sequence, in("control-start.json"))...).Healthy(t)
		})

		t.Run(name+"-has-detectability", func(t *testing.T) {
			b, err := os.ReadFile(in("replay.json"))
			if err != nil {
				t.Skip("NOT RUN: the failure has not been reproduced")
			}
			file, err := replay.Read(b)
			if err != nil {
				t.Fatal(err)
			}
			var saved struct {
				Results []detectability.Result `json:"results"`
			}
			live.Load(t, &saved, in("detectability.json"))
			broken := 0
			for _, x := range file.Expected {
				if x.Result != invariants.Broken {
					continue
				}
				if broken >= len(saved.Results) || x.Detectability == nil || saved.Results[broken].Result != *x.Detectability {
					t.Fatalf("detectability.json does not match the replay file: %+v", saved)
				}
				broken++
			}
			if broken == 0 {
				t.Error("nothing is broken in this file, so it shows no failure")
			}
		})
	}

	t.Run("healthy-twenty-runs", func(t *testing.T) {
		live.Needed(t)
		bin := live.Build(t, "replay")
		alarms := 0
		for i := range 20 {
			r := live.Sequence(t, bin, fmt.Sprint("run-", i+1), "--sequence", "tests/P3-F05/live/control.json")
			alarms += len(r.Summary.Alarms)
			r.Healthy(t)
		}
		fmt.Printf("false positives in 20 healthy runs: %d\n", alarms)
	})
}
