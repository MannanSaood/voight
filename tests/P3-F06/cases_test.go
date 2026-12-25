// Package p3f06 holds the acceptance cases for P3-F06. Two of the three wanted
// failures are not reproduced, see design/reproduction-candidates.md.
package p3f06

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"voight/src/replay/detectability"
	"voight/tests/fixture"
	"voight/tests/live"
)

func TestCases(t *testing.T) {
	const name = "mixed-replica-counts"
	file := fixture.Path("reproductions", name, "replay.json")
	t.Run(name+"-reproduced", func(t *testing.T) {
		live.Needed(t)
		replay := live.Build(t, "replay")
		if code, out := replay.Run(t, "file", file, "--times", "3", "--out", live.Dir(t, "runs")); code != 0 || !strings.Contains(out, "reproduced 3 of 3") {
			t.Errorf("exit %d", code)
		}
		// The same move, but with three replicas.
		live.Sequence(t, replay, "control", "--sequence", "tests/P3-F05/live/control.json").Healthy(t)
	})
	t.Run(name+"-has-detectability", func(t *testing.T) {
		if _, err := os.Stat(file); err != nil {
			t.Skip("NOT RUN: the failure has not been reproduced")
		}
		var saved struct {
			Results []detectability.Result `json:"results"`
		}
		live.Load(t, &saved, fixture.Path("reproductions", name, "detectability.json"))
		if len(saved.Results) == 0 || saved.Results[0].Result == "" {
			t.Errorf("%+v", saved)
		}
	})
	for _, name := range []string{"removed-replicas-field", "unrenewed-certificate"} {
		for _, what := range []string{"-reproduced", "-has-detectability"} {
			t.Run(name+what, func(t *testing.T) {
				t.Skip("NOT RUN: no operation can express this failure, see design/reproduction-candidates.md")
			})
		}
	}

	t.Run("healthy-twenty-runs", func(t *testing.T) {
		live.Needed(t)
		replay := live.Build(t, "replay")
		alarms := 0
		for i := range 20 {
			r := live.Sequence(t, replay, fmt.Sprint("run-", i+1), "--sequence", "tests/P3-F05/live/control.json")
			alarms += len(r.Summary.Alarms)
			r.Healthy(t)
		}
		fmt.Printf("false positives in 20 healthy runs: %d\n", alarms)
	})
}
