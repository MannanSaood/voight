// Package s03 runs operations and faults on a cluster with six brokers and three
// controllers, while an application writes and reads.
package s03

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/scale"
)

func TestCases(t *testing.T) {
	var r *live.Replay
	t.Run("no-message-lost", func(t *testing.T) {
		live.Needed(t)
		b, err := json.Marshal(scale.Start(scale.Size{Brokers: 6, Controllers: 3, Topics: 40, Partitions: 12, Users: 10, Heap: "384m"}))
		if err != nil {
			t.Fatal(err)
		}
		start := filepath.Join(t.TempDir(), "start.json")
		if err := os.WriteFile(start, b, 0o600); err != nil {
			t.Fatal(err)
		}
		r = live.Sequence(t, live.Build(t, "replay"), "run", "--sequence", "tests/S03/live/sequence.json", "--faults", "tests/S03/live/faults.json", "--start", start)
		for _, x := range r.Invariants {
			fmt.Printf("%s: %s\n", x.Name, x.Result)
			if x.Result == invariants.Broken {
				t.Errorf("%s is broken: %v", x.Name, x.Evidence)
			}
		}
	})
	t.Run("every-fault-had-an-effect", func(t *testing.T) {
		if r == nil {
			live.Needed(t)
			t.Fatal("the run has no result")
		}
		if len(r.Effects) != 2 {
			t.Errorf("%d effects", len(r.Effects))
		}
		for _, e := range r.Effects {
			if n, known := e.Affected.Value(); !known || fmt.Sprint(n) == "0" || !e.Removed {
				t.Errorf("%+v", e)
			}
		}
	})
	t.Run("zero-differences-at-the-end", func(t *testing.T) {
		if r == nil {
			live.Needed(t)
			t.Fatal("the run has no result")
		}
		if r.Exit != 0 || r.Summary.DivergencesAtEnd == nil || len(r.Summary.DivergencesAtEnd) > 0 {
			t.Errorf("exit %d, %+v", r.Exit, r.Summary)
		}
	})
}
