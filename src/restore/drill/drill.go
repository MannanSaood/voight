// Package drill runs the stages of a restore drill in order, and stops when one
// of them does not succeed. It has no way to reach a real cluster yet.
package drill

import (
	"context"
	"fmt"
	"time"

	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/replay"
)

const (
	Seed    = "seed"
	Backup  = "backup"
	Destroy = "destroy"
	Restore = "restore"
	Settle  = "settle"

	Done    = "done"
	Failed  = "failed"
	Unknown = "unknown"
)

func Names() []string { return []string{Seed, Backup, Destroy, Restore, Settle} }

type Stage struct {
	Name      string    `json:"name"`
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at"`
	Result    string    `json:"result"`
	Proof     string    `json:"proof"`
}

type Log struct {
	Stages   []Stage         `json:"stages"`
	Versions replay.Versions `json:"versions"`
}

// File is the input of a drill. See contracts/drill.schema.json.
type File struct {
	Start  []map[string]any `json:"start"`
	State  map[string]any   `json:"state"`
	Backup []string         `json:"backup"`
	// Restore gets the new cluster only, and never the first one.
	Restore []string         `json:"restore"`
	Limits  map[string]int64 `json:"limits"` // seconds, by stage
}

func Read(b []byte) (File, error) {
	var f File
	return f, contract.Decode("drill.schema.json", b, &f)
}

func ReadLog(b []byte) (Log, error) {
	var l Log
	return l, contract.Decode("drill-log.schema.json", b, &l)
}

// Lab does the work of one stage on disposable clusters. It returns what proves
// that the stage happened. An empty proof means that it could not be shown.
type Lab interface {
	Do(ctx context.Context, stage string) (proof string, err error)
}

// Run returns the stages that were started. A stage without a proof is unknown,
// and stops the drill in the same way as one that failed.
func Run(ctx context.Context, lab Lab, limits map[string]int64, now func() time.Time) []Stage {
	var out []Stage
	for _, name := range Names() {
		s := Stage{Name: name, StartedAt: now().UTC(), Result: Done}
		limited, cancel := context.WithTimeout(ctx, time.Duration(limits[name])*time.Second)
		proof, err := lab.Do(limited, name)
		late := limited.Err()
		cancel()
		s.EndedAt, s.Proof = now().UTC(), proof
		switch {
		case late != nil:
			s.Result, s.Proof = Failed, fmt.Sprintf("the stage did not finish within its limit of %d seconds", limits[name])
		case err != nil:
			s.Result, s.Proof = Failed, err.Error()
		case proof == "":
			s.Result, s.Proof = Unknown, "nothing proves that this stage happened"
		}
		out = append(out, s)
		if s.Result != Done {
			break
		}
	}
	return out
}

// ExitCode is 0 if every stage finished, and otherwise 1.
func ExitCode(stages []Stage) int {
	if len(stages) == len(Names()) && stages[len(stages)-1].Result == Done {
		return 0
	}
	return 1
}
