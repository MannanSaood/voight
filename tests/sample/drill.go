package sample

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

// Restored is the healthy cluster after a restore that worked: a new CA, new
// pods and a consumer that started after them.
func Restored() *snapshot.Snapshot {
	s := fixture.Healthy()
	made := fixture.At.Add(30 * time.Minute)
	s.Cluster.TakenAt = fixture.At.Add(time.Hour)
	chain := fixture.Chain(made, fixture.At.AddDate(1, 0, 0))
	chain[0].Serial, chain[1].Serial = "12", "11"
	fixture.SetChain(s, snapshot.Got(chain))
	fixture.EditPods(s, func(p []snapshot.Pod) []snapshot.Pod {
		return append(p[:len(p)-1], fixture.Consumer("orders-app", "10.0.1.20", snapshot.ViaVolume, made.Add(10*time.Minute)))
	})
	return s
}

// Messages gives a drill whose messages are all back, except the two that were
// written after the backup.
func Messages() equivalence.Messages {
	return equivalence.Messages{BeforeBackup: []string{"m1", "m2", "m3"}, AfterBackup: []string{"m4", "m5"}, Found: snapshot.Got([]string{"m1", "m2", "m3"})}
}

// Log is the log of a drill in which each stage took a minute.
func Log(last string) []drill.Stage {
	var out []drill.Stage
	for i, name := range drill.Names() {
		at := fixture.At.Add(time.Duration(i) * time.Minute)
		out = append(out, drill.Stage{Name: name, StartedAt: at, EndedAt: at.Add(time.Minute), Result: drill.Done, Proof: "seen"})
	}
	out[4].Result = last
	return out
}

// Save writes files as JSON into a new directory.
func Save(t *testing.T, files map[string]any) string {
	t.Helper()
	dir := t.TempDir()
	for name, v := range files {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}
