// Package p6f01 holds the acceptance cases for P6-F01.
package p6f01

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/sample"
)

type lab struct{ did []string }

func (l *lab) Do(_ context.Context, stage string) (string, error) {
	l.did = append(l.did, stage)
	if stage == drill.Backup {
		return "", errors.New("the backup command ended with exit code 1")
	}
	return "seen", nil
}

func TestCases(t *testing.T) {
	var dir, printed string
	var log drill.Log
	const secret = "hunter2-do-not-print"
	t.Run("five-stages-in-order", func(t *testing.T) {
		live.Needed(t)
		// The test's backup command also writes a file that its owner cannot read,
		// and prints nothing of it. A harness that looked would fail or leak.
		var f map[string]any
		live.Load(t, &f, "live", "drill.json")
		f["backup"] = []string{"bash", "-c", `bash fixtures/drill/backup.sh && echo "` + secret + `" >"$VOIGHT_BACKUP_DIR/secret" && chmod 000 "$VOIGHT_BACKUP_DIR/secret"`}
		in := sample.Save(t, map[string]any{"drill.json": f})
		dir = live.Dir(t, "drill")
		var code int
		code, printed = live.Build(t, "restore").Run(t, "drill", "--file", filepath.Join(in, "drill.json"), "--out", dir)
		live.Load(t, &log, dir, "log.json")
		var names []string
		for _, s := range log.Stages {
			names = append(names, s.Name)
			if s.Result != drill.Done || s.Proof == "" || !s.EndedAt.After(s.StartedAt) {
				t.Errorf("%+v", s)
			}
		}
		if code != 0 || !slices.Equal(names, drill.Names()) {
			t.Errorf("exit %d, %v", code, names)
		}
	})
	after := func(name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) {
			live.Needed(t)
			if len(log.Stages) < 3 {
				t.Fatal("the drill did not get this far")
			}
			f(t)
		})
	}
	after("destroy-proved", func(t *testing.T) {
		if s := log.Stages[2]; s.Result != drill.Done || !strings.Contains(s.Proof, "its credential gets no answer") {
			t.Errorf("%+v", s)
		}
	})

	// On a stand-in for the clusters, because this is a rule of the runner.
	t.Run("failed-backup-stops-before-destroy", func(t *testing.T) {
		limits := map[string]int64{}
		for _, s := range drill.Names() {
			limits[s] = 60
		}
		l := &lab{}
		stages := drill.Run(context.Background(), l, limits, time.Now)
		if !slices.Equal(l.did, []string{drill.Seed, drill.Backup}) || stages[1].Result != drill.Failed || drill.ExitCode(stages) != 1 {
			t.Errorf("did %v, %+v", l.did, stages)
		}
	})

	t.Run("foreign-cluster-refused", live.ForeignRefused)
	after("backup-contents-not-read", func(t *testing.T) {
		if strings.Contains(printed, secret) {
			t.Error("the secret was printed")
		}
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			b, err := os.ReadFile(filepath.Join(dir, f.Name()))
			if err != nil || strings.Contains(string(b), secret) {
				t.Errorf("%s: %v", f.Name(), err)
			}
		}
	})
	after("healthy-before-backup", func(t *testing.T) {
		f, err := os.Open(filepath.Join(dir, "before.json"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		s, err := snapshot.Read(f)
		if err != nil {
			t.Fatal(err)
		}
		if r, err := report.Build(s, report.Options{}); err != nil || len(r.Divergences) > 0 {
			t.Errorf("%v, %+v", err, r)
		}
	})
}
