// Package p4f03 holds the acceptance cases for P4-F03.
package p4f03

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/shadow"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/sample"
)

type lab struct {
	fail string
	err  error
	did  []string
}

func (l *lab) Do(_ context.Context, s build.Step) error {
	l.did = append(l.did, s.ID)
	if s.ID == l.fail {
		return l.err
	}
	return nil
}

func TestCases(t *testing.T) {
	// The original is written by hand, so there is nothing that could be contacted
	// but this trap: whoever looks for a cluster on this machine finds it first.
	var dir, printed string
	var original *snapshot.Snapshot
	var contacts atomic.Int64
	code := -1
	t.Run("one-step-upgrade-done", func(t *testing.T) {
		live.Needed(t)
		trap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { contacts.Add(1) }))
		defer trap.Close()
		config := filepath.Join(t.TempDir(), "config")
		text := fmt.Sprintf(`{"apiVersion":"v1","kind":"Config","current-context":"o","clusters":[{"name":"o","cluster":{"server":%q}}],"contexts":[{"name":"o","context":{"cluster":"o"}}]}`, trap.URL)
		if err := os.WriteFile(config, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("KUBECONFIG", config)

		original = sample.At("1.3.1", "4.3.2")
		p := sample.Plan(t, original, sample.Target("1.37.0", map[string]string{build.Strimzi: "1.4.0"}), sample.Facts(t))
		in := sample.Save(t, map[string]any{"plan.json": p, "snapshot.json": original})
		dir = live.Dir(t, "shadow")
		code, printed = live.Build(t, "plan").Run(t, "shadow", "--plan", filepath.Join(in, "plan.json"), "--from-snapshot", filepath.Join(in, "snapshot.json"), "--out", dir, "--max-wait", "900")
		if code != 0 {
			t.Fatalf("exit %d", code)
		}
		var run shadow.Run
		live.Load(t, &run, dir, "shadow.json")
		if len(run.Steps) != 1 || run.Steps[0].Result != shadow.Done {
			t.Errorf("%+v", run.Steps)
		}
	})

	// On a stand-in for the shadow, because this is a rule of the runner.
	t.Run("failed-step-stops-run", func(t *testing.T) {
		p := sample.Upgrade(t)
		run := func(l *lab, goOn bool) []string {
			steps, err := shadow.Steps(context.Background(), p, l, func(build.Step) bool { return goOn }, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			var out []string
			for _, s := range steps {
				if (s.StartedAt != nil) != (s.Result != shadow.NotRun) || (s.EndedAt != nil) != (s.StartedAt != nil) {
					t.Errorf("%+v", s)
				}
				out = append(out, s.Result)
			}
			return out
		}
		first := p.Steps[0].ID
		for name, x := range map[string]struct {
			lab  *lab
			goOn bool
			want []string
			did  int
		}{
			"all good":                {&lab{}, true, []string{shadow.Done, shadow.Done}, 2},
			"a step fails":            {&lab{fail: first, err: errors.New("no")}, true, []string{shadow.Failed, shadow.NotRun}, 1},
			"a checkpoint is not met": {&lab{}, false, []string{shadow.Done, shadow.NotRun}, 1},
			"a step cannot be done":   {&lab{fail: first, err: shadow.ErrNotHere}, true, []string{shadow.NotRun, shadow.Done}, 2},
		} {
			if got := run(x.lab, x.goOn); !slices.Equal(got, x.want) || len(x.lab.did) != x.did {
				t.Errorf("%s: %v, did %v", name, got, x.lab.did)
			}
		}
		p.Verdict = build.Incomplete
		l := &lab{}
		if _, err := shadow.Steps(context.Background(), p, l, func(build.Step) bool { return true }, time.Now); err == nil || len(l.did) > 0 {
			t.Error("an incomplete plan was run")
		}
	})

	after := func(name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) {
			live.Needed(t)
			if code < 0 || dir == "" {
				t.Fatal("the shadow did not run")
			}
			f(t)
		})
	}
	after("differences-listed", func(t *testing.T) {
		var run shadow.Run
		live.Load(t, &run, dir, "shadow.json")
		have := map[string]bool{}
		for _, d := range run.Differences {
			have[d.What] = d.MattersFor != ""
		}
		for _, what := range []string{"machines", "brokers", "storage", "load", "network policy", "data volume", "certificates", "listeners", "node pools"} {
			if !have[what] {
				t.Errorf("%s is not listed", what)
			}
		}
	})
	after("original-never-contacted", func(t *testing.T) {
		if n := contacts.Load(); n != 0 {
			t.Errorf("%d requests went to the cluster that this machine has configured", n)
		}
	})
	after("shadow-removed", func(t *testing.T) {
		out, err := exec.Command("docker", "ps", "--all", "--filter", "name=voight-lab-", "--format", "{{.Names}}").CombinedOutput()
		if err != nil || len(out) > 0 || !strings.Contains(printed, ": removed") {
			t.Errorf("%v: %s", err, out)
		}
	})
	after("healthy-start-zero-divergence", func(t *testing.T) {
		f, err := os.Open(filepath.Join(dir, "before.json"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		s, err := snapshot.Read(f)
		if err != nil {
			t.Fatal(err)
		}
		r, err := report.Build(s, report.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if v, _ := s.Cluster.StrimziVersion.Value(); len(r.Divergences) > 0 || v != "1.3.1" {
			t.Errorf("Strimzi %v, %d differences", v, len(r.Divergences))
		}
	})
}
