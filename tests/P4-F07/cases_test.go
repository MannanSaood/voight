// Package p4f07 holds the acceptance cases for P4-F07. They use the files of a
// handwritten shadow run and the real command. One runs an upgrade on a
// disposable cluster.
package p4f07

import (
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/plan/report"
	"github.com/MannanSaood/voight/src/plan/rollback"
	"github.com/MannanSaood/voight/src/plan/shadow"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "plan.exe")
	command := sync.OnceValue(func() string { // only the cases that need it wait for it
		if out, err := exec.Command("go", "build", "-o", exe, "../../src/cmd/plan").CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return exe
	})
	t.Run("real-upgrade-complete-bundle", func(t *testing.T) {
		live.Needed(t)
		plan := live.Build(t, "plan")
		original := sample.At("1.3.1", "4.3.2")
		p := sample.Plan(t, original, sample.Target("1.37.0", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.4.0"}), sample.Facts(t))
		in, dir, out := sample.Save(t, map[string]any{"plan.json": p, "snapshot.json": original}), live.Dir(t, "shadow"), live.Dir(t, "report")
		if code, _ := plan.Run(t, "shadow", "--plan", filepath.Join(in, "plan.json"), "--from-snapshot", filepath.Join(in, "snapshot.json"), "--out", dir, "--with-rollback", "--max-wait", "900"); code != 0 {
			t.Errorf("shadow: exit %d", code)
		}
		code, page := plan.Run(t, "report", "--run", dir, "--out", out)
		if code != 0 {
			t.Fatalf("report: exit %d", code)
		}
		contains(t, page, ": go", "has no way back")
		for _, s := range p.Steps {
			var cp checkpoint.Result
			live.Load(t, &cp, out, "checkpoint-"+s.ID+".json")
			if cp.Result != checkpoint.Met {
				t.Errorf("%s: %+v", s.ID, cp)
			}
		}
		var rb rollback.Result
		live.Load(t, &rb, out, "rollback-"+p.Steps[0].ID+".json")
		if rb.Result != rollback.Restored || rb.Data != rollback.Intact {
			t.Errorf("%+v", rb)
		}
	})

	// good is a run in which everything went well.
	p := sample.Upgrade(t)
	strimzi, kafka := p.Steps[0], p.Steps[1]
	point := func(s build.Step, result string, why ...string) checkpoint.Result {
		return checkpoint.Result{Step: s.ID, Result: result, Reasons: append([]string{}, why...), Divergences: []string{}, UnverifiableNew: []string{}, Bound: "100 seconds",
			Identity: checkpoint.Identity{Before: []checkpoint.Edge{}, After: []checkpoint.Edge{}}, VersionsObserved: map[string]graph.Fact{}}
	}
	back := func(s build.Step, class graph.Reversibility, result string, differences ...string) rollback.Result {
		return rollback.Result{Step: s.ID, Claimed: class, Result: result, Reasons: []string{}, Differences: append([]string{}, differences...), Identity: []string{}, Data: rollback.Intact}
	}
	cpS, cpK, rbS := "checkpoint-"+strimzi.ID+".json", "checkpoint-"+kafka.ID+".json", "rollback-"+strimzi.ID+".json"
	good := func(change map[string]any) map[string]any {
		at := fixture.At
		files := map[string]any{"plan.json": p, "records.jsonl": map[string]any{},
			"shadow.json": shadow.Run{Plan: "plan.json", ShadowVersions: map[string]graph.Fact{}, Differences: shadow.Differences(fixture.Healthy()),
				Steps: []shadow.Step{{ID: strimzi.ID, StartedAt: &at, EndedAt: &at, Result: shadow.Done}, {ID: kafka.ID, StartedAt: &at, EndedAt: &at, Result: shadow.Done}}},
			cpS: point(strimzi, checkpoint.Met), cpK: point(kafka, checkpoint.Met), rbS: back(strimzi, graph.Reversible, rollback.Restored)}
		maps.Copy(files, change)
		return files
	}

	t.Run("failed-checkpoint-no-go", func(t *testing.T) {
		// The command, once for each verdict. The rest calls what it calls.
		gap := good(nil)
		delete(gap, cpS)
		for code, f := range []map[string]any{good(nil), good(map[string]any{cpS: point(strimzi, checkpoint.NotMet, "x")}), gap} {
			if got, text := run(t, command(), sample.Save(t, f), filepath.Join(t.TempDir(), "out")); got != code || !strings.HasPrefix(text, "# Upgrade plan") {
				t.Errorf("exit %d, want %d: %s", got, code, text)
			}
		}
		page := write(t, good(map[string]any{cpS: point(strimzi, checkpoint.NotMet, "strimzi runs 1.3.1")}), 1)
		contains(t, page, ": no-go", "was not met: strimzi runs 1.3.1")
	})

	t.Run("failed-rollback-no-go", func(t *testing.T) {
		page := write(t, good(map[string]any{rbS: back(strimzi, graph.Reversible, rollback.NotRestored, "offset.orders.0")}), 1)
		contains(t, page, ": no-go", "did not restore the state: offset.orders.0")
	})

	t.Run("missing-evidence-incomplete", func(t *testing.T) {
		for _, name := range []string{cpS, cpK, rbS, "shadow.json"} {
			f := good(nil)
			delete(f, name)
			contains(t, write(t, f, 2), ": incomplete")
		}
		for name, change := range map[string]map[string]any{
			"unknown checkpoint":     {cpK: point(kafka, checkpoint.Unknown, "not read")},
			"unknown rollback":       {rbS: back(strimzi, graph.Reversible, rollback.Unknown)},
			"rollback not attempted": {rbS: back(strimzi, graph.Reversible, rollback.NotAttempted)},
		} {
			if page := write(t, good(change), 2); !strings.Contains(page, ": incomplete") {
				t.Errorf("%s: %s", name, page)
			}
		}
		// Files for a step that the log calls failed do not make up for it.
		f := good(nil)
		log := f["shadow.json"].(shadow.Run)
		log.Steps[1].Result = shadow.Failed
		contains(t, write(t, f, 2), "Step "+kafka.ID+" was not finished on the shadow: failed")
		// Records are listed as unknown, and no step depends on them.
		f = good(nil)
		delete(f, "records.jsonl")
		contains(t, write(t, f, 0), "the records of the shadow run were not kept")
		// A file about another step is not evidence.
		dir := sample.Save(t, good(map[string]any{cpS: point(kafka, checkpoint.Met)}))
		if code, _ := run(t, command(), dir, filepath.Join(t.TempDir(), "out")); code != 2 {
			t.Errorf("exit %d", code)
		}
	})

	t.Run("one-way-called-out", func(t *testing.T) {
		page := write(t, good(nil), 0)
		contains(t, page, "**Step 2, "+kafka.ID+", has no way back.**", "docs/restore.md", "There is no way back (one-way)", "not checked by a person", "kafka-versions.yaml")
		order := []string{"## Steps", "## One-way steps", "## How the shadow was unlike the original", "## Not known", "## Facts", "## Commands"}
		for i := 1; i < len(order); i++ {
			if strings.Index(page, order[i-1]) >= strings.Index(page, order[i]) {
				t.Errorf("%s does not come before %s", order[i-1], order[i])
			}
		}
		if n := strings.Count(page[:strings.Index(page, order[2])], "\n"); n > 50 {
			t.Errorf("the first part has %d lines", n)
		}
	})

	t.Run("no-secret-in-bundle", func(t *testing.T) {
		const secret = "hunter2-do-not-print"
		f := good(map[string]any{"kubectl-output.json": secret})
		if page := write(t, f, 0); strings.Contains(page, secret) {
			t.Error("the secret is in the report")
		}
		dir, out := sample.Save(t, good(map[string]any{"records.jsonl": "-----BEGIN PRIVATE KEY-----"})), filepath.Join(t.TempDir(), "out")
		code, text := run(t, command(), dir, out)
		if _, err := os.Stat(out); code != 2 || err == nil || !strings.Contains(text, "content of a key") {
			t.Errorf("exit %d, %v, %q", code, err, text)
		}
	})

	t.Run("healthy-empty-plan-go", func(t *testing.T) {
		empty := sample.Plan(t, fixture.Healthy(), sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0"}), sample.Facts(t))
		contains(t, write(t, map[string]any{"plan.json": empty}, 0), ": go", "Nothing has to change.")
	})
}

// write makes a bundle, checks its exit code and its files, and returns the page.
func write(t *testing.T, f map[string]any, want int) string {
	t.Helper()
	dir, out := sample.Save(t, f), filepath.Join(t.TempDir(), "out")
	e, err := report.Write(dir, out, sample.Facts(t))
	if err != nil {
		t.Fatal(err)
	}
	if e.ExitCode() != want {
		t.Fatalf("exit %d, want %d: %s", e.ExitCode(), want, e.Page())
	}
	b, err := os.ReadFile(filepath.Join(out, "evidence.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches("../../contracts/evidence.schema.json", b); err != nil {
		t.Error(err)
	}
	for name := range f {
		if _, err := os.Stat(filepath.Join(out, name)); (err == nil) != (name != "kubectl-output.json") {
			t.Errorf("%s in the bundle: %v", name, err)
		}
	}
	page, err := os.ReadFile(filepath.Join(out, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := report.Write(dir, out, sample.Facts(t)); err == nil {
		t.Error("a bundle was written over an earlier one")
	}
	return string(page)
}

func contains(t *testing.T, page string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(page, p) {
			t.Errorf("%q is not in\n%s", p, page)
		}
	}
}

func run(t *testing.T, bin, dir, out string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, "report", "--run", dir, "--out", out)
	text, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), string(text)
}
