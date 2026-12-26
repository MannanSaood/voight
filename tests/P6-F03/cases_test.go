// Package p6f03 holds the acceptance cases for P6-F03. They use the files of a
// handwritten drill and the real command. One runs a drill on disposable
// clusters.
package p6f03

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/sample"
)

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "restore.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/restore").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	t.Run("end-to-end-restored", func(t *testing.T) {
		live.Needed(t)
		dir := live.Dir(t, "drill")
		code, page := live.Build(t, "restore").Run(t, "run", "--file", "tests/P6-F01/live/drill.json", "--out", dir)
		if code != 0 {
			t.Fatalf("exit %d", code)
		}
		contains(t, page, "# Restore drill: restored", "Differences: 0", "10 messages that were written after the backup are gone")
	})

	t.Run("missing-acl-not-restored", func(t *testing.T) {
		after := sample.Restored()
		fixture.EditACLs(after, func(a []snapshot.ACL) []snapshot.ACL { return a[1:] })
		page := write(t, bin, files(after, sample.Log(drill.Done)), 1)
		contains(t, page, "# Restore drill: not restored", "Differences: 1", "acl.allow:read:topic:literal:orders", "2 messages that were written after the backup are gone")
	})

	t.Run("failed-stage-still-reports", func(t *testing.T) {
		log := sample.Log(drill.Done)[:2]
		log[1].Result, log[1].Proof = drill.Failed, "the backup command ended with exit code 1"
		f := files(nil, log)
		delete(f, "after.json")
		delete(f, "messages.json")
		contains(t, write(t, bin, f, 1), "# Restore drill: not restored", "stage backup failed", "Restore time unknown.")
	})

	t.Run("unknown-offset-unknown", func(t *testing.T) {
		after := sample.Restored()
		groups, _, _ := after.Observed.Groups.Get()
		commits, _, _ := groups[0].Commits.Get()
		commits[0].Offset = fixture.Unknown(graph.Permission, "offset")
		contains(t, write(t, bin, files(after, sample.Log(drill.Done)), 2), "# Restore drill: unknown", "offset.orders.0", "not read: the verifier has no permission")
	})

	t.Run("no-secret-in-report", func(t *testing.T) {
		const secret = "hunter2-do-not-print"
		log := sample.Log(drill.Done)
		log[1].Proof = "wrote " + secret
		f := files(sample.Restored(), log)
		f["backup-output.json"] = secret
		if page := write(t, bin, f, 0); strings.Contains(page, secret) {
			t.Error("the secret is in the report")
		}
		// A key in the data itself stops the report.
		after := sample.Restored()
		fixture.SetConfig(after, "x", "-----BEGIN PRIVATE KEY-----", snapshot.SourceTopic)
		dir := sample.Save(t, files(after, sample.Log(drill.Done)))
		code, out := run(t, bin, "report", "--run", dir)
		for _, name := range []string{"report.md", "report.json", "equivalence.json"} {
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				t.Errorf("%s was written", name)
			}
		}
		if code != 2 || strings.Contains(out, "BEGIN") || !strings.Contains(out, "content of a key") {
			t.Errorf("exit %d, %q", code, out)
		}
	})

	t.Run("healthy-page-has-zero-differences", func(t *testing.T) {
		page := write(t, bin, files(sample.Restored(), sample.Log(drill.Done)), 0)
		contains(t, page, "# Restore drill: restored", "Differences: 0", "Restore time: 120 seconds", "a disposable cluster with little data and no real load", "Accepted changes: 3")
		if n := strings.Count(page[:strings.Index(page, "\n{")], "\n"); n > 50 {
			t.Errorf("%d lines, too long for one page", n)
		}
	})
}

func files(after *snapshot.Snapshot, stages []drill.Stage) map[string]any {
	return map[string]any{"before.json": fixture.Healthy(), "after.json": after, "messages.json": sample.Messages(),
		"log.json": drill.Log{Stages: stages, Versions: replay.Versions{Kubernetes: fixture.Known("1.34.0"), Strimzi: fixture.Known("1.4.0"), Kafka: fixture.Known("4.4.0"), Images: map[string]graph.Fact{}}}}
}

// write runs the command, checks its exit code and both files, and returns the
// page and the JSON.
func write(t *testing.T, bin string, f map[string]any, want int) string {
	t.Helper()
	dir := sample.Save(t, f)
	code, out := run(t, bin, "report", "--run", dir)
	if code != want {
		t.Fatalf("exit %d, want %d: %s", code, want, out)
	}
	page, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches("../../contracts/restore-report.schema.json", b); err != nil {
		t.Error(err)
	}
	return string(page) + string(b)
}

func contains(t *testing.T, page string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(page, p) {
			t.Errorf("%q is not in\n%s", p, page)
		}
	}
}

func run(t *testing.T, bin string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), string(out)
}
