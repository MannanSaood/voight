// Package p2f10 holds the acceptance cases for P2-F10. They run the built
// command. The inputs that are not from a live cluster are written by hand.
package p2f10

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"totem/src/snapshot"
	"totem/tests/contract"
	"totem/tests/fixture"
)

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "verify.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/verify").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}

	fixture.Live(t, "healthy-ten-runs-exit-0", "seed-1-exit-1", "seed-2-exit-1", "seed-3-exit-1", "seed-4-exit-1")

	t.Run("unreachable-exit-2", func(t *testing.T) {
		dir := t.TempDir()
		// Port 1 on this machine: nothing listens there.
		kube := write(t, dir, "kube.config", []byte(`{"apiVersion":"v1","kind":"Config","current-context":"c","clusters":[{"name":"c","cluster":{"server":"http://127.0.0.1:1"}}],"contexts":[{"name":"c","context":{"cluster":"c","user":"u"}}],"users":[{"name":"u","user":{}}]}`))
		kafka := write(t, dir, "kafka.json", []byte(`{"bootstrap":["127.0.0.1:1"]}`))
		code, stdout, stderr := run(t, bin, "--ci", "--namespace", "kafka", "--cluster", "c", "--kube-config", kube, "--kafka-config", kafka)
		if code != 2 || len(stdout) != 0 || !strings.Contains(stderr, "could not be read") {
			t.Errorf("exit %d, output %q, error %q", code, stdout, stderr)
		}
		// Bad options give the same code.
		for _, args := range [][]string{{"--ci"}, {"--nonsense"}, {"--from-snapshot", "missing.json"}, {"--from-snapshot", save(t, fixture.Healthy()), "--checks", "nonsense"}} {
			if code, _, stderr := run(t, bin, args...); code != 2 || stderr == "" {
				t.Errorf("%v: exit %d, %q", args, code, stderr)
			}
		}
	})

	t.Run("in-flight-exit-0", func(t *testing.T) {
		s := fixture.Seed(fixture.Healthy(), 1)
		topics, _, _ := s.Declared.Topics.Get()
		topics[0].Generation = fixture.Known(2)
		code, stdout, stderr := run(t, bin, "--ci", "--from-snapshot", save(t, s))
		if code != 0 || counts(t, stdout)["in_flight"] != 1 || !strings.Contains(lastLine(stderr), "1 in flight") {
			t.Errorf("exit %d, %v, %q", code, counts(t, stdout), lastLine(stderr))
		}
	})

	t.Run("unverifiable-only-exit-0", func(t *testing.T) {
		s := fixture.Seed(fixture.Healthy(), 1)
		s.Observed.Configs = fixture.Refused[[]snapshot.TopicConfig]("settings")
		code, stdout, stderr := run(t, bin, "--ci", "--from-snapshot", save(t, s))
		if code != 0 || counts(t, stdout)["unverifiable"] == 0 || !strings.Contains(lastLine(stderr), "items could not be verified") {
			t.Errorf("exit %d, %q", code, lastLine(stderr))
		}
	})

	t.Run("no-ledger-same-code", func(t *testing.T) {
		for seed := range 5 { // 0 is healthy
			file := save(t, fixture.Seed(fixture.Healthy(), seed))
			without, _, _ := run(t, bin, "--ci", "--from-snapshot", file)
			with, stdout, _ := run(t, bin, "--ci", "--from-snapshot", file, "--ledger", filepath.Join(t.TempDir(), "ledger.json"))
			want := min(seed, 1)
			if without != want || with != want {
				t.Errorf("seed %d: exit %d without a ledger, %d with one, want %d", seed, without, with, want)
			}
			if err := contract.Matches("../../contracts/report.schema.json", stdout); err != nil {
				t.Error(err)
			}
		}
	})
}

func run(t *testing.T, bin string, args ...string) (int, []byte, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), stdout.Bytes(), stderr.String()
}

func write(t *testing.T, dir, name string, b []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func save(t *testing.T, s *snapshot.Snapshot) string {
	t.Helper()
	var b bytes.Buffer
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
	return write(t, t.TempDir(), "snapshot.json", b.Bytes())
}

func counts(t *testing.T, report []byte) map[string]int {
	t.Helper()
	var doc struct{ Counts map[string]int }
	if err := json.Unmarshal(report, &doc); err != nil {
		t.Fatalf("standard output is not JSON: %v", err)
	}
	return doc.Counts
}

func lastLine(text string) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	return lines[len(lines)-1]
}
