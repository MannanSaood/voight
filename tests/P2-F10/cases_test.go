// Package p2f10 holds the acceptance cases for P2-F10. They run the built
// command. The inputs that are not from a live cluster are written by hand.
package p2f10

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "verify.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/verify").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}

	live := append([]string{"--ci"}, fixture.Options()...)
	t.Run("healthy-ten-runs-exit-0", func(t *testing.T) {
		fixture.NeedsCluster(t)
		for i := range 10 {
			code, stdout, stderr := run(t, bin, live...)
			if n := counts(t, stdout); code != 0 || n["in_flight"]+n["drift"]+n["operator_bug"]+n["identity_gap"] != 0 {
				t.Errorf("run %d: exit %d, %q", i+1, code, lastLine(stderr))
			}
		}
	})

	// Each seed is undone at once, so the run comes before the failure that its
	// expected.json names. P2-F02 shows that the failure does come.
	for n := 1; n <= 4; n++ {
		seed := fmt.Sprintf("seed-%d", n)
		t.Run(seed+"-exit-1", func(t *testing.T) {
			fixture.NeedsCluster(t)
			_, want := fixture.Seeded(t, seed)
			defer fixture.Script(t, "fixtures/seeds/"+seed+"/revert")
			fixture.Script(t, "fixtures/seeds/"+seed+"/apply")
			code, stdout, stderr := run(t, bin, live...)
			var doc struct {
				Divergences []struct {
					Kind           string
					Difference     struct{ Field, Side string }
					Classification string
				}
			}
			if err := json.Unmarshal(stdout, &doc); err != nil {
				t.Fatalf("%v: %s", err, stderr)
			}
			if code != 1 || len(doc.Divergences) != 1 {
				t.Fatalf("exit %d, %d divergences: %s", code, len(doc.Divergences), stderr)
			}
			r := doc.Divergences[0]
			if r.Kind != want.Kind || r.Difference.Field != want.Field || r.Difference.Side != want.Side || r.Classification != want.Classification {
				t.Errorf("got %+v, want %+v", r, want)
			}
		})
	}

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
