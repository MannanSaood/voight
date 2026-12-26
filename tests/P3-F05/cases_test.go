// Package p3f05 holds the acceptance cases for P3-F05. They save and read real
// files, with handwritten content. Two are saved from runs on a
// disposable cluster and replayed.
package p3f05

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/live"
	"github.com/MannanSaood/voight/tests/simulated"
)

const key = "strimzi|KafkaTopic|kafka|orders|config.retention.ms|application"

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "replay.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/replay").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}

	// Saves a run, and runs the file again on new clusters.
	again := func(t *testing.T, name, sequence string, exit int, times string) {
		t.Helper()
		live.Needed(t)
		replay := live.Build(t, "replay")
		first := live.Sequence(t, replay, "first", "--sequence", sequence)
		if first.Exit != exit {
			t.Fatalf("exit %d, want %d: %v", first.Exit, exit, first.Summary.Reasons)
		}
		file := live.Dir(t, name+".json")
		if code, _ := replay.Run(t, "save", "--run", first.Dir, "--out", file); code != 0 {
			t.Fatalf("save: exit %d", code)
		}
		code, out := replay.Run(t, "file", file, "--times", times, "--out", live.Dir(t, "again"))
		if want := "reproduced " + times + " of " + times; code != 0 || !strings.Contains(out, want) {
			t.Errorf("exit %d, and no %q", code, want)
		}
	}
	// Kafka refuses a negative retention time, so the setting never arrives. The
	// bound of a topic setting is known. Without a bound the result is unknown,
	// and an unknown result cannot be reproduced.
	t.Run("failing-run-reproduced", func(t *testing.T) {
		again(t, "failing", "tests/P3-F05/live/failing.json", 1, "3")
	})

	t.Run("different-outcome-exits-1", func(t *testing.T) {
		op, k, other := "one", key, "two"
		expected := []replay.Outcome{{Invariant: "no-acknowledged-loss", Result: "held"}, {Invariant: "converges-within-bound", Result: "broken", AtOperation: &op, Key: &k}}
		same := []replay.Outcome{expected[1], expected[0]}
		seen := "detected" // is not compared
		same[0].Detectability = &seen
		later := []replay.Outcome{expected[0], {Invariant: "converges-within-bound", Result: "broken", AtOperation: &other, Key: &k}}
		elsewhere := strings.Replace(key, "orders", "payments", 1)
		another := []replay.Outcome{expected[0], {Invariant: "converges-within-bound", Result: "broken", AtOperation: &op, Key: &elsewhere}}
		for _, x := range []struct {
			runs [][]replay.Outcome
			line string
			code int
		}{
			{[][]replay.Outcome{same, expected, same}, "reproduced 3 of 3", 0},
			{[][]replay.Outcome{same, later, same}, "reproduced 2 of 3", 1},
			{[][]replay.Outcome{another}, "reproduced 0 of 1", 1},
			{[][]replay.Outcome{expected[:1]}, "reproduced 0 of 1", 1},
			{nil, "reproduced 0 of 0", 1},
		} {
			if line, code := replay.Count(expected, x.runs); line != x.line || code != x.code {
				t.Errorf("%q, exit %d; want %q, %d", line, code, x.line, x.code)
			}
		}
		unknown := []replay.Outcome{{Invariant: "no-acknowledged-loss", Result: "unknown"}}
		if replay.Reproduced(unknown, unknown) {
			t.Error("an unknown outcome was reproduced")
		}
	})

	t.Run("missing-version-exits-2", func(t *testing.T) {
		for name, x := range map[string]struct {
			edit func(*replay.Start)
			want string
		}{
			"unknown digest": {func(s *replay.Start) { s.Versions.Images["kafka"] = fixture.Unknown(graph.NotProbed, "digest") }, "digest of image kafka"},
			"a tag":          {func(s *replay.Start) { s.Versions.Images["kafka"] = fixture.Known("latest") }, "digest of image kafka"},
			"no kubernetes":  {func(s *replay.Start) { s.Versions.Kubernetes = fixture.Unknown(graph.NotProbed, "version") }, "kubernetes"},
		} {
			file := save(t, bin, x.edit)
			code, stderr := run(t, bin, "file", file)
			if code != 2 || !strings.Contains(stderr, "version not known") || !strings.Contains(stderr, x.want) {
				t.Errorf("%s: exit %d, %q", name, code, stderr)
			}
		}
		// Every version is known, and this program cannot make a cluster with one of them.
		if code, stderr := run(t, bin, "file", save(t, bin, func(*replay.Start) {})); code != 2 || !strings.Contains(stderr, "kubernetes 1.34.0 cannot be obtained") {
			t.Errorf("exit %d, %q", code, stderr)
		}
	})

	t.Run("no-credential-in-file", func(t *testing.T) {
		b, err := os.ReadFile(save(t, bin, func(*replay.Start) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := contract.Matches("../../contracts/replay.schema.json", b); err != nil {
			t.Error(err)
		}
		// A reference to a Secret is allowed. Its content is not.
		if !bytes.Contains(b, []byte("orders-app-password")) {
			t.Error("the reference is gone")
		}
		for name, edit := range map[string]func(map[string]any){
			"password":    func(spec map[string]any) { spec["password"] = "hunter2" },
			"nested":      func(spec map[string]any) { spec["config"] = map[string]any{"sasl.jaas.config": "x"} },
			"private key": func(spec map[string]any) { spec["x"] = []any{"-----BEGIN PRIVATE KEY-----"} },
		} {
			dir := runDir(t, func(s *replay.Start) { edit(s.Resources[0]["spec"].(map[string]any)) })
			if _, err := replay.Save(dir); !errors.Is(err, replay.ErrSecret) {
				t.Errorf("%s: %v", name, err)
			}
		}
		if _, err := replay.Save(runDir(t, func(s *replay.Start) { s.Resources[0]["kind"] = "Secret" })); err == nil {
			t.Error("a Secret was accepted")
		}
		// A file from someone else is checked in the same way.
		if _, err := replay.Read(bytes.Replace(b, []byte(`"config-change"`), []byte(`"shell"`), 1)); err == nil {
			t.Error("an unknown operation type was accepted")
		}
	})

	t.Run("healthy-run-reproduced-as-held", func(t *testing.T) {
		again(t, "healthy", "tests/P3-F05/live/control.json", 0, "1")
	})
}

// runDir writes the output directory of a run, by hand.
func runDir(t *testing.T, edit func(*replay.Start)) string {
	t.Helper()
	dir := t.TempDir()
	s := replay.Start{RunSeed: 7,
		Versions: replay.Versions{Kubernetes: fixture.Known("1.34.0"), Strimzi: fixture.Known("1.4.0"), Kafka: fixture.Known("4.4.0"),
			Images: map[string]graph.Fact{"kafka": fixture.Known("sha256:" + strings.Repeat("a", 64))}},
		Resources: []map[string]any{{"apiVersion": "kafka.strimzi.io/v1", "kind": "KafkaUser", "metadata": map[string]any{"name": "orders-app"},
			"spec": map[string]any{"authentication": map[string]any{"type": "scram-sha-512", "password": map[string]any{
				"valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "orders-app-password", "key": "value"}}}}}}},
	}
	edit(&s)
	op := "one"
	put := func(name string, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put("run.json", s)
	put("sequence.json", replay.Sequence{MaxWaitSeconds: 60, Operations: []replay.Operation{simulated.Op("one", "config-change")}})
	put("faults.json", []replay.Fault{{ID: "f", Type: "api-throttle", At: replay.At{Operation: "one", When: "during"}, DurationSeconds: 5, Arguments: map[string]any{}}})
	put("invariants.json", []map[string]any{
		{"name": "no-acknowledged-loss", "result": "held", "at_operation": nil, "evidence": []string{}, "key": nil},
		{"name": "converges-within-bound", "result": "broken", "at_operation": op, "evidence": []string{"x"}, "key": key}})
	put("detectability.json", map[string]any{"interval_seconds": 10, "results": []map[string]any{{"failure_class": "topic-setting-drift", "result": "not_detected",
		"first_event_at": nil, "failure_at": nil, "lead_seconds": fixture.Unknown(graph.NoEngineSignal, "event"), "reason": "x", "near_misses": []string{}}}})
	return dir
}

func save(t *testing.T, bin string, edit func(*replay.Start)) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "replay.json")
	if code, stderr := run(t, bin, "save", "--run", runDir(t, edit), "--out", out); code != 0 {
		t.Fatalf("exit %d, %q", code, stderr)
	}
	return out
}

func run(t *testing.T, bin string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	var exit *exec.ExitError
	if err := cmd.Run(); err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), stderr.String()
}
