// Package p4f02 holds the acceptance cases for P4-F02, on handwritten snapshots.
package p4f02

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func steps(p *build.Plan) string {
	var out []string
	for _, s := range p.Steps {
		class, known := s.Class()
		if !known {
			class = "unknown"
		}
		out = append(out, fmt.Sprintf("%s %s>%s %s", s.Engine, s.From, s.To, class))
	}
	return strings.Join(out, ", ")
}

func want(t *testing.T, p *build.Plan, verdict, order string) {
	t.Helper()
	if p.Verdict != verdict || steps(p) != order {
		t.Errorf("%s: %s\nwant %s: %s\n%+v", p.Verdict, steps(p), verdict, order, p.Reasons)
	}
	for i, s := range p.Steps {
		class, known := s.Class()
		if s.Order != i+1 || s.Checkpoint == "" || known && len(s.Facts) == 0 || (s.ReverseCommand != nil) != (class == graph.Reversible) {
			t.Errorf("%+v", s)
		}
	}
}

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "plan.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../../src/cmd/plan").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}

	t.Run("one-minor-at-a-time", func(t *testing.T) {
		target := sample.Target("1.35.4", map[string]string{build.Kubernetes: "1.38.1", build.CertManager: "1.22.0"})
		target.Current[build.CertManager] = "1.20.2"
		p := sample.Plan(t, fixture.Healthy(), target, sample.Facts(t))
		// cert-manager 1.20 stops at Kubernetes 1.35, and 1.21 at 1.36.
		want(t, p, build.Go, "cert-manager 1.20.2>1.21 one-way, kubernetes 1.35.4>1.36 one-way, cert-manager 1.21>1.22.0 one-way, kubernetes 1.36>1.37 one-way, kubernetes 1.37>1.38.1 one-way")
		if !slices.Contains(p.Steps[1].Facts, "cert-manager-1.21-kubernetes") {
			t.Errorf("the fact behind the order is not named: %v", p.Steps[1].Facts)
		}
	})

	t.Run("certificate-in-window-adds-step", func(t *testing.T) {
		target := sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0"})
		s := sample.Expire(sample.At("1.3.1", "4.3.2"), target.Window.End.AddDate(0, 0, -1))
		p := sample.Plan(t, s, target, sample.Facts(t))
		want(t, p, build.Go, "strimzi-managed-ca 1.3.1>1.3.1 one-way, strimzi 1.3.1>1.4.0 reversible")
		if p.Steps[0].Operation != build.Rotation || !strings.Contains(p.Steps[0].ForwardCommand, "force-renew") {
			t.Errorf("%+v", p.Steps[0])
		}
		// On this version Verify knows the renewal period, and calls it due.
		due := sample.Plan(t, sample.Expire(fixture.Healthy(), target.Window.End.AddDate(0, 0, -1)), target, sample.Facts(t))
		want(t, due, build.Go, "strimzi-managed-ca 1.4.0>1.4.0 one-way")
		if !strings.Contains(fmt.Sprint(due.Unknowns), "has not been renewed yet") {
			t.Errorf("%v", due.Unknowns)
		}
		// At the end of the window or later, it is left alone.
		want(t, sample.Plan(t, sample.Expire(s, target.Window.End), target, sample.Facts(t)), build.Go, "strimzi 1.3.1>1.4.0 reversible")
		// An expiry that was not read could be inside.
		fixture.SetChain(s, fixture.Refused[[]snapshot.Certificate]("chain"))
		p = sample.Plan(t, s, target, sample.Facts(t))
		if p.Verdict != build.Incomplete || !strings.Contains(fmt.Sprint(p.Reasons), "listener tls is not known") {
			t.Errorf("%s, %+v", p.Verdict, p.Reasons)
		}
	})

	t.Run("no-fact-gives-incomplete", func(t *testing.T) {
		target := sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.4.0"})
		p := sample.Plan(t, sample.At("1.3.1", "4.3.2"), target, sample.Facts(t, "kafka-upgrade-to-4.4"))
		want(t, p, build.Incomplete, "strimzi 1.3.1>1.4.0 reversible, kafka 4.3.2>4.4.0 unknown")
		if len(p.Reasons) != 1 || !strings.Contains(p.Reasons[0].Text, "upgrade of kafka from 4.3.2 to 4.4.0") {
			t.Errorf("%+v", p.Reasons)
		}
	})

	t.Run("one-way-has-no-reverse-command", func(t *testing.T) {
		p := sample.Upgrade(t)
		want(t, p, build.Go, "strimzi 1.3.1>1.4.0 reversible, kafka 4.3.2>4.4.0 one-way")
		if !strings.Contains(*p.Steps[0].ReverseCommand, "1.3.1") {
			t.Errorf("%s", *p.Steps[0].ReverseCommand)
		}
	})

	t.Run("open-divergence-gives-no-go", func(t *testing.T) {
		s := fixture.Seed(sample.At("1.3.1", "4.3.2"), 1)
		target := sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0"})
		p := sample.Plan(t, s, target, sample.Facts(t))
		want(t, p, build.NoGo, "")
		if len(p.Reasons) != 1 || p.Reasons[0].Case != "open-divergence" {
			t.Errorf("%+v", p.Reasons)
		}
	})

	t.Run("healthy-same-version-gives-empty-plan", func(t *testing.T) {
		dir := sample.Save(t, map[string]any{"snapshot.json": fixture.Healthy(), "same.json": sample.Target("1.37.1", map[string]string{build.Strimzi: "1.4.0", build.Kafka: "4.4.0", build.Kubernetes: "1.37.1"}),
			"up.json": sample.Target("1.37.1", map[string]string{build.Kubernetes: "1.38.0"}), "down.json": sample.Target("1.37.1", map[string]string{build.Kafka: "4.3.2"}),
			"far.json": sample.Target("1.37.1", map[string]string{build.Strimzi: "1.5.0"})})
		for target, code := range map[string]int{"same": 0, "up": 0, "down": 1, "far": 2} {
			out := filepath.Join(dir, target+"-plan.json")
			cmd := exec.Command(bin, "build", "--target", filepath.Join(dir, target+".json"), "--from-snapshot", filepath.Join(dir, "snapshot.json"), "--out", out)
			text, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				t.Fatal(err)
			}
			if cmd.ProcessState.ExitCode() != code {
				t.Errorf("%s: exit %d, want %d: %s", target, cmd.ProcessState.ExitCode(), code, text)
			}
			b, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			p, err := build.Read(b)
			if err != nil {
				t.Fatal(err)
			}
			if target == "same" {
				want(t, p, build.Go, "")
			}
		}
	})
}
