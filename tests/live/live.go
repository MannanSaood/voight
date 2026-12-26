// Package live runs the commands on disposable clusters for the acceptance
// tests. That needs Linux, Docker, kind and kubectl, and VOIGHT_LAB to be set.
// CI does it, see .github/workflows/live.yml.
package live

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/replay/invariants"
	"github.com/MannanSaood/voight/tests/fixture"
)

// On says whether disposable clusters may be made here.
func On() bool { return os.Getenv("VOIGHT_LAB") != "" && runtime.GOOS == "linux" }

func Needed(t *testing.T) {
	t.Helper()
	if !On() {
		t.Skip("NOT RUN: this case makes a disposable cluster, which needs Linux and VOIGHT_LAB=1")
	}
}

// Command is one of the commands, built for the test.
type Command struct{ path string }

func Build(t *testing.T, name string) Command {
	t.Helper()
	c := Command{filepath.Join(t.TempDir(), name)}
	if out, err := exec.Command("go", "build", "-o", c.path, "github.com/MannanSaood/voight/src/cmd/"+name).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return c
}

// Run runs the command, and returns its exit code and what it printed. Progress
// goes to the test's own output. A command that is not done after 90 minutes is
// stopped, and prints where it was. Its cluster is then left behind.
func (c Command) Run(t *testing.T, args ...string) (int, string) {
	t.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 90*time.Minute)
	defer stop()
	cmd := exec.CommandContext(ctx, c.path, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGQUIT) }
	cmd.WaitDelay = time.Minute
	cmd.Dir = fixture.Path()
	var out bytes.Buffer
	cmd.Stdout = io.MultiWriter(&out, os.Stderr)
	cmd.Stderr = cmd.Stdout
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), out.String()
}

// Quiet runs the command like Run, but prints nothing, and returns its two
// outputs apart. It is for output that is too long for a log.
func (c Command) Quiet(t *testing.T, args ...string) (int, []byte, []byte) {
	t.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Minute)
	defer stop()
	cmd := exec.CommandContext(ctx, c.path, args...)
	cmd.Dir = fixture.Path()
	var out, errs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errs
	var exit *exec.ExitError
	if err := cmd.Run(); err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), out.Bytes(), errs.Bytes()
}

// Dir returns a new output directory. CI keeps what is written to it.
func Dir(t *testing.T, name string) string {
	t.Helper()
	base := os.Getenv("VOIGHT_LAB_OUT")
	if base == "" {
		base = t.TempDir()
	}
	dir, err := filepath.Abs(filepath.Join(base, strings.ReplaceAll(t.Name(), "/", "-"), name))
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func Load(t *testing.T, into any, path ...string) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(path...))
	if err == nil {
		err = json.Unmarshal(b, into)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// Replay is what one run of bin/replay left behind.
type Replay struct {
	Exit       int
	Out        string
	Dir        string
	Steps      []replay.Step
	Effects    []replay.Effect
	Invariants []invariants.Result
	Summary    struct {
		Reasons          []string `json:"reasons"`
		Alarms           []string `json:"alarms"`
		DivergencesAtEnd []string `json:"divergences_at_end"` // nil if not read
	}
}

func Sequence(t *testing.T, bin Command, name string, args ...string) *Replay {
	t.Helper()
	r := &Replay{Dir: Dir(t, name)}
	r.Exit, r.Out = bin.Run(t, append([]string{"run", "--out", r.Dir}, args...)...)
	if _, err := os.Stat(filepath.Join(r.Dir, "summary.json")); err != nil {
		t.Fatalf("exit %d, and the run has no result", r.Exit)
	}
	Load(t, &r.Steps, r.Dir, "steps.json")
	Load(t, &r.Effects, r.Dir, "effects.json")
	Load(t, &r.Invariants, r.Dir, "invariants.json")
	Load(t, &r.Summary, r.Dir, "summary.json")
	return r
}

// Healthy fails the test unless the run ended with exit code 0, every invariant
// held and no difference was left.
func (r *Replay) Healthy(t *testing.T) {
	t.Helper()
	if r.Exit != 0 || len(r.Summary.Alarms) > 0 || r.Summary.DivergencesAtEnd == nil || len(r.Summary.DivergencesAtEnd) > 0 {
		t.Errorf("exit %d, %+v", r.Exit, r.Summary)
	}
	for _, x := range r.Invariants {
		if x.Result != invariants.Held {
			t.Errorf("%s is %s: %v", x.Name, x.Result, x.Evidence)
		}
	}
}

// ForeignRefused makes a cluster without the mark of a run, and shows that the
// lab writes nothing to it. The same holds for the mark of another run.
func ForeignRefused(t *testing.T) {
	Needed(t)
	const name = "foreign"
	config := filepath.Join(t.TempDir(), "kubeconfig")
	sh := func(args ...string) string {
		t.Helper()
		out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %v: %s", args, err, out)
		}
		return string(out)
	}
	t.Cleanup(func() { exec.Command("kind", "delete", "cluster", "--name", name, "--kubeconfig", config).Run() })
	sh("kind", "create", "cluster", "--name", name, "--kubeconfig", config, "--wait", "3m")
	state := func() string {
		return sh("kubectl", "--kubeconfig", config, "get", "namespaces,configmaps,pods,validatingwebhookconfigurations", "-A", "-o", "name")
	}
	before := state()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Minute)
	defer stop()
	refused := func() {
		t.Helper()
		l, err := lab.At(config, "0a1b2c3d")
		if err != nil {
			t.Fatal(err)
		}
		_, write := l.Kubectl(ctx, nil, "create", "namespace", "written")
		_, machine := l.Machine(ctx, 0, "touch", "/written")
		_, kill := l.Break(ctx, "broker-kill", "any")
		_, hook := l.Break(ctx, "webhook-fail", "")
		for what, err := range map[string]error{"write": write, "machine": machine, "install": l.Install(ctx, "1.4.0"), "restart": l.Restart(ctx, ""), "kill": kill, "webhook": hook} {
			if !errors.Is(err, lab.ErrForeign) {
				t.Errorf("%s was not refused: %v", what, err)
			}
		}
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	}
	refused()
	if after := state(); after != before {
		t.Errorf("the cluster changed:\n%s\n%s", before, after)
	}
	sh("kubectl", "--kubeconfig", config, "-n", "kube-system", "create", "configmap", "voight-lab", "--from-literal=run=ffffffff")
	refused()
}
