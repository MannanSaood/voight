// Package p5f02 holds the acceptance cases for P5-F02. Four of them read a Juju
// controller that fixtures/second/up starts.
package p5f02

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/contracts"
	"github.com/MannanSaood/voight/src/adapters/second"
	"github.com/MannanSaood/voight/src/conformance"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

const app = "sender" // the application whose unit is left behind by the seed

func needsJuju(t *testing.T) string {
	t.Helper()
	if os.Getenv("VOIGHT_SECOND") == "" {
		t.Skip("NOT RUN: this case needs the Juju controller from fixtures/second/up")
	}
	return fixture.Path("fixtures", "second", ".state", "connection.json")
}

func script(t *testing.T, name string) {
	t.Helper()
	if out, err := exec.Command("bash", fixture.Path("fixtures", "second", name)).CombinedOutput(); err != nil {
		t.Fatalf("%s: %v\n%s", name, err, out)
	}
}

type entry struct {
	Key            string     `json:"key"`
	Engine         string     `json:"engine"`
	Kind           string     `json:"kind"`
	Name           string     `json:"name"`
	Generation     graph.Fact `json:"generation"`
	Outcome        string     `json:"outcome"`
	Classification string     `json:"classification"`
	Difference     struct {
		Field    string     `json:"field"`
		Declared graph.Fact `json:"declared"`
		Observed graph.Fact `json:"observed"`
	} `json:"difference"`
}

type result struct {
	Divergences  []entry `json:"divergences"`
	Unverifiable []entry `json:"unverifiable"`
}

// verify runs bin/verify on the model, and saves what it read.
func verify(t *testing.T, connection, saved string, want int) result {
	t.Helper()
	cmd := exec.Command("bash", fixture.Path("bin", "verify"), "--engine", second.Engine, "--connection", connection, "--ci", "--save-snapshot", saved)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	_ = cmd.Run()
	if code := cmd.ProcessState.ExitCode(); code != want {
		t.Fatalf("exit %d, want %d: %s", code, want, stderr.Bytes())
	}
	if err := contract.Matches(fixture.Path("contracts", "report.schema.json"), stdout.Bytes()); err != nil {
		t.Error(err)
	}
	var r result
	if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func recorded(t *testing.T, name string) *second.State {
	t.Helper()
	f, err := os.Open(fixture.Path("fixtures", "second", name+".json"))
	if err != nil {
		t.Skip("NOT RUN: nothing has been recorded from a Juju controller")
	}
	defer f.Close()
	s, err := second.Load(f)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCases(t *testing.T) {
	dir := t.TempDir()
	if out := os.Getenv("VOIGHT_LAB_OUT"); out != "" {
		dir = out
	}
	t.Run("healthy-zero", func(t *testing.T) {
		r := verify(t, needsJuju(t), dir+"/healthy.json", 0)
		if len(r.Divergences) != 0 {
			t.Errorf("%d divergences on a healthy model: %+v", len(r.Divergences), r.Divergences)
		}
	})

	t.Run("seeded-divergence-one-record", func(t *testing.T) {
		connection := needsJuju(t)
		script(t, "seed/apply")
		r := verify(t, connection, dir+"/seeded.json", 1)
		script(t, "seed/revert")
		if len(r.Divergences) != 1 {
			t.Fatalf("%d divergences, want 1: %+v", len(r.Divergences), r.Divergences)
		}
		d := r.Divergences[0]
		if d.Engine != second.Engine || d.Kind != "relation" || d.Difference.Field != "in-scope/"+app+"/0" || d.Outcome != "diverged" || d.Classification != "drift" || d.Generation.Reason() != graph.NoEngineSignal {
			t.Errorf("%+v", d)
		}
		if after := verify(t, connection, dir+"/reverted.json", 0); len(after.Divergences) != 0 {
			t.Errorf("after the seed was removed: %+v", after.Divergences)
		}
	})

	// The adapter cannot write at all, so this asks the engine itself, with the
	// same account, to do something that an administrator may do.
	t.Run("write-refused", func(t *testing.T) {
		c, err := second.ReadConfig(needsJuju(t))
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		conn, err := second.Dial(ctx, c, true)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.Call(ctx, "Application", "Expose", map[string]any{"application": app}, nil); !second.Refused(err) {
			t.Errorf("a write gave %v", err)
		}
		// An account that may write is not used, whatever it is used for.
		c.User, c.PasswordFile = "writer", strings.Replace(c.PasswordFile, "verifier", "writer", 1)
		if conn, err := second.Dial(ctx, c, true); !errors.Is(err, second.ErrAccess) {
			if err == nil {
				conn.Close()
			}
			t.Errorf("an account that can write gave %v", err)
		}
	})

	t.Run("refused-read-unverifiable", func(t *testing.T) {
		r := verify(t, needsJuju(t), dir+"/again.json", 0)
		got := map[string]graph.Reason{}
		for _, u := range r.Unverifiable {
			got[u.Kind+" "+u.Difference.Field] = u.Difference.Observed.Reason()
			if u.Outcome != "unverifiable" || u.Classification != "unverifiable" {
				t.Errorf("%+v", u)
			}
		}
		for what, want := range map[string]graph.Reason{"model offers": graph.Permission, "secret subject": graph.SecretNotRead,
			"application workload-settings": graph.NotDeclarable, "application works/" + app + "/0": graph.NoEngineSignal,
			"application charm-revision/" + app + "/0": graph.NoEngineSignal} {
			if got[what] != want {
				t.Errorf("%s: %q, want %q", what, got[what], want)
			}
		}
	})

	t.Run("graph-valid-without-schema-change", func(t *testing.T) {
		for _, name := range []string{"healthy", "seeded"} {
			g, err := recorded(t, name).Graph()
			if err != nil {
				t.Fatal(err)
			}
			var b bytes.Buffer
			if err := g.Write(&b); err != nil {
				t.Fatal(err)
			}
			if err := contract.Matches(fixture.Path("contracts", "graph.schema.json"), b.Bytes()); err != nil {
				t.Error(err)
			}
		}
		for name, want := range conformance.Frozen {
			b, err := contracts.Files.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			if hash(bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))) != want {
				t.Errorf("%s has changed", name)
			}
		}
	})

	// strimzi-before.json was made with the code from before this feature.
	t.Run("strimzi-unchanged", func(t *testing.T) {
		got := map[string]string{}
		for _, name := range []string{"healthy", "seeds/seed-1", "seeds/seed-2", "seeds/seed-3", "seeds/seed-4"} {
			in := sample.Output(t, fixture.Recorded(t, "fixtures", name, "snapshot.json"))
			got[name+" graph"], got[name+" report"] = hash(in.Graph), hash(in.Report)
		}
		b, err := os.ReadFile("strimzi-before.json")
		if err != nil {
			t.Fatal(err)
		}
		var want map[string]string
		if err := json.Unmarshal(b, &want); err != nil {
			t.Fatal(err)
		}
		if len(want) != len(got) {
			t.Errorf("%d results, want %d", len(got), len(want))
		}
		for name := range got {
			if got[name] != want[name] {
				t.Errorf("%s is %s", name, got[name])
			}
		}
	})
}

func hash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
