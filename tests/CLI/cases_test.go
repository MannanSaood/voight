// Package cli holds the acceptance cases for the voight command. They run the
// built command, on recordings of a real cluster and on snapshots written by
// hand.
package cli

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "voight.exe")
	if out, err := exec.Command("go", "build", "-o", bin, "../..").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	empty := t.TempDir()

	t.Run("demo-explains-each-recording", func(t *testing.T) {
		for demo, want := range map[string][]string{
			"":           {"Topic orders: retention.ms is 1000 (1 second) in Kafka. You declared 604800000 (7 days).", "PROVEN. The operator is paused", "after 1 second", "kubectl annotate kafkatopic orders -n kafka strimzi.io/pause-reconciliation-"},
			"permission": {"permission that you did not declare: allow write on topic orders", "PROVEN. The operator is paused"},
			"old-ca":     {"Client stale still trusts an old certificate authority", "PROVEN", "Restart stale"},
			"expiry":     {"certificate of listener tls expires on 24 December 2027", "PROVEN. The operator is paused"},
		} {
			args := []string{"demo"}
			if demo != "" {
				args = append(args, demo)
			}
			code, out, _ := run(t, bin, empty, args...)
			expect(t, code, 0, out, want...)
		}
	})

	t.Run("why-by-name", func(t *testing.T) {
		recording := fixture.Path("fixtures", "seeds", "seed-1", "snapshot.json")
		for _, args := range [][]string{{"why", "orders", "--from-snapshot", recording}, {"why", "--from-snapshot", recording, "orders"}} {
			code, out, _ := run(t, bin, empty, args...)
			expect(t, code, 0, out, "Topic orders: retention.ms")
		}
		code, out, _ := run(t, bin, empty, "why", "payments", "--from-snapshot", recording)
		expect(t, code, 0, out, "Nothing wrong was found with payments.")
		if strings.Contains(out, "orders") {
			t.Errorf("the answer about payments speaks of orders: %s", out)
		}
		if code, out, errs := run(t, bin, empty, "why", "nobody", "--from-snapshot", recording); code != 2 || out != "" || !strings.Contains(errs, `"nobody"`) {
			t.Errorf("exit %d, %q, %q", code, out, errs)
		}
	})

	t.Run("healthy-says-what-was-not-checked", func(t *testing.T) {
		code, out, _ := run(t, bin, empty, "why", "--from-snapshot", save(t, fixture.Healthy()))
		expect(t, code, 0, out, "Nothing wrong was found.", "Not checked: ")
	})

	// Without a sign from the cluster, the reason is not known, and says so.
	t.Run("reason-is-only-proven-if-the-cluster-says-so", func(t *testing.T) {
		seeded := func(change func(*snapshot.Resource)) string {
			s := fixture.Seed(fixture.Healthy(), 1)
			topics, _, _ := s.Declared.Topics.Get()
			delete(topics[0].Annotations, "strimzi.io/pause-reconciliation")
			change(&topics[0])
			_, out, _ := run(t, bin, empty, "why", "--from-snapshot", save(t, s))
			return out
		}
		for want, change := range map[string]func(*snapshot.Resource){
			"UNKNOWN. The operator is not paused": func(*snapshot.Resource) {},
			"PROVEN. The operator has not handled the latest change": func(r *snapshot.Resource) {
				r.Generation = finding.Known(99, "test")
			},
			"PROVEN. The operator reports that this resource is not ready: KafkaError.": func(r *snapshot.Resource) {
				r.Status.Conditions = []snapshot.Condition{{Type: "Ready", Status: "False", Reason: "KafkaError", LastTransitionTime: fixture.At.Add(-time.Hour).Format(time.RFC3339)}}
			},
		} {
			if out := seeded(change); !strings.Contains(out, want) {
				t.Errorf("want %q in: %s", want, out)
			}
		}
	})

	// The User Operator deletes the ACLs of a user without a KafkaUser, so that
	// alone does not say why one is there.
	t.Run("undeclared-user-is-not-a-proven-reason", func(t *testing.T) {
		s := fixture.Healthy()
		acls, _, _ := s.Observed.ACLs.Get()
		extra := acls[0]
		extra.Principal = "User:CN=ghost"
		s.Observed.ACLs = snapshot.Got(append(acls, extra))
		code, out, _ := run(t, bin, empty, "why", "ghost", "--from-snapshot", save(t, s))
		expect(t, code, 0, out, "User:CN=ghost has a permission that you did not declare", "UNKNOWN. No KafkaUser declares it")
	})

	t.Run("nothing-set-up", func(t *testing.T) {
		if code, _, errs := run(t, bin, empty, "why"); code != 2 || !strings.Contains(errs, "voight setup") {
			t.Errorf("exit %d, %q", code, errs)
		}
		if code, _, _ := run(t, bin, empty, "nonsense"); code != 2 {
			t.Errorf("an unknown command exits with %d", code)
		}
	})

	t.Run("setup-refuses-what-is-not-a-name", func(t *testing.T) {
		for _, bad := range []string{"a;b", "$(id)", "a b", "`id`", "-x"} {
			if code, out, _ := run(t, bin, empty, "setup", "--namespace="+bad, "--cluster=c"); code != 2 || out != "" {
				t.Errorf("namespace %q: exit %d, %q", bad, code, out)
			}
			if code, out, _ := run(t, bin, empty, "setup", "--namespace=n", "--cluster=c", "--bootstrap="+bad); bad != "-x" && (code != 2 || out != "") {
				t.Errorf("bootstrap %q: exit %d, %q", bad, code, out)
			}
		}
		code, out, _ := run(t, bin, empty, "setup", "--namespace", "n", "--cluster", "other")
		expect(t, code, 0, out, "strimzi.io/cluster: other", "namespace=n cluster=other")
		if left := regexp.MustCompile("@[A-Z]+@").FindString(out); left != "" {
			t.Errorf("the script still has %s", left)
		}
	})

	t.Run("paths-start-from-the-file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(file, []byte(`{"namespace":"n","cluster":"c","kube_config":"kubeconfig","kafka_config":"kafka.json"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := access.ReadSource(file)
		if err != nil || s.KubeConfig != filepath.Join(filepath.Dir(file), "kubeconfig") || s.Ledger != "" {
			t.Errorf("%+v, %v", s, err)
		}
	})

	// The whole way that the README describes, on a real cluster.
	t.Run("live-setup-then-why", func(t *testing.T) {
		fixture.NeedsCluster(t)
		dir := t.TempDir()
		admin := append(os.Environ(), "KUBECONFIG="+fixture.State("admin.kubeconfig"))
		as := func(name string, args ...string) string {
			cmd := exec.Command(name, args...)
			cmd.Dir, cmd.Env = dir, admin
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s %v: %v: %s", name, args, err, out)
			}
			return string(out)
		}
		// The fixture has these already. The script must make them itself.
		as("kubectl", "-n", "kafka", "delete", "kafkauser/voight-verifier", "serviceaccount/voight-verifier", "role/voight-verifier", "rolebinding/voight-verifier")

		code, script, errs := run(t, bin, dir, "setup", "--namespace", "kafka", "--cluster", "my-cluster", "--bootstrap", "kafka.localhost:32100")
		if code != 0 {
			t.Fatal(errs)
		}
		if err := os.WriteFile(filepath.Join(dir, "setup.sh"), []byte(script), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Log(as("bash", "setup.sh"))

		code, out, errs := run(t, bin, dir, "why")
		if code != 0 || !strings.Contains(out, "Nothing wrong was found.") {
			t.Fatalf("exit %d, %s%s", code, out, errs)
		}
		if code, _, errs := run(t, bin, dir, "check", "--ci"); code != 0 {
			t.Errorf("check exits with %d: %s", code, errs)
		}

		defer fixture.Script(t, "fixtures/seeds/seed-1/revert")
		fixture.Script(t, "fixtures/seeds/seed-1/apply")
		code, out, errs = run(t, bin, dir, "why", "orders")
		t.Log(out, errs)
		expect(t, code, 0, out, "retention.ms is 1000 (1 second)", "PROVEN. The operator is paused")

		// What the script saved is the verifier's credential, and not ours.
		out = as("kubectl", "--kubeconfig", ".voight/kubeconfig", "auth", "whoami")
		if !strings.Contains(out, "system:serviceaccount:kafka:voight-verifier") {
			t.Errorf("the saved credential is of %s", out)
		}
		cmd := exec.Command("kubectl", "--kubeconfig", ".voight/kubeconfig", "auth", "can-i", "get", "secrets")
		cmd.Dir = dir
		if b, _ := cmd.CombinedOutput(); !strings.HasPrefix(string(b), "no") {
			t.Errorf("may it read Secrets? %s", b)
		}
	})
}

func expect(t *testing.T, code, wantCode int, out string, want ...string) {
	t.Helper()
	if code != wantCode {
		t.Errorf("exit %d, want %d", code, wantCode)
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("want %q in: %s", w, out)
		}
	}
}

func save(t *testing.T, s *snapshot.Snapshot) string {
	t.Helper()
	var b bytes.Buffer
	file := filepath.Join(t.TempDir(), "snapshot.json")
	if err := errors.Join(s.Write(&b), os.WriteFile(file, b.Bytes(), 0o600)); err != nil {
		t.Fatal(err)
	}
	return file
}

func run(t *testing.T, bin, dir string, args ...string) (int, string, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return cmd.ProcessState.ExitCode(), stdout.String(), stderr.String()
}
