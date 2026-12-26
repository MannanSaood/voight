// Package p2f01 holds the acceptance cases for P2-F01.
package p2f01

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("healthy-snapshot-complete", func(t *testing.T) {
		fixture.NeedsCluster(t)
		s := fixture.Take(t)
		if legacy, _ := s.Cluster.Legacy.Value(); legacy != false {
			t.Errorf("legacy = %v", legacy)
		}
		_, _, kafka := s.Declared.Kafka.Get()
		topics, _, _ := s.Declared.Topics.Get()
		users, _, _ := s.Declared.Users.Get()
		brokers, _, _ := s.Observed.Brokers.Get()
		observed, _, _ := s.Observed.Topics.Get()
		if !kafka || len(topics) != 2 || len(users) != 2 || len(brokers) != 3 || len(observed) < 2 {
			t.Errorf("%d topics, %d users, %d brokers, %d topics on the brokers", len(topics), len(users), len(brokers), len(observed))
		}
		for _, u := range unknowns(t, write(t, s)) {
			if u.Reason != string(graph.NotProbed) { // what Verify does not ask for
				t.Errorf("not read: %+v", u)
			}
		}
	})

	t.Run("refused-acls-marked-unknown", func(t *testing.T) {
		fixture.NeedsCluster(t)
		reason := func() graph.Reason {
			_, why, ok := fixture.Take(t).Observed.ACLs.Get()
			if ok {
				return ""
			}
			return why.Reason()
		}
		until := func(want graph.Reason) {
			t.Helper()
			got := reason()
			for end := time.Now().Add(3 * time.Minute); got != want && time.Now().Before(end); got = reason() {
				time.Sleep(2 * time.Second)
			}
			if got != want {
				t.Errorf("reason %q, want %q", got, want)
			}
		}
		fixture.Script(t, "tests/P2-F01/live/grant", "remove")
		defer func() {
			fixture.Script(t, "tests/P2-F01/live/grant", "restore")
			until("")
		}()
		until(graph.Permission)
	})

	t.Run("unreachable-listener-marked-unknown", func(t *testing.T) {
		fixture.NeedsCluster(t)
		b, err := os.ReadFile(fixture.State("kafka.json"))
		if err != nil {
			t.Fatal(err)
		}
		var c map[string]any
		if err := json.Unmarshal(b, &c); err != nil {
			t.Fatal(err)
		}
		c["listeners"] = map[string]string{"tls": "127.0.0.1:1"} // nothing listens there
		if b, err = json.Marshal(c); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "kafka.json")
		if err := os.WriteFile(file, b, 0o600); err != nil {
			t.Fatal(err)
		}
		listeners, _, _ := fixture.TakeWith(t, file).Observed.Listeners.Get()
		if len(listeners) != 1 {
			t.Fatalf("%d listeners", len(listeners))
		}
		if _, why, ok := listeners[0].Chain.Get(); ok || why.Reason() != graph.Unreachable {
			t.Errorf("%v", why)
		}
	})

	t.Run("legacy-true-false-unknown", func(t *testing.T) {
		for version, want := range map[string]any{"0.45.0": true, "0.46.0": false, "1.4.0": false, "0.9.1": true} {
			if got, _ := snapshot.Legacy(fixture.Known(version)).Value(); got != want {
				t.Errorf("legacy of %s is %v, want %v", version, got, want)
			}
		}
		for _, f := range []graph.Fact{fixture.Unknown(graph.Permission, "version"), fixture.Known("main"), fixture.Known(3)} {
			if snapshot.Legacy(f).IsKnown() {
				t.Errorf("legacy is known for version %+v", f)
			}
		}
	})

	t.Run("snapshot-round-trip", func(t *testing.T) {
		s := fixture.Healthy()
		s.Observed.ACLs = fixture.Refused[[]snapshot.ACL]("ACLs")
		first := write(t, s)
		if err := contract.Matches("../../contracts/snapshot.schema.json", first); err != nil {
			t.Error(err)
		}
		loaded, err := snapshot.Read(bytes.NewReader(first))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, write(t, loaded)) {
			t.Error("a loaded snapshot is not the one that was saved")
		}
		if _, why, ok := loaded.Observed.ACLs.Get(); ok || why.Reason() != graph.Permission {
			t.Errorf("the refusal was lost: %v", why)
		}
		if _, err := snapshot.Read(bytes.NewReader(bytes.Replace(first, []byte(`"isr"`), []byte(`"in_sync"`), 1))); err == nil {
			t.Error("a file with an unknown field was accepted")
		}
	})

	t.Run("no-secret-in-snapshot", func(t *testing.T) {
		fixture.NeedsCluster(t)
		text := string(write(t, fixture.Take(t)))
		checked := 0
		for _, encoded := range strings.Fields(fixture.Script(t, "tests/P2-F01/live/secrets")) {
			value, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil || len(value) < 8 {
				continue // too short to be told from other text
			}
			checked++
			quoted, err := json.Marshal(strings.TrimSpace(string(value)))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(text, encoded) || strings.Contains(text, strings.Trim(string(quoted), `"`)) {
				t.Error("the snapshot holds a value from a Secret")
			}
		}
		if checked < 10 {
			t.Errorf("only %d values were compared", checked)
		}
	})
}

type unknown struct{ Path, Reason, Missing string }

// unknowns lists every unknown Fact in a document.
func unknowns(t *testing.T, doc []byte) []unknown {
	t.Helper()
	var out []unknown
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch v := v.(type) {
		case []any:
			for _, x := range v {
				walk(path+"[]", x)
			}
		case map[string]any:
			if v["state"] == "unknown" {
				reason, _ := v["reason"].(string)
				missing, _ := v["missing"].(string)
				out = append(out, unknown{path, reason, missing})
			}
			for k, x := range v {
				walk(path+"."+k, x)
			}
		}
	}
	var root any
	if err := json.Unmarshal(doc, &root); err != nil {
		t.Fatal(err)
	}
	walk("", root)
	return out
}

func write(t *testing.T, s *snapshot.Snapshot) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}
