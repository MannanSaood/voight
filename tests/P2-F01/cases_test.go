// Package p2f01 holds the acceptance cases for P2-F01.
package p2f01

import (
	"bytes"
	"testing"

	"totem/src/graph"
	"totem/src/snapshot"
	"totem/tests/contract"
	"totem/tests/fixture"
)

func TestCases(t *testing.T) {
	fixture.Live(t, "healthy-snapshot-complete", "refused-acls-marked-unknown", "unreachable-listener-marked-unknown")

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

	fixture.Live(t, "no-secret-in-snapshot")
}

func write(t *testing.T, s *snapshot.Snapshot) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := s.Write(&b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}
