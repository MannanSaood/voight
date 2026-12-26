// Package p1f03 holds the acceptance cases for P1-F03.
package p1f03

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/tests/contract"
)

const ledgerContract = "../../contracts/ledger.schema.json"

var (
	t0 = time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	t1 = t0.Add(4 * time.Hour)
	t2 = t0.Add(5 * time.Hour)
)

func TestCases(t *testing.T) {
	t.Run("ages-across-two-runs", func(t *testing.T) {
		path := emptyLedger(t)
		first, second := entry(t, "a", 1), entry(t, "b", 1)
		clock := t0.Add(-90 * time.Second)
		second.EngineStart = &clock

		apply(t, path, t0, readAll, first, second)
		ages := apply(t, path, t1, readAll, first, second).Ages
		wantAge(t, ages[key(first)], 4*3600, true)
		wantAge(t, ages[key(second)], 4*3600+90, false)
	})

	t.Run("fixed-row-deleted", func(t *testing.T) {
		path := emptyLedger(t)
		e := entry(t, "a", 1)
		apply(t, path, t0, readAll, e)
		if n := len(rows(t, path)); n != 1 {
			t.Fatalf("%d rows, want 1", n)
		}
		if ages := apply(t, path, t1, readAll).Ages; len(ages) != 0 {
			t.Errorf("ages = %v", ages)
		}
		if b := read(t, path); string(b) != "[]\n" {
			t.Errorf("the closed row left a trace:\n%s", b)
		}
	})

	t.Run("refused-read-keeps-row", func(t *testing.T) {
		path := emptyLedger(t)
		e := entry(t, "a", 1)
		apply(t, path, t0, readAll, e)
		apply(t, path, t1, readAll, e)
		before := read(t, path)

		// Nothing was read, and the run says so with an unverifiable record.
		refused, err := graph.Unknown(graph.Permission, "partitions")
		if err != nil {
			t.Fatal(err)
		}
		u := entryWith(t, "a", known(t, 3), refused)
		ages := apply(t, path, t2, readNone, u).Ages
		if !bytes.Equal(before, read(t, path)) {
			t.Errorf("the row changed:\n%s\n%s", before, read(t, path))
		}
		// It was last seen wrong at t1, so that is all the age can claim.
		wantAge(t, ages[key(e)], 4*3600, true)
	})

	t.Run("new-hash-restarts-age", func(t *testing.T) {
		path := emptyLedger(t)
		apply(t, path, t0, readAll, entry(t, "a", 1))
		changed := entry(t, "a", 2)
		wantAge(t, apply(t, path, t1, readAll, changed).Ages[key(changed)], 0, true)
		got := rows(t, path)
		if len(got) != 1 || got[0]["first_seen"] != t1.Format(time.RFC3339) {
			t.Errorf("rows = %v, want one that starts at %s", got, t1)
		}
	})

	t.Run("deleted-file-gives-unknown-age", func(t *testing.T) {
		path := emptyLedger(t)
		e := entry(t, "a", 1)
		apply(t, path, t0, readAll, e)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		res := apply(t, path, t1, readAll, e)
		wantUnknown(t, res.Ages[key(e)])
		if len(res.Warnings) == 0 {
			t.Error("nothing says that the ledger was missing")
		}
		// The start does not become known later.
		wantUnknown(t, apply(t, path, t2, readAll, e).Ages[key(e)])
	})

	t.Run("failed-run-leaves-file", func(t *testing.T) {
		path := emptyLedger(t)
		e := entry(t, "a", 1)
		apply(t, path, t0, readAll, e)
		before := read(t, path)
		if _, err := ledger.Apply(path, ledger.Run{At: t1, WasRead: readAll, Entries: []ledger.Entry{e, e}}); err == nil {
			t.Fatal("one key twice in a run was accepted")
		}
		if !bytes.Equal(before, read(t, path)) {
			t.Error("the failed run changed the file")
		}
		if files, _ := os.ReadDir(filepath.Dir(path)); len(files) != 1 {
			t.Errorf("files left behind: %v", files)
		}
	})

	t.Run("healthy-run-leaves-empty-ledger", func(t *testing.T) {
		path := emptyLedger(t)
		if res := apply(t, path, t1, readAll); len(res.Ages) != 0 || len(res.Warnings) != 0 {
			t.Errorf("result = %+v", res)
		}
		if n := len(rows(t, path)); n != 0 {
			t.Errorf("%d rows, want 0", n)
		}
	})
}

func readAll(string) bool  { return true }
func readNone(string) bool { return false }

// emptyLedger returns the path of a ledger that an earlier, healthy run left.
func emptyLedger(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.json")
	apply(t, path, t0.Add(-time.Hour), readAll)
	return path
}

func apply(t *testing.T, path string, at time.Time, wasRead func(string) bool, entries ...ledger.Entry) ledger.Result {
	t.Helper()
	res, err := ledger.Apply(path, ledger.Run{At: at, Entries: entries, WasRead: wasRead})
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches(ledgerContract, read(t, path)); err != nil {
		t.Fatalf("the file does not match the contract: %v\n%s", err, read(t, path))
	}
	return res
}

func entry(t *testing.T, topic string, observed int) ledger.Entry {
	t.Helper()
	return entryWith(t, topic, known(t, 3), known(t, observed))
}

func entryWith(t *testing.T, topic string, declared, observed graph.Fact) ledger.Entry {
	t.Helper()
	r, err := record.New(
		record.Resource{Engine: "strimzi", Kind: "KafkaTopic", Namespace: "kafka", Name: topic},
		known(t, 1), known(t, "op"),
		&record.Difference{Field: "partitions", Side: record.Application, Declared: declared, Observed: observed}, t0)
	if err != nil {
		t.Fatal(err)
	}
	return ledger.Entry{Record: r, Bound: known(t, 120)}
}

func known(t *testing.T, v any) graph.Fact {
	t.Helper()
	f, err := graph.Known(v, "test")
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func key(e ledger.Entry) string { return *e.Record.Key }

func wantAge(t *testing.T, a ledger.Age, seconds int64, minimum bool) {
	t.Helper()
	v, ok := a.Seconds.Value()
	n, _ := v.(json.Number)
	if got, _ := n.Int64(); !ok || got != seconds || a.IsMinimum != minimum {
		t.Errorf("age = %v (known %v), minimum %v; want %d, %v", v, ok, a.IsMinimum, seconds, minimum)
	}
}

func wantUnknown(t *testing.T, a ledger.Age) {
	t.Helper()
	if a.Seconds.IsKnown() || a.Seconds.Reason() != graph.NoHistory || a.IsMinimum {
		t.Errorf("age = %+v, want unknown, %s", a, graph.NoHistory)
	}
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return b
}

func rows(t *testing.T, path string) []map[string]any {
	t.Helper()
	var out []map[string]any
	if err := json.Unmarshal(read(t, path), &out); err != nil {
		t.Fatal(err)
	}
	return out
}
