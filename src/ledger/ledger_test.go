package ledger

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/tests/contract"
)

var (
	t0 = time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	t1 = t0.Add(time.Hour)
)

func known(v any) graph.Fact {
	f, err := graph.Known(v, "test")
	if err != nil {
		panic(err)
	}
	return f
}

func entry(name string, observed int) Entry {
	r, err := record.New(record.Resource{Engine: "strimzi", Kind: "KafkaUser", Namespace: "kafka", Name: name},
		known(1), known("op"),
		&record.Difference{Field: "acl.read", Side: record.Application, Declared: known("absent"), Observed: known(observed)}, t0)
	if err != nil {
		panic(err)
	}
	return Entry{Record: r, Bound: known(120)}
}

func all(string) bool { return true }

func file(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ledger.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func content(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func mustApply(t *testing.T, path string, run Run) Result {
	t.Helper()
	res, err := Apply(path, run)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestStartSource(t *testing.T) {
	before, future := t0.Add(-time.Minute), t0.Add(time.Minute)
	for name, c := range map[string]struct {
		existed bool
		clock   *time.Time
		want    StartSource
		warns   bool
	}{
		"engine clock, no file":    {false, &before, EngineClock, true},
		"engine clock, with file":  {true, &before, EngineClock, false},
		"no clock, with file":      {true, nil, FirstSample, false},
		"no clock, no file":        {false, nil, Unknown, true},
		"clock ahead, with file":   {true, &future, FirstSample, true},
		"zero clock, without file": {false, &time.Time{}, Unknown, true},
	} {
		path := file(t, emptyFile)
		if !c.existed {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
		e := entry("a", 1)
		e.EngineStart = c.clock
		res := mustApply(t, path, Run{At: t0, Entries: []Entry{e}, WasRead: all})
		if !strings.Contains(content(t, path), `"start_source": "`+string(c.want)+`"`) {
			t.Errorf("%s: want %s in\n%s", name, c.want, content(t, path))
		}
		if (len(res.Warnings) > 0) != c.warns {
			t.Errorf("%s: warnings %v", name, res.Warnings)
		}
	}
}

// Only last_seen may change, even if the bound or the engine's clock did.
func TestRefreshChangesOnlyLastSeen(t *testing.T) {
	path := file(t, emptyFile)
	e := entry("a", 1)
	mustApply(t, path, Run{At: t0, Entries: []Entry{e}, WasRead: all})
	want := strings.Replace(content(t, path), `"last_seen": "2026-12-22T08`, `"last_seen": "2026-12-22T09`, 1)
	earlier := t0.Add(-time.Hour)
	e.Bound, e.EngineStart = known(999), &earlier
	mustApply(t, path, Run{At: t1, Entries: []Entry{e}, WasRead: all})
	if got := content(t, path); got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

// An ACL that nobody declared is removed. No record mentions its key again, so
// the row can close only because the ACLs as a whole were read.
func TestRowOfVanishedThingCloses(t *testing.T) {
	path := file(t, emptyFile)
	mustApply(t, path, Run{At: t0, Entries: []Entry{entry("my-cluster:User:bob", 1), entry("c2:User:eve", 1)}, WasRead: all})
	res := mustApply(t, path, Run{At: t1, WasRead: func(key string) bool { return strings.Contains(key, "|my-cluster:") }})
	if len(res.Ages) != 1 || strings.Contains(content(t, path), "bob") || !strings.Contains(content(t, path), "eve") {
		t.Errorf("ages %v\n%s", res.Ages, content(t, path))
	}
}

func TestDamagedFileIsTreatedAsDeleted(t *testing.T) {
	path := file(t, emptyFile)
	e := entry("a", 1)
	mustApply(t, path, Run{At: t0, Entries: []Entry{e}, WasRead: all})
	whole := content(t, path)
	for name, bad := range map[string]string{
		"empty":      "",
		"cut early":  whole[:5],
		"cut late":   whole[:len(whole)-20],
		"bad source": strings.Replace(whole, "first_sample", "guess", 1),
		"bad key":    strings.Replace(whole, "|a|", "|", 1),
		"bad hash":   strings.Replace(whole, "sha256:", "md5:", 1),
		"bad bound":  strings.Replace(whole, `"value": 120`, `"value": "soon"`, 1),
		"local time": strings.Replace(whole, `:00Z"`, `:00+05:30"`, 1),
	} {
		if bad == whole {
			t.Fatalf("%s: nothing was changed", name)
		}
		path := file(t, bad)
		res := mustApply(t, path, Run{At: t1, Entries: []Entry{e}, WasRead: all})
		if a := res.Ages[*e.Record.Key]; a.Seconds.IsKnown() || len(res.Warnings) != 1 {
			t.Errorf("%s: %+v", name, res)
		}
		if _, err := decode([]byte(content(t, path))); err != nil {
			t.Errorf("%s: still damaged: %v", name, err)
		}
	}
}

func TestOtherFilesAreNotOverwritten(t *testing.T) {
	for _, other := range []string{"export PATH=/bin\n", "[section]\nx=1\n", `{"a":1}`, `["x"]`, "null", "\n"} {
		path := file(t, other)
		_, err := Apply(path, Run{At: t0, WasRead: all})
		if !errors.Is(err, ErrNotLedger) || content(t, path) != other {
			t.Errorf("%q: %v, now %q", other, err, content(t, path))
		}
	}
	dir := t.TempDir()
	if _, err := Apply(dir, Run{At: t0, WasRead: all}); err == nil {
		t.Error("a directory was accepted")
	}
}

func TestClockSetBackGivesUnknownAge(t *testing.T) {
	path := file(t, emptyFile)
	e := entry("a", 1)
	mustApply(t, path, Run{At: t1, Entries: []Entry{e}, WasRead: all})
	if a := mustApply(t, path, Run{At: t0, Entries: []Entry{e}, WasRead: all}).Ages[*e.Record.Key]; a.Seconds.IsKnown() {
		t.Errorf("age = %+v", a)
	}
}

func TestChangeDuringTheRunIsReported(t *testing.T) {
	path := file(t, emptyFile)
	run := Run{At: t0, WasRead: all, Entries: []Entry{entry("a", 1)}}
	mustApply(t, path, run)
	run.Entries = nil
	run.WasRead = func(string) bool { // another process writes while we work
		if err := os.WriteFile(path, []byte(emptyFile), 0o600); err != nil {
			t.Error(err)
		}
		return true
	}
	if res := mustApply(t, path, run); len(res.Warnings) != 1 {
		t.Errorf("warnings = %v", res.Warnings)
	}
}

func TestBadRunIsRefused(t *testing.T) {
	bad := entry("a", 1)
	bad.Bound = known("soon")
	none := entry("a", 1)
	none.Bound = graph.Fact{}
	for name, run := range map[string]Run{
		"no time":        {WasRead: all},
		"no WasRead":     {At: t0},
		"bound is text":  {At: t0, WasRead: all, Entries: []Entry{bad}},
		"bound is empty": {At: t0, WasRead: all, Entries: []Entry{none}},
	} {
		path := file(t, emptyFile)
		if _, err := Apply(path, run); !errors.Is(err, ErrRun) || content(t, path) != emptyFile {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestContractHasTheSixFieldsOfTheNote(t *testing.T) {
	path := file(t, emptyFile)
	mustApply(t, path, Run{At: t0, Entries: []Entry{entry("a", 1)}, WasRead: all})
	const schema = "../../contracts/ledger.schema.json"
	if err := contract.Matches(schema, []byte(content(t, path))); err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(content(t, path)), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows[0]) != 6 {
		t.Errorf("a row has %d fields", len(rows[0]))
	}
	rows[0]["closed_at"] = "2026-12-22T08:00:00Z"
	extra, _ := json.Marshal(rows)
	if contract.Matches(schema, extra) == nil {
		t.Error("the contract accepts a seventh field")
	}
}
