// Package ledger remembers when each open divergence was first seen, in one
// file that is safe to delete at any moment. It keeps nothing about a
// divergence once it is closed. The file's form is in
// contracts/ledger.schema.json.
package ledger

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/strictjson"
)

var (
	// ErrNotLedger means that the path holds some other file, which Apply
	// refuses to overwrite.
	ErrNotLedger = errors.New("file is not a ledger")
	// ErrRun means that the caller's input is wrong.
	ErrRun = errors.New("bad run")

	errDamaged = errors.New("damaged ledger")
)

// StartSource says where a row's first_seen came from.
type StartSource string

const (
	EngineClock StartSource = "engine_clock"
	FirstSample StartSource = "first_sample"
	Unknown     StartSource = "unknown"
)

// Entry is one record of a run, with what the ledger needs to know about it.
type Entry struct {
	Record record.Record
	// EngineStart is when the engine's own clock says the problem began. Nil
	// if the engine does not say.
	EngineStart *time.Time
	// Bound is the convergence bound in seconds that applies now.
	Bound graph.Fact
}

// Run is what one run found.
type Run struct {
	At      time.Time
	Entries []Entry
	// WasRead reports whether this run read the field that a key is about.
	// It is asked about keys from earlier runs too, including keys of things
	// that no longer exist. Only a key that was read can be closed. It is a
	// function because a caller that has read every ACL knows that a missing
	// one is gone, but cannot list the keys of rules it did not find.
	WasRead func(key string) bool
}

// Age is how long a divergence has been open.
type Age struct {
	Seconds graph.Fact
	// IsMinimum means that the divergence is at least this old.
	IsMinimum bool
}

// Result is what the ledger knows after a run.
type Result struct {
	Ages     map[string]Age // by key, for every open divergence
	Warnings []string
}

type row struct {
	Key          string      `json:"key"`
	FirstSeen    time.Time   `json:"first_seen"`
	LastSeen     time.Time   `json:"last_seen"`
	StateHash    string      `json:"state_hash"`
	StartSource  StartSource `json:"start_source"`
	BoundInForce graph.Fact  `json:"bound_in_force"`
}

// Apply updates the ledger at path with one run, and returns the age of every
// open divergence. On an error, the file is as it was.
func Apply(path string, run Run) (Result, error) {
	if run.At.IsZero() || run.WasRead == nil {
		return Result{}, fmt.Errorf("%w: a time and WasRead are required", ErrRun)
	}
	now := run.At.UTC()

	before, readErr := os.ReadFile(path)
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		return Result{}, readErr
	}
	existed := readErr == nil

	var res Result
	var old []row
	if !existed {
		res.Warnings = append(res.Warnings, "no ledger found: ages are unknown unless the engine's clock gives them")
	} else {
		var err error
		old, err = parse(before)
		if errors.Is(err, errDamaged) {
			existed = false
			res.Warnings = append(res.Warnings, fmt.Sprintf("%v: treated as deleted, so ages are unknown unless the engine's clock gives them", err))
		} else if err != nil {
			return Result{}, fmt.Errorf("%s: %w", path, err)
		}
	}

	rows, warnings, err := update(old, existed, run, now)
	if err != nil {
		return Result{}, err
	}
	res.Warnings = append(res.Warnings, warnings...)

	res.Ages = make(map[string]Age, len(rows))
	for _, r := range rows {
		if res.Ages[r.Key], err = age(r, now); err != nil {
			return Result{}, err
		}
	}

	changed, err := replace(path, before, rows)
	if err != nil {
		return Result{}, err
	}
	if changed {
		res.Warnings = append(res.Warnings, "the ledger changed while this run was updating it: the other update is lost")
	}
	return res, nil
}

// update works out the new rows. It opens, refreshes, restarts and closes.
func update(old []row, existed bool, run Run, now time.Time) (rows []row, warnings []string, err error) {
	previous := make(map[string]row, len(old))
	for _, r := range old {
		previous[r.Key] = r
	}

	mentioned := make(map[string]bool, len(run.Entries))
	for _, e := range run.Entries {
		if err := e.Record.Validate(); err != nil {
			return nil, nil, err
		}
		if e.Record.Key == nil {
			continue // converged: there is no divergence to age
		}
		key := *e.Record.Key
		if mentioned[key] {
			return nil, nil, fmt.Errorf("%w: key %s appears twice", ErrRun, key)
		}
		mentioned[key] = true

		prior, open := previous[key]
		if e.Record.Outcome != record.Diverged {
			// The run could not tell. An open row stays as it was.
			if open {
				rows = append(rows, prior)
			}
			continue
		}
		if err := checkBound(e.Bound); err != nil {
			return nil, nil, fmt.Errorf("%w: %s: %w", ErrRun, key, err)
		}
		if open && prior.StateHash == *e.Record.StateHash {
			prior.LastSeen = now
			rows = append(rows, prior)
			continue
		}

		r := row{Key: key, FirstSeen: now, LastSeen: now, StateHash: *e.Record.StateHash, BoundInForce: e.Bound, StartSource: Unknown}
		if existed {
			r.StartSource = FirstSample
		}
		if e.EngineStart != nil {
			if e.EngineStart.IsZero() || e.EngineStart.After(now) {
				warnings = append(warnings, fmt.Sprintf("%s: the engine's start time %s is not in the past and was not used", key, e.EngineStart.UTC().Format(time.RFC3339)))
			} else {
				r.FirstSeen, r.StartSource = e.EngineStart.UTC(), EngineClock
			}
		}
		rows = append(rows, r)
	}

	for _, r := range old {
		if !mentioned[r.Key] && !run.WasRead(r.Key) {
			rows = append(rows, r)
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.Key, b.Key) })
	return rows, warnings, nil
}

// age is the time from the start to when the divergence was last seen. For a
// row that this run could not check, that is a minimum: it was still wrong
// then, and nothing is known about the time since.
func age(r row, now time.Time) (Age, error) {
	open := r.LastSeen.Sub(r.FirstSeen)
	if r.StartSource == Unknown || open < 0 { // below zero if the clock was set back
		f, err := graph.Unknown(graph.NoHistory, "start time")
		return Age{Seconds: f}, err
	}
	f, err := graph.Known(int64(open/time.Second), "ledger, start from "+string(r.StartSource))
	return Age{Seconds: f, IsMinimum: r.StartSource == FirstSample || !r.LastSeen.Equal(now)}, err
}

// The writer starts every ledger in one of these ways, so a damaged ledger can
// be told from a file of some other kind.
const (
	emptyFile = "[]\n"
	fileStart = "[\n  {\n    \"key\": "
)

func parse(data []byte) ([]row, error) {
	rows, err := decode(data)
	if err == nil {
		return rows, nil
	}
	if strings.HasPrefix(string(data), fileStart) || strings.HasPrefix(fileStart, string(data)) {
		return nil, fmt.Errorf("%w: %w", errDamaged, err)
	}
	return nil, fmt.Errorf("%w: %w; delete it to start a new ledger", ErrNotLedger, err)
}

func decode(data []byte) ([]row, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, fmt.Errorf("%w: null", strictjson.ErrShape)
	}
	rows := make([]row, len(raw))
	seen := make(map[string]bool, len(raw))
	for i, b := range raw {
		r := &rows[i]
		err := strictjson.Fields(b,
			strictjson.Field{Name: "key", Dest: &r.Key},
			strictjson.Field{Name: "first_seen", Dest: &r.FirstSeen},
			strictjson.Field{Name: "last_seen", Dest: &r.LastSeen},
			strictjson.Field{Name: "state_hash", Dest: &r.StateHash},
			strictjson.Field{Name: "start_source", Dest: &r.StartSource},
			strictjson.Field{Name: "bound_in_force", Dest: &r.BoundInForce},
		)
		if err == nil {
			err = r.validate()
		}
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", i, err)
		}
		if seen[r.Key] {
			return nil, fmt.Errorf("row %d: key %s appears twice", i, r.Key)
		}
		seen[r.Key] = true
	}
	return rows, nil
}

var hashForm = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func (r row) validate() error {
	if _, err := record.ParseKey(r.Key); err != nil {
		return err
	}
	if r.FirstSeen.Location() != time.UTC || r.LastSeen.Location() != time.UTC {
		return errors.New("a time is not in UTC")
	}
	if !hashForm.MatchString(r.StateHash) {
		return fmt.Errorf("state_hash is %q", r.StateHash)
	}
	if !slices.Contains([]StartSource{EngineClock, FirstSample, Unknown}, r.StartSource) {
		return fmt.Errorf("start_source is %q", r.StartSource)
	}
	return checkBound(r.BoundInForce)
}

func checkBound(f graph.Fact) error {
	if _, err := f.MarshalJSON(); err != nil {
		return fmt.Errorf("bound: %w", err)
	}
	v, known := f.Value()
	if !known {
		return nil
	}
	n, ok := v.(json.Number)
	if seconds, err := n.Float64(); !ok || err != nil || seconds < 0 {
		return fmt.Errorf("bound: %v is not a number of seconds", v)
	}
	return nil
}

// replace writes the rows to a new file and puts it in place of the old one in
// one step, so a crash leaves either the old ledger or the new one. It reports
// whether someone else changed the file since it was read.
func replace(path string, before []byte, rows []row) (changed bool, err error) {
	out := []byte(emptyFile)
	if len(rows) > 0 {
		raw, err := strictjson.Encode(rows)
		if err != nil {
			return false, err
		}
		var b bytes.Buffer
		if err := json.Indent(&b, raw, "", "  "); err != nil {
			return false, err
		}
		b.WriteByte('\n')
		out = b.Bytes()
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".ledger-*")
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(tmp.Name())
		}
	}()
	_, err = tmp.Write(out)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return false, err
	}

	// A file that has gone reads as nil, which is also what before holds when
	// there was no file.
	current, readErr := os.ReadFile(path)
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		err = readErr
		return false, err
	}
	err = os.Rename(tmp.Name(), path)
	return !bytes.Equal(before, current), err
}

// OpenRow is what a watcher needs to know about a row, to see what a run changed.
type OpenRow struct {
	StateHash string
	Late      bool // it was over its bound when last seen
}

// Open returns the open rows by key. A missing or damaged ledger has none.
func Open(path string) (map[string]OpenRow, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	out := map[string]OpenRow{}
	rows, err := parse(data)
	if err != nil && !errors.Is(err, errDamaged) {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for _, r := range rows {
		late := false
		if v, ok := r.BoundInForce.Value(); ok && r.StartSource != Unknown {
			limit, _ := v.(json.Number).Float64()
			late = r.LastSeen.Sub(r.FirstSeen).Seconds() > limit
		}
		out[r.Key] = OpenRow{StateHash: r.StateHash, Late: late}
	}
	return out, nil
}
