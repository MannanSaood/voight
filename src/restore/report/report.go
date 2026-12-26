// Package report turns the log of a drill and its comparison into one verdict,
// as JSON and as one page.
package report

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/replay"
	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/strictjson"
	"github.com/MannanSaood/voight/src/unverifiable"
)

const (
	Restored    = "restored"
	NotRestored = "not_restored"
	Unknown     = "unknown"
)

type Stage struct {
	Name    string `json:"name"`
	Result  string `json:"result"`
	Seconds int64  `json:"seconds"`
}

type Report struct {
	Verdict         string                 `json:"verdict"`
	Reasons         []string               `json:"reasons"`
	Stages          []Stage                `json:"stages"`
	RestoreSeconds  graph.Fact             `json:"restore_seconds"`
	LostSinceBackup graph.Fact             `json:"lost_since_backup"`
	Differences     []record.Record        `json:"differences"`
	Accepted        []equivalence.Accepted `json:"accepted"`
	Unknowns        []string               `json:"unknowns"`
	Versions        replay.Versions        `json:"versions"`
}

// Build applies the verdict rule. The result is nil if nothing was compared.
func Build(log drill.Log, result *equivalence.Result) *Report {
	r := &Report{Reasons: []string{}, Stages: []Stage{}, Differences: []record.Record{}, Accepted: []equivalence.Accepted{}, Unknowns: []string{}, Versions: log.Versions,
		RestoreSeconds:  finding.Unknown(graph.NoEngineSignal, "the moment when Verify found nothing"),
		LostSinceBackup: finding.Unknown(graph.NotProbed, "messages written after the backup")}
	failed, unsure := false, false
	times := map[string]drill.Stage{}
	for _, s := range log.Stages {
		times[s.Name] = s
		r.Stages = append(r.Stages, Stage{s.Name, s.Result, int64(s.EndedAt.Sub(s.StartedAt) / time.Second)})
		switch s.Result {
		case drill.Failed:
			failed = true
			r.Reasons = append(r.Reasons, "stage "+s.Name+" failed")
		case drill.Unknown:
			unsure = true
			r.Reasons = append(r.Reasons, "nothing proves that stage "+s.Name+" happened")
		}
	}
	for _, name := range drill.Names() {
		if _, ran := times[name]; !ran {
			unsure = true
			r.Reasons = append(r.Reasons, "stage "+name+" was not run")
		}
	}
	if from, to := times[drill.Restore], times[drill.Settle]; from.Result == drill.Done && to.Result == drill.Done {
		r.RestoreSeconds = finding.Known(int64(to.EndedAt.Sub(from.StartedAt)/time.Second), "from the start of the restore until Verify found nothing")
	} else {
		r.Unknowns = append(r.Unknowns, "restore time: "+unverifiable.Phrase(r.RestoreSeconds))
	}

	if result == nil {
		unsure = true
		r.Reasons = append(r.Reasons, "the two clusters were not compared")
	} else {
		if result.Result != equivalence.Equivalent {
			r.Reasons = append(r.Reasons, "the comparison says "+strings.ReplaceAll(result.Result, "_", " "))
		}
		r.compare(result)
		failed = failed || result.Result == equivalence.NotEquivalent
		unsure = unsure || result.Result == equivalence.Unknown
	}
	if !r.LostSinceBackup.IsKnown() {
		r.Unknowns = append(r.Unknowns, "messages lost since the backup: "+unverifiable.Phrase(r.LostSinceBackup))
	}

	r.Verdict = Restored
	if unsure {
		r.Verdict = Unknown
	}
	if failed {
		r.Verdict = NotRestored
	}
	if r.Verdict == Restored {
		r.Reasons = append(r.Reasons, "every stage finished, and the comparison found no difference")
	}
	return r
}

func (r *Report) compare(e *equivalence.Result) {
	r.Accepted, r.LostSinceBackup = e.Accepted, e.Messages.AfterBackupLost
	unread := 0
	for _, d := range e.Differences {
		if d.Outcome != record.Unverifiable {
			r.Differences = append(r.Differences, d)
			continue
		}
		unread++
		why := d.Difference.Observed
		if !d.Difference.Declared.IsKnown() {
			why = d.Difference.Declared
		}
		r.Unknowns = append(r.Unknowns, *d.Key+": "+unverifiable.Phrase(why))
	}
	if n := len(r.Differences); n > 0 {
		r.Reasons = append(r.Reasons, fmt.Sprintf("%d differences between the two clusters", n))
	}
	if n := len(e.Messages.Missing); n > 0 {
		r.Reasons = append(r.Reasons, fmt.Sprintf("%d of %d messages from before the backup are missing", n, e.Messages.Expected))
	}
	if !e.Messages.Found.IsKnown() {
		unread++
		r.Unknowns = append(r.Unknowns, "messages from before the backup: "+unverifiable.Phrase(e.Messages.Found))
	}
	if unread > 0 {
		r.Reasons = append(r.Reasons, fmt.Sprintf("%d comparisons could not be made", unread))
	}
	for _, x := range e.Identity {
		if !x.Owner.IsKnown() { // listed, and not part of the verdict
			r.Unknowns = append(r.Unknowns, "listener "+x.Listener+": "+unverifiable.Say("owner not read"))
		}
	}
}

func (r *Report) ExitCode() int {
	switch r.Verdict {
	case Restored:
		return 0
	case NotRestored:
		return 1
	}
	return 2
}

// Page is the report for a reader.
func (r *Report) Page() string {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	p("# Restore drill: %s\n", strings.ReplaceAll(r.Verdict, "_", " "))
	for _, x := range r.Reasons {
		p("- %s", x)
	}
	p("\n## Time\n")
	if v, known := r.RestoreSeconds.Value(); known {
		p("Restore time: %v seconds, from the start of the restore until Verify found nothing.", v)
	} else {
		p("Restore time unknown.")
	}
	p("This was a disposable cluster with little data and no real load. Production will need another time.\n")
	for _, s := range r.Stages {
		p("- %s: %s, %d seconds", s.Name, s.Result, s.Seconds)
	}
	p("\n## Lost since the backup\n")
	if v, known := r.LostSinceBackup.Value(); known {
		p("%v messages that were written after the backup are gone. That is expected, and does not change the verdict.", v)
	} else {
		p("Not known.")
	}
	p("\n## Differences: %d\n", len(r.Differences))
	for _, d := range r.Differences {
		p("- %s: %s before, %s after", *d.Key, say(d.Difference.Declared), say(d.Difference.Observed))
	}
	p("\n## Accepted changes: %d\n", len(r.Accepted))
	for _, a := range r.Accepted {
		p("- %s: %s", a.What, a.Why)
	}
	p("\n## Could not be checked: %d\n", len(r.Unknowns))
	for _, u := range r.Unknowns {
		p("- %s", u)
	}
	p("\n## Versions\n")
	p("Kubernetes %s, Strimzi %s, Kafka %s", say(r.Versions.Kubernetes), say(r.Versions.Strimzi), say(r.Versions.Kafka))
	return b.String()
}

func say(f graph.Fact) string {
	v, known := f.Value()
	if !known {
		return unverifiable.Phrase(f)
	}
	b, err := strictjson.Encode(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return strings.Trim(string(b), `"`)
}

// Compare reads before.json, after.json and messages.json from the directory of
// a drill, and writes equivalence.json there.
func Compare(dir string) (*equivalence.Result, error) {
	snap := func(name string) (*snapshot.Snapshot, error) {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return snapshot.Read(f)
	}
	before, errB := snap("before.json")
	after, errA := snap("after.json")
	b, errM := os.ReadFile(filepath.Join(dir, "messages.json"))
	if err := errors.Join(errB, errA, errM); err != nil {
		return nil, err
	}
	m, err := equivalence.ReadMessages(b)
	if err != nil {
		return nil, err
	}
	r, err := equivalence.Compare(before, after, m)
	if err != nil {
		return nil, err
	}
	return r, write(filepath.Join(dir, "equivalence.json"), r)
}

// Write makes the report of the drill in a directory. A drill that stopped
// early has no second snapshot, and still gets a report.
func Write(dir string) (*Report, error) {
	b, err := os.ReadFile(filepath.Join(dir, "log.json"))
	if err != nil {
		return nil, err
	}
	log, err := drill.ReadLog(b)
	if err != nil {
		return nil, err
	}
	var result *equivalence.Result
	settled := slices.ContainsFunc(log.Stages, func(s drill.Stage) bool { return s.Name == drill.Settle })
	if _, err := os.Stat(filepath.Join(dir, "after.json")); err == nil && settled {
		if result, err = Compare(dir); err != nil {
			return nil, err
		}
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	r := Build(log, result)
	if err := write(filepath.Join(dir, "report.json"), r); err != nil {
		return nil, err
	}
	return r, os.WriteFile(filepath.Join(dir, "report.md"), []byte(r.Page()), 0o644)
}

// write refuses content of a key or certificate. The page shows nothing that is
// not in the JSON, so checking the JSON is enough.
func write(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if strings.Contains(string(b), "-----BEGIN") {
		return fmt.Errorf("%s would show the content of a key or certificate, so it was not written", filepath.Base(path))
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
