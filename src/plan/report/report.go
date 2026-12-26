// Package report puts a plan and what happened on the shadow into one folder,
// with a verdict that follows from them by a fixed rule.
package report

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/plan/checkpoint"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/plan/rollback"
	"github.com/MannanSaood/voight/src/plan/shadow"
	"github.com/MannanSaood/voight/src/strictjson"
	"github.com/MannanSaood/voight/src/unverifiable"
)

const missing = "missing"

type Step struct {
	ID            string  `json:"id"`
	Class         string  `json:"class"`
	Checkpoint    string  `json:"checkpoint"`
	Rollback      string  `json:"rollback"`
	Detectability *string `json:"detectability"`
}

// Evidence is the result. See contracts/evidence.schema.json.
type Evidence struct {
	Verdict     string                `json:"verdict"`
	Reasons     []string              `json:"reasons"`
	Steps       []Step                `json:"steps"`
	Differences []shadow.Difference   `json:"differences"`
	Unknowns    []string              `json:"unknowns"`
	Facts       []facts.Entry         `json:"facts"`
	Versions    map[string]graph.Fact `json:"versions"`

	plan *build.Plan
}

// Input is what a shadow run left behind. Anything can be missing.
type Input struct {
	Plan        *build.Plan
	Run         *shadow.Run
	Checkpoints map[string]*checkpoint.Result
	Rollbacks   map[string]*rollback.Result
	Records     bool
}

// Build applies the verdict rule: no-go for a refusal, a checkpoint that was not
// met or a rollback that did not restore. Otherwise incomplete if something that
// a step needs is unknown or was not run. Otherwise go.
func Build(in Input, set facts.Set) *Evidence {
	p := in.Plan
	e := &Evidence{Reasons: []string{}, Steps: []Step{}, Differences: []shadow.Difference{}, Unknowns: append([]string{}, p.Unknowns...), Facts: []facts.Entry{}, Versions: p.Current, plan: p}
	stop, open := p.Verdict == build.NoGo, p.Verdict == build.Incomplete
	no := func(format string, a ...any) { stop = true; e.Reasons = append(e.Reasons, fmt.Sprintf(format, a...)) }
	gap := func(format string, a ...any) { open = true; e.Reasons = append(e.Reasons, fmt.Sprintf(format, a...)) }

	var used []string
	for _, r := range p.Reasons {
		text := r.Text
		if r.Fact != nil {
			used = append(used, *r.Fact)
			text += " Source: " + *r.Source
		}
		e.Reasons = append(e.Reasons, text)
	}
	ran := map[string]string{}
	if in.Run != nil {
		e.Differences = in.Run.Differences
		for _, s := range in.Run.Steps {
			ran[s.ID] = s.Result
		}
	} else if len(p.Steps) > 0 {
		gap("The plan was not run on a shadow.")
	}

	for _, s := range p.Steps {
		used = append(used, s.Facts...)
		class, known := s.Class()
		x := Step{ID: s.ID, Class: string(class), Checkpoint: missing, Rollback: missing}
		if !known {
			x.Class = "unknown"
			gap("The class of step %s is not known.", s.ID)
		}
		if in.Run != nil && ran[s.ID] != shadow.Done {
			gap("Step %s was not finished on the shadow: %s.", s.ID, strings.ReplaceAll(orMissing(ran[s.ID]), "_", " "))
		}
		if c := in.Checkpoints[s.ID]; c != nil {
			x.Checkpoint, x.Detectability = c.Result, c.Detectability
			for _, key := range c.UnverifiableNew {
				e.Unknowns = append(e.Unknowns, "after step "+s.ID+": "+key)
			}
		}
		switch x.Checkpoint {
		case checkpoint.NotMet:
			no("The checkpoint of step %s was not met: %s.", s.ID, strings.Join(in.Checkpoints[s.ID].Reasons, "; "))
		case checkpoint.Unknown:
			gap("The checkpoint of step %s is unknown: %s.", s.ID, strings.Join(in.Checkpoints[s.ID].Reasons, "; "))
		case missing:
			gap("Step %s has no checkpoint result.", s.ID)
		}
		if b := in.Rollbacks[s.ID]; b != nil {
			x.Rollback = b.Result
		}
		switch {
		case x.Rollback == rollback.NotRestored:
			no("The rollback of step %s did not restore the state: %s.", s.ID, strings.Join(append(slices.Clone(in.Rollbacks[s.ID].Differences), in.Rollbacks[s.ID].Reasons...), "; "))
		case class == graph.Reversible && x.Rollback == missing:
			gap("The rollback of step %s was not tested, although the plan calls the step reversible.", s.ID)
		case class == graph.Reversible && x.Rollback != rollback.Restored:
			gap("The rollback of step %s is not proved: %s.", s.ID, strings.Join(in.Rollbacks[s.ID].Reasons, "; "))
		}
		e.Steps = append(e.Steps, x)
	}

	slices.Sort(used)
	for _, id := range slices.Compact(used) {
		f, ok := set.Get(id)
		if !ok {
			gap("Fact %s is no longer among the facts.", id)
			continue
		}
		if f.NeedsCheck != "" {
			gap("The source of fact %s must be read again.", id)
		}
		e.Facts = append(e.Facts, f)
	}
	if !in.Records && len(p.Steps) > 0 {
		e.Unknowns = append(e.Unknowns, "the records of the shadow run were not kept")
	}

	e.Verdict = build.Go
	if open {
		e.Verdict = build.Incomplete
	}
	if stop {
		e.Verdict = build.NoGo
	}
	if e.Verdict == build.Go {
		if len(p.Steps) == 0 {
			e.Reasons = append(e.Reasons, "Nothing has to change.")
		} else {
			e.Reasons = append(e.Reasons, "Every step met its checkpoint on the shadow, and every reversible step was run back.")
		}
	}
	return e
}

func orMissing(s string) string {
	if s == "" {
		return missing
	}
	return s
}

func (e *Evidence) ExitCode() int { return (&build.Plan{Verdict: e.Verdict}).ExitCode() }

// Page is the report for a reader.
func (e *Evidence) Page() string {
	var b strings.Builder
	p := func(format string, a ...any) { fmt.Fprintf(&b, format+"\n", a...) }
	list := func(title string, lines []string) {
		p("\n## %s\n", title)
		if len(lines) == 0 {
			p("None.")
		}
		for _, l := range lines {
			p("- %s", l)
		}
	}
	p("# Upgrade plan for %s: %s\n", e.plan.Cluster, e.Verdict)
	p("Window: %s to %s\n", e.plan.Window.Start.Format("2006-01-02 15:04 MST"), e.plan.Window.End.Format("2006-01-02 15:04 MST"))
	for _, r := range e.Reasons {
		p("- %s", r)
	}
	p("\n## Steps\n")
	if len(e.Steps) == 0 {
		p("None.")
	} else {
		p("| | Step | From | To | Way back | Checkpoint | Rollback |\n| --- | --- | --- | --- | --- | --- | --- |")
	}
	var oneWay []string
	for i, s := range e.Steps {
		step := e.plan.Steps[i]
		p("| %d | %s %s | %s | %s | %s | %s | %s |", step.Order, step.Engine, step.Operation, step.From, step.To, s.Class, words(s.Checkpoint), words(s.Rollback))
		if s.Class == string(graph.OneWay) {
			oneWay = append(oneWay, fmt.Sprintf("**Step %d, %s, has no way back.** After it, only a restore from a backup returns to the earlier state. See docs/restore.md, and run a drill first.", step.Order, step.ID))
		}
	}
	if len(oneWay) > 0 {
		list("One-way steps", oneWay)
	}

	var differences []string
	for _, d := range e.Differences {
		differences = append(differences, fmt.Sprintf("%s: %s in the original, %s in the shadow. Matters for %s.", d.What, say(d.Original), say(d.Shadow), d.MattersFor))
	}
	list("How the shadow was unlike the original", differences)
	list("Not known", e.Unknowns)
	var sources []string
	for _, f := range e.Facts {
		who := "read by a person"
		if f.ReadBy != "person" {
			who = "read by an AI assistant, and not checked by a person"
		}
		line := fmt.Sprintf("%s: %s [Source](%s), %s, %s.", f.ID, f.Statement, f.Source, f.CheckedOn, who)
		if f.Condition != nil {
			line += " Condition: " + *f.Condition + "."
		}
		if f.Inferred != nil {
			line += " Not said by the source: " + *f.Inferred
		}
		sources = append(sources, strings.ReplaceAll(line, "..", "."))
	}
	list("Facts", sources)

	p("\n## Commands\n")
	p("For a person to read and run. Nothing here was run on the original cluster.")
	for _, s := range e.plan.Steps {
		p("\n### %d. %s\n\nMust be true afterwards: %s\n\n```sh\n%s\n```\n", s.Order, s.ID, s.Checkpoint, s.ForwardCommand)
		if s.ReverseCommand != nil {
			p("Way back:\n\n```sh\n%s\n```", *s.ReverseCommand)
		} else if class, known := s.Class(); known {
			p("There is no way back (%s). See docs/restore.md.", class)
		} else {
			p("Whether there is a way back is not known.")
		}
	}
	return b.String()
}

func words(s string) string { return strings.ReplaceAll(s, "_", " ") }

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

// Write reads the directory of a shadow run and writes the bundle to an empty
// one, so that no file of an earlier run is mixed in.
func Write(from, to string, set facts.Set) (*Evidence, error) {
	if left, err := os.ReadDir(to); err == nil && len(left) > 0 {
		return nil, fmt.Errorf("%s is not empty", to)
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	keep := map[string][]byte{}
	read := func(name string) ([]byte, error) {
		b, err := os.ReadFile(filepath.Join(from, name))
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err == nil {
			keep[name] = b
		}
		return b, err
	}

	in := Input{Checkpoints: map[string]*checkpoint.Result{}, Rollbacks: map[string]*rollback.Result{}}
	b, err := read("plan.json")
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, fmt.Errorf("%s has no plan.json", from)
	}
	if in.Plan, err = build.Read(b); err != nil {
		return nil, err
	}
	if b, err = read("shadow.json"); err != nil {
		return nil, err
	} else if b != nil {
		if in.Run, err = shadow.Read(b); err != nil {
			return nil, err
		}
	}
	for _, s := range in.Plan.Steps {
		if b, err = read("checkpoint-" + s.ID + ".json"); err != nil {
			return nil, err
		} else if b != nil {
			c, err := checkpoint.Read(b)
			if err != nil {
				return nil, err
			}
			if c.Step != s.ID {
				return nil, fmt.Errorf("checkpoint-%s.json is about step %s", s.ID, c.Step)
			}
			in.Checkpoints[s.ID] = c
		}
		if b, err = read("rollback-" + s.ID + ".json"); err != nil {
			return nil, err
		} else if b != nil {
			r, err := rollback.Read(b)
			if err != nil {
				return nil, err
			}
			if r.Step != s.ID {
				return nil, fmt.Errorf("rollback-%s.json is about step %s", s.ID, r.Step)
			}
			in.Rollbacks[s.ID] = r
		}
	}
	if b, err = read("records.jsonl"); err != nil {
		return nil, err
	}
	in.Records = b != nil

	e := Build(in, set)
	if keep["evidence.json"], err = json.MarshalIndent(e, "", "  "); err != nil {
		return nil, err
	}
	keep["report.md"] = []byte(e.Page())
	for name, b := range keep {
		if bytes.Contains(b, []byte("-----BEGIN")) {
			return nil, fmt.Errorf("%s would show the content of a key or certificate, so nothing was written", name)
		}
	}
	if err := os.MkdirAll(to, 0o755); err != nil {
		return nil, err
	}
	for name, b := range keep {
		if err := os.WriteFile(filepath.Join(to, name), b, 0o644); err != nil {
			return nil, err
		}
	}
	return e, nil
}
