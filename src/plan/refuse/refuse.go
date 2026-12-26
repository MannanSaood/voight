// Package refuse checks a target against the facts before any step is built. It
// holds no version number. The fact files do.
package refuse

import (
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/facts"
)

// Reason is one entry of a plan's reasons. A refusal always names its fact.
type Reason struct {
	Case   string  `json:"case"`
	Fact   *string `json:"fact"`
	Source *string `json:"source"`
	From   *string `json:"from"`
	To     *string `json:"to"`
	Text   string  `json:"text"`
}

// Change is something the target asks for: a new version, two versions that
// will run together, or a certificate that has to last.
type Change struct {
	Case      string
	Engine    string
	Operation string
	From, To  string
	About     string // put before the text of the fact, or empty
}

// Check returns the refusals, and the facts that the tool cannot judge itself.
// A change without a fact is neither. The builder reports those.
func Check(changes []Change, set facts.Set) (refusals, unjudged []Reason) {
	for _, c := range changes {
		found, _ := set.Lookup(c.Engine, c.Operation, c.From, c.To)
		for _, e := range found {
			if e.Reversibility != graph.NoPath {
				continue
			}
			r := Because(c, e.Statement)
			r.Fact, r.Source = &e.ID, &e.Source
			if e.Condition == nil {
				refusals = append(refusals, r)
			} else {
				r.Text += " This applies if " + *e.Condition + ", which a person must judge."
				unjudged = append(unjudged, r)
			}
		}
	}
	return refusals, unjudged
}

// Because makes a reason without a fact.
func Because(c Change, text string) Reason {
	if c.About != "" {
		text = c.About + " " + text
	}
	return Reason{Case: c.Case, From: &c.From, To: &c.To, Text: text}
}

// NoFact is the reason for a change that no fact covers.
func NoFact(c Change, why graph.Fact) Reason {
	return Because(c, "Not found: "+why.Missing()+".")
}
