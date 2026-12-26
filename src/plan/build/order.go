package build

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/MannanSaood/voight/src/checks/identity"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/plan/facts"
	"github.com/MannanSaood/voight/src/plan/refuse"
)

type edge = identity.Edge

// hops splits a change into one for each minor version, if the facts are
// written that way. Otherwise the change stays whole.
func (b *builder) hops(c refuse.Change) []refuse.Change {
	if found, _ := b.set.Lookup(c.Engine, c.Operation, c.From, c.To); found != nil || c.Operation != facts.Upgrade || !sameMajor(c.From, c.To) {
		return []refuse.Change{c}
	}
	var out []refuse.Change
	known := false
	for at := c; ; {
		next, ok := nextMinor(at.From)
		if !ok || facts.Covers(next, c.To) || facts.Compare(next, c.To) > 0 {
			at.To = c.To
		} else {
			at.To = next
		}
		found, _ := b.set.Lookup(at.Engine, at.Operation, at.From, at.To)
		known = known || found != nil
		out = append(out, at)
		if at.To == c.To {
			break
		}
		at.From = at.To
	}
	if !known {
		return []refuse.Change{c}
	}
	return out
}

func sameMajor(a, b string) bool {
	major := func(v string) string { m, _, _ := strings.Cut(strings.TrimPrefix(v, "v"), "."); return m }
	return major(a) == major(b)
}

func nextMinor(version string) (string, bool) {
	parts := strings.Split(strings.TrimPrefix(version, "v"), ".")
	if len(parts) < 2 {
		return "", false
	}
	n, err := strconv.Atoi(parts[1])
	return fmt.Sprintf("%s.%d", parts[0], n+1), err == nil
}

// move is one step in an order, with the facts that put it there.
type move struct {
	change refuse.Change
	facts  []string
}

// order finds the first order in which the versions fit together after every
// step. Kubernetes goes first and Kafka after its operator, or before it on the
// way down, as the facts on Strimzi say.
func (b *builder) order() {
	left := map[string][]refuse.Change{}
	engines := []string{Kubernetes, CertManager, Strimzi, Kafka}
	for _, c := range b.changes {
		if !b.planned(c.Engine) {
			b.because(refuse.Because(c, "This tool does not plan an upgrade of "+c.Engine+", and no fact refuses it."))
			continue
		}
		left[c.Engine] = b.hops(c)
		if c.Operation == facts.Downgrade && (c.Engine == Strimzi || c.Engine == Kafka) {
			engines = []string{Kubernetes, CertManager, Kafka, Strimzi}
		}
	}
	for _, p := range pairs {
		for i, engine := range p {
			if len(left[engine]) == 0 || b.now[p[1-i]] != "" {
				continue
			}
			text := "The version of " + p[1-i] + " is not known, so it was not compared with " + engine + "."
			if p[1-i] == CertManager { // it may not be installed at all
				b.Unknowns = append(b.Unknowns, text)
			} else {
				b.because(refuse.Reason{Case: "version-not-known", Text: text})
			}
		}
	}

	for _, strict := range []bool{true, false} {
		moves, ok := b.search(engines, left, b.now, strict, map[string]bool{})
		if !ok {
			continue
		}
		at := maps.Clone(b.now)
		for _, m := range moves {
			at[m.change.Engine] = m.change.To
			for _, p := range pairs {
				if c := together(p, at); slices.Contains(p[:], m.change.Engine) && c.From != "" && c.To != "" {
					if found, why := b.set.Lookup(c.Engine, c.Operation, c.From, c.To); found == nil {
						b.because(refuse.NoFact(c, why))
					}
				}
			}
			b.step(Step{ID: stepID(m.change), Engine: m.change.Engine, Operation: m.change.Operation, From: m.change.From, To: m.change.To, Checkpoint: checkpoint(m.change)}, m.change, m.facts)
		}
		return
	}
	b.because(refuse.Reason{Case: "no-order", Text: "No order was found in which the versions fit together after every step. A version in between may be needed, and a person must choose it."})
}

// search tries the engines in turn, and goes back when it is stuck. When
// strict, a pair of versions that no fact covers does not fit.
func (b *builder) search(engines []string, left map[string][]refuse.Change, at map[string]string, strict bool, tried map[string]bool) ([]move, bool) {
	key, done := "", true
	for _, e := range engines {
		key += fmt.Sprint(len(left[e]), " ")
		done = done && len(left[e]) == 0
	}
	if done {
		return nil, true
	}
	if tried[key] {
		return nil, false
	}
	tried[key] = true
	var blocked []string // the facts that kept an earlier engine waiting
	for _, e := range engines {
		if len(left[e]) == 0 {
			continue
		}
		next := maps.Clone(at)
		next[e] = left[e][0].To
		support, against, fits := b.fits(e, next, strict)
		if !fits {
			blocked = append(blocked, against...)
			continue
		}
		rest := maps.Clone(left)
		rest[e] = left[e][1:]
		if moves, ok := b.search(engines, rest, next, strict, tried); ok {
			return append([]move{{left[e][0], append(support, blocked...)}}, moves...), true
		}
	}
	return nil, false
}

func (b *builder) fits(engine string, at map[string]string, strict bool) (support, against []string, fits bool) {
	fits = true
	for _, p := range pairs {
		c := together(p, at)
		if !slices.Contains(p[:], engine) || c.From == "" || c.To == "" {
			continue
		}
		found, _ := b.set.Lookup(c.Engine, c.Operation, c.From, c.To)
		if found == nil && strict {
			fits = false
		}
		for _, e := range found {
			if e.Reversibility == graph.NoPath {
				fits, against = false, append(against, e.ID)
			} else {
				support = append(support, e.ID)
			}
		}
	}
	return support, against, fits
}
