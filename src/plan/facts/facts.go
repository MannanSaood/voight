// Package facts looks up what is documented about an upgrade, a downgrade or
// two versions together. No entry means unknown, and never that it is allowed.
package facts

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strconv"
	"strings"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/contract"
	"github.com/MannanSaood/voight/src/graph"
)

const (
	Upgrade   = "upgrade"
	Downgrade = "downgrade"
	Skew      = "skew"

	open = "none known"
)

var ErrFact = errors.New("bad fact")

type Range struct {
	Lower string `json:"lower"`
	Upper string `json:"upper"`
}

// Entry is one fact. See contracts/plan-fact.schema.json.
type Entry struct {
	ID            string              `json:"id"`
	Engine        string              `json:"engine"`
	Operation     string              `json:"operation"`
	From          Range               `json:"from_range"`
	To            Range               `json:"to_range"`
	Reversibility graph.Reversibility `json:"reversibility"`
	Statement     string              `json:"statement"`
	Condition     *string             `json:"condition"`
	Source        string              `json:"source"`
	CheckedOn     string              `json:"checked_on"`
	ReadBy        string              `json:"read_by"`
	Inferred      *string             `json:"inferred"`
	NeedsCheck    string              `json:"needs_check,omitempty"`
}

type Set []Entry

// Load reads every <engine>/<id>.json.
func Load(files fs.FS) (Set, error) {
	names, err := fs.Glob(files, "*/*.json")
	if err != nil {
		return nil, err
	}
	var out Set
	seen := map[string]bool{}
	for _, name := range names {
		b, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, err
		}
		var e Entry
		if err := contract.Decode("plan-fact.schema.json", b, &e); err != nil {
			return nil, fmt.Errorf("%w: %s: %w", ErrFact, name, err)
		}
		if name != path.Join(e.Engine, e.ID+".json") || seen[e.ID] {
			return nil, fmt.Errorf("%w: %s: the file name does not fit engine %s and ID %s, or the ID is used twice", ErrFact, name, e.Engine, e.ID)
		}
		seen[e.ID] = true
		for _, r := range []Range{e.From, e.To} {
			if err := r.validate(); err != nil {
				return nil, fmt.Errorf("%w: %s: %w", ErrFact, name, err)
			}
		}
		out = append(out, e)
	}
	return out, nil
}

func (r Range) validate() error {
	for _, end := range []string{r.Lower, r.Upper} {
		if end == open {
			continue
		}
		if _, err := parse(end); err != nil {
			return err
		}
	}
	if r.Lower != open && r.Upper != open && Compare(r.Lower, r.Upper) > 0 && !Covers(r.Upper, r.Lower) {
		return fmt.Errorf("the range from %s to %s is empty", r.Lower, r.Upper)
	}
	return nil
}

// parse reads the forms that these engines use: 1.4.0, v1.38.2 and v1.38.2+k3s1.
// It refuses a pre-release, because no fact is about one.
func parse(version string) ([]int, error) {
	text, _, _ := strings.Cut(strings.TrimPrefix(version, "v"), "+")
	var out []int
	for _, part := range strings.Split(text, ".") {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 || part[0] == '+' {
			return nil, fmt.Errorf("%q is not a released version", version)
		}
		out = append(out, n)
	}
	return out, nil
}

func Valid(version string) bool { _, err := parse(version); return err == nil }

// Compare orders two valid versions. A part that is missing counts as 0.
func Compare(a, b string) int {
	x, _ := parse(a)
	y, _ := parse(b)
	for i := range max(len(x), len(y)) {
		var m, n int
		if i < len(x) {
			m = x[i]
		}
		if i < len(y) {
			n = y[i]
		}
		if m != n {
			if m < n {
				return -1
			}
			return 1
		}
	}
	return 0
}

// Covers says whether a version belongs to a shorter one, as 1.34.2 does to 1.34.
func Covers(short, version string) bool {
	s, errS := parse(short)
	v, errV := parse(version)
	if errS != nil || errV != nil {
		return false
	}
	for i, n := range s {
		if i < len(v) && v[i] != n || i >= len(v) && n != 0 {
			return false
		}
	}
	return true
}

func (r Range) contains(version string) bool {
	return (r.Lower == open || Compare(version, r.Lower) >= 0) &&
		(r.Upper == open || Compare(version, r.Upper) <= 0 || Covers(r.Upper, version))
}

// Lookup returns every entry that applies. Without one, or if the source of one
// must be read again, it returns the unknown Fact that says so. For a skew, from
// is the version of the first engine and to that of the second.
func (s Set) Lookup(engine, operation, from, to string) ([]Entry, graph.Fact) {
	what := fmt.Sprintf("a documented fact about %s of %s from %s to %s", operation, engine, from, to)
	if operation == Skew {
		what = fmt.Sprintf("a documented fact about %s with versions %s and %s", engine, from, to)
	}
	if !Valid(from) || !Valid(to) {
		return nil, finding.Unknown(graph.NoEngineSignal, what)
	}
	var out []Entry
	for _, e := range s {
		if e.Engine != engine || e.Operation != operation || !e.From.contains(from) || !e.To.contains(to) {
			continue
		}
		if e.NeedsCheck != "" {
			return nil, finding.Unknown(graph.NoEngineSignal, what+", because the source of "+e.ID+" must be read again")
		}
		out = append(out, e)
	}
	if out == nil {
		return nil, finding.Unknown(graph.NoEngineSignal, what)
	}
	return out, graph.Fact{}
}

// Get returns the entry with this ID.
func (s Set) Get(id string) (Entry, bool) {
	for _, e := range s {
		if e.ID == id {
			return e, true
		}
	}
	return Entry{}, false
}
