package second

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"voight/src/checks/finding"
	"voight/src/graph"
	"voight/src/snapshot"
)

// State is what was read from one model at one moment. It holds the names of the
// keys in relation data and never their values, because a charm can put a
// password there.
type State struct {
	TakenAt      time.Time                `json:"taken_at"`
	Controller   string                   `json:"controller"`
	Model        string                   `json:"model"`
	Version      string                   `json:"version"`
	Applications []Application            `json:"applications"`
	Relations    []Relation               `json:"relations"`
	Sides        snapshot.Maybe[[]Side]   `json:"sides"`
	Secrets      snapshot.Maybe[[]Secret] `json:"secrets"`
	Offers       snapshot.Maybe[[]string] `json:"offers"` // always refused to an account that can only read
}

type Application struct {
	Name     string `json:"name"`
	Charm    string `json:"charm"`
	Revision int64  `json:"revision"`
	Channel  string `json:"channel"`
	Units    []Unit `json:"units"`
}

type Unit struct {
	Name    string `json:"name"`
	Charm   string `json:"charm"` // empty if it is the application's own
	Machine string `json:"machine"`
	Address string `json:"address"`
	Leader  bool   `json:"leader"`
}

type Relation struct {
	ID        int64      `json:"id"`
	Key       string     `json:"key"`
	Interface string     `json:"interface"`
	Endpoints []Endpoint `json:"endpoints"`
}

type Endpoint struct {
	Application string `json:"application"`
	Name        string `json:"name"`
	Role        string `json:"role"`
}

// Side is one application's side of a relation: the keys that it wrote itself, and
// the units on the other side.
type Side struct {
	Relation    int64    `json:"relation"`
	Application string   `json:"application"`
	Endpoint    string   `json:"endpoint"`
	Keys        []string `json:"keys"` // the names only
	Units       []Joined `json:"units"`
}

type Joined struct {
	Unit    string   `json:"unit"`
	InScope bool     `json:"in_scope"`
	Keys    []string `json:"keys"`
}

type Secret struct {
	URI      string     `json:"uri"`
	Owner    string     `json:"owner"`
	Revision int64      `json:"revision"`
	Expires  *time.Time `json:"expires"`
	Access   []Access   `json:"access"`
}

type Access struct {
	Target string `json:"target"`
	Scope  string `json:"scope"`
	Role   string `json:"role"`
}

type unitStatus struct {
	Charm         string                `json:"charm"`
	Machine       string                `json:"machine"`
	Address       string                `json:"address"`
	PublicAddress string                `json:"public-address"`
	Leader        bool                  `json:"leader"`
	Subordinates  map[string]unitStatus `json:"subordinates"`
}

// Read reads one model. An error means that nothing can be said about it. A call
// that was refused on its own becomes an unknown.
func Read(ctx context.Context, c Config, now time.Time) (*State, error) {
	ctx, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	model, err := Dial(ctx, c, true)
	if err != nil {
		return nil, err
	}
	defer model.Close()
	s := &State{TakenAt: now.UTC(), Controller: c.Controller, Model: c.Model, Applications: []Application{}, Relations: []Relation{}}
	if err := s.status(ctx, model); err != nil {
		return nil, err
	}
	s.Sides = maybe(s.sides(ctx, model))
	s.Secrets = maybe(secrets(ctx, model))
	s.Offers = maybe(offers(ctx, c))
	return s, nil
}

func maybe[T any](v T, err error) snapshot.Maybe[T] {
	if err == nil {
		return snapshot.Got(v)
	}
	call := "a call"
	var e *Error
	if errors.As(err, &e) {
		call = e.Call
	}
	reason := graph.Unreachable
	if Refused(err) {
		reason = graph.Permission
	}
	return snapshot.Not[T](finding.Unknown(reason, call))
}

func (s *State) status(ctx context.Context, conn *Conn) error {
	var out struct {
		Model struct {
			Version string `json:"version"`
		} `json:"model"`
		Applications map[string]struct {
			Err     *struct{ Message string } `json:"err"`
			Charm   string                    `json:"charm"`
			Rev     int64                     `json:"charm-rev"`
			Channel string                    `json:"charm-channel"`
			Units   map[string]unitStatus     `json:"units"`
		} `json:"applications"`
		Relations []struct {
			ID        int64      `json:"id"`
			Key       string     `json:"key"`
			Interface string     `json:"interface"`
			Endpoints []Endpoint `json:"endpoints"`
		} `json:"relations"`
	}
	if err := conn.Call(ctx, "Client", "FullStatus", map[string]any{"patterns": []string{}}, &out); err != nil {
		return err
	}
	s.Version = out.Model.Version
	units := map[string][]Unit{}
	var add func(all map[string]unitStatus)
	add = func(all map[string]unitStatus) {
		for _, name := range slices.Sorted(maps.Keys(all)) {
			u := all[name]
			address := u.Address
			if address == "" {
				address = u.PublicAddress
			}
			app, _, _ := strings.Cut(name, "/")
			units[app] = append(units[app], Unit{Name: name, Charm: u.Charm, Machine: u.Machine, Address: address, Leader: u.Leader})
			add(u.Subordinates) // a subordinate is listed only below its principal
		}
	}
	for _, name := range slices.Sorted(maps.Keys(out.Applications)) {
		a := out.Applications[name]
		if a.Err != nil {
			return fmt.Errorf("Client.FullStatus: application %s: %s", name, a.Err.Message)
		}
		add(a.Units)
	}
	for _, name := range slices.Sorted(maps.Keys(out.Applications)) {
		a := out.Applications[name]
		s.Applications = append(s.Applications, Application{Name: name, Charm: a.Charm, Revision: a.Rev, Channel: a.Channel, Units: append([]Unit{}, units[name]...)})
	}
	for _, r := range out.Relations {
		s.Relations = append(s.Relations, Relation(r))
	}
	slices.SortFunc(s.Relations, func(a, b Relation) int { return int(a.ID - b.ID) })
	return nil
}

func names(m map[string]any) []string { return append([]string{}, slices.Sorted(maps.Keys(m))...) }

func (s *State) sides(ctx context.Context, conn *Conn) ([]Side, error) {
	out := []Side{}
	for _, a := range s.Applications {
		if len(a.Units) == 0 {
			continue
		}
		// Every unit of an application gives the same data, so one is enough.
		var res struct {
			Results []struct {
				Error  *struct{ Message, Code string } `json:"error"`
				Result struct {
					Data []struct {
						ID       int64          `json:"relation-id"`
						Endpoint string         `json:"endpoint"`
						App      map[string]any `json:"ApplicationData"`
						Units    map[string]struct {
							InScope bool           `json:"InScope"`
							Data    map[string]any `json:"UnitData"`
						} `json:"unit-relation-data"`
					} `json:"relation-data"`
				} `json:"result"`
			} `json:"results"`
		}
		if err := conn.Call(ctx, "Application", "UnitsInfo", map[string]any{"entities": []any{map[string]any{"tag": "unit-" + strings.ReplaceAll(a.Units[0].Name, "/", "-")}}}, &res); err != nil {
			return nil, err
		}
		for _, r := range res.Results {
			if r.Error != nil {
				return nil, &Error{"Application.UnitsInfo", r.Error.Code, r.Error.Message}
			}
			for _, d := range r.Result.Data {
				side := Side{Relation: d.ID, Application: a.Name, Endpoint: d.Endpoint, Keys: names(d.App), Units: []Joined{}}
				for _, unit := range slices.Sorted(maps.Keys(d.Units)) {
					side.Units = append(side.Units, Joined{Unit: unit, InScope: d.Units[unit].InScope, Keys: names(d.Units[unit].Data)})
				}
				out = append(out, side)
			}
		}
	}
	return out, nil
}

func secrets(ctx context.Context, conn *Conn) ([]Secret, error) {
	var res struct {
		Results []struct {
			URI      string     `json:"uri"`
			Owner    string     `json:"owner-tag"`
			Revision int64      `json:"latest-revision"`
			Expires  *time.Time `json:"latest-expire-time"`
			Access   []struct {
				Target string `json:"target-tag"`
				Scope  string `json:"scope-tag"`
				Role   string `json:"role"`
			} `json:"access"`
		} `json:"results"`
	}
	// show-secrets needs admin, so this account could not read a secret by mistake.
	if err := conn.Call(ctx, "Secrets", "ListSecrets", map[string]any{"show-secrets": false, "filter": map[string]any{}}, &res); err != nil {
		return nil, err
	}
	out := []Secret{}
	for _, r := range res.Results {
		x := Secret{URI: r.URI, Owner: r.Owner, Revision: r.Revision, Expires: r.Expires, Access: []Access{}}
		for _, a := range r.Access {
			x.Access = append(x.Access, Access(a))
		}
		out = append(out, x)
	}
	slices.SortFunc(out, func(a, b Secret) int { return strings.Compare(a.URI, b.URI) })
	return out, nil
}

// offers asks for the offers of the model. Juju gives them only to an admin, and
// Dial refuses an admin, so this is expected to be refused. It is asked all the
// same: the reason in the report is then what the engine said.
func offers(ctx context.Context, c Config) ([]string, error) {
	conn, err := Dial(ctx, c, false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	owner, model, _ := strings.Cut(c.Model, "/")
	var res struct {
		Results []struct {
			Name string `json:"offer-name"`
		} `json:"results"`
	}
	if err := conn.Call(ctx, "ApplicationOffers", "ListApplicationOffers", map[string]any{"Filters": []any{map[string]any{"model-qualifier": owner, "model-name": model}}}, &res); err != nil {
		return nil, err
	}
	out := []string{}
	for _, r := range res.Results {
		out = append(out, r.Name)
	}
	return out, nil
}

var revision = regexp.MustCompile(`^(.*)-(\d+)$`)

// charmOf splits a charm's address into the charm and its revision.
func charmOf(address string) (string, int64, bool) {
	m := revision.FindStringSubmatch(address)
	if m == nil {
		return "", 0, false
	}
	n, err := strconv.ParseInt(m[2], 10, 64)
	return m[1], n, err == nil
}

// Write saves a State, and Load reads it back.
func (s *State) Write(w io.Writer) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	_, err = w.Write(append(b, '\n'))
	return err
}

func Load(r io.Reader) (*State, error) {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	var s State
	return &s, d.Decode(&s)
}
