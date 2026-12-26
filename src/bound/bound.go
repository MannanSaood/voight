// Package bound says how long a change may take before it counts as late. An
// override wins, then a default worked out from the engine's own timings. If
// neither is possible, the bound is unknown. The formulas are explained in
// design/bound-derivations.md.
package bound

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/strictjson"
)

// ErrOverrides means that the overrides file is not valid.
var ErrOverrides = errors.New("bad bound overrides")

type Operation string

const (
	Create              Operation = "create"
	ConfigChange        Operation = "config-change"
	ACLChange           Operation = "acl-change"
	RollingRestart      Operation = "rolling-restart"
	Reassignment        Operation = "reassignment"
	CertificateRotation Operation = "certificate-rotation"
)

func Operations() []Operation {
	return []Operation{Create, ConfigChange, ACLChange, RollingRestart, Reassignment, CertificateRotation}
}

type Source string

const (
	FromOverride Source = "override"
	FromDefault  Source = "default"
	FromNothing  Source = "unknown"
)

// The timings that the formulas use, in whole seconds, except Brokers, which is
// a count.
const (
	OperatorInterval = "Cluster Operator full reconciliation interval"
	OperatorTimeout  = "Cluster Operator operation timeout"
	TopicInterval    = "Topic Operator reconciliation interval"
	UserInterval     = "User Operator reconciliation interval"
	UserTimeout      = "User Operator operation timeout"
	AdminTimeout     = "Kafka admin client API timeout"
	GracePeriod      = "broker termination grace period"
	ReplicaLag       = "broker replica lag limit"
	Brokers          = "number of brokers"
)

// Timings are the values that the caller read, by the names above.
type Timings map[string]graph.Fact

// Result is the bound for one kind and operation.
type Result struct {
	Seconds    graph.Fact
	Source     Source
	Derivation string
}

// Override is a bound that a team sets for its own cluster.
type Override struct {
	Cluster   string
	Kind      string
	Operation Operation
	Seconds   int64
	Owner     string
	Reason    string
}

// ReadOverrides parses and checks an overrides file.
func ReadOverrides(data []byte) ([]Override, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil {
		return nil, fmt.Errorf("%w: not a list: %v", ErrOverrides, err)
	}
	out := make([]Override, len(raw))
	first := map[string]int{}
	for i, b := range raw {
		o := &out[i]
		if err := strictjson.Fields(b,
			strictjson.Field{Name: "cluster", Dest: &o.Cluster},
			strictjson.Field{Name: "kind", Dest: &o.Kind},
			strictjson.Field{Name: "operation", Dest: &o.Operation},
			strictjson.Field{Name: "seconds", Dest: &o.Seconds},
			strictjson.Field{Name: "owner", Dest: &o.Owner},
			strictjson.Field{Name: "reason", Dest: &o.Reason},
		); err != nil {
			return nil, fmt.Errorf("%w: entry %d (%s %s %s): %w", ErrOverrides, i, o.Cluster, o.Kind, o.Operation, err)
		}
		for name, v := range map[string]string{"cluster": o.Cluster, "kind": o.Kind, "owner": o.Owner, "reason": o.Reason} {
			if strings.TrimSpace(v) == "" {
				return nil, fmt.Errorf("%w: entry %d (%s %s %s) has no %s", ErrOverrides, i, o.Cluster, o.Kind, o.Operation, name)
			}
		}
		if !slices.Contains(Operations(), o.Operation) {
			return nil, fmt.Errorf("%w: entry %d: unknown operation %q", ErrOverrides, i, o.Operation)
		}
		if o.Seconds < 1 {
			return nil, fmt.Errorf("%w: entry %d: seconds is %d", ErrOverrides, i, o.Seconds)
		}
		id := o.Cluster + "|" + o.Kind + "|" + string(o.Operation)
		if j, dup := first[id]; dup {
			return nil, fmt.Errorf("%w: entries %d and %d are both for %s", ErrOverrides, j, i, id)
		}
		first[id] = i
	}
	return out, nil
}

// A formula is the sum of its once terms, plus the number of brokers times the
// sum of its perBroker terms.
type formula struct {
	once, perBroker []string
}

// Brokers restart one at a time. Each may use its whole grace period to stop,
// and the operator then waits up to its timeout for the pod to be ready.
var roll = formula{
	once:      []string{OperatorInterval, ReplicaLag},
	perBroker: []string{GracePeriod, OperatorTimeout},
}

// A pair that is not here has no timing to work from, so its bound is unknown.
var formulas = map[string]map[Operation]formula{
	"KafkaTopic": {
		Create:         {once: []string{TopicInterval, AdminTimeout}},
		ConfigChange:   {once: []string{TopicInterval, AdminTimeout}},
		RollingRestart: roll,
	},
	"KafkaUser": {
		Create:              {once: []string{UserInterval, UserTimeout}},
		ConfigChange:        {once: []string{UserInterval, UserTimeout}},
		ACLChange:           {once: []string{UserInterval, UserTimeout}},
		CertificateRotation: {once: []string{UserInterval, UserTimeout}},
	},
	"Kafka": {
		ConfigChange:   roll,
		RollingRestart: roll,
	},
}

// Resolve returns the bound in force. It never fails: what cannot be worked out
// is an unknown bound, which names what was missing.
func Resolve(cluster, kind string, op Operation, timings Timings, overrides []Override) Result {
	for _, o := range overrides {
		if o.Cluster == cluster && o.Kind == kind && o.Operation == op {
			return known(o.Seconds, FromOverride, fmt.Sprintf("%d seconds, set by %s: %s", o.Seconds, o.Owner, o.Reason))
		}
	}
	f, ok := formulas[kind][op]
	if !ok {
		return unknown(fmt.Sprintf("a configured timing for %s %s", kind, op))
	}

	var missing []string
	read := func(name string) int64 {
		v, _ := timings[name].Value()
		n, isNumber := v.(json.Number)
		seconds, err := n.Int64()
		if !isNumber || err != nil || seconds < 0 {
			missing = append(missing, name)
		}
		return seconds
	}
	sum := func(names []string) (total int64, text []string) {
		for _, name := range names {
			n := read(name)
			total += n
			text = append(text, fmt.Sprintf("%s %ds", name, n))
		}
		return total, text
	}

	total, text := sum(f.once)
	if len(f.perBroker) > 0 {
		brokers := read(Brokers)
		each, parts := sum(f.perBroker)
		total += brokers * each
		text = append(text, fmt.Sprintf("%d brokers x (%s)", brokers, strings.Join(parts, " plus ")))
	}
	if len(missing) > 0 {
		return unknown(strings.Join(missing, ", "))
	}
	return known(total, FromDefault, fmt.Sprintf("%d seconds, derived from %s", total, strings.Join(text, " plus ")))
}

func known(seconds int64, source Source, derivation string) Result {
	f, err := graph.Known(seconds, "bound: "+string(source))
	if err != nil {
		panic(err) // a whole number is always a valid value
	}
	return Result{Seconds: f, Source: source, Derivation: derivation}
}

func unknown(missing string) Result {
	f, err := graph.Unknown(graph.NoEngineSignal, missing)
	if err != nil {
		panic(err) // the reason is valid, and missing is never empty
	}
	return Result{Seconds: f, Source: FromNothing, Derivation: "bound unknown: not known: " + missing}
}
