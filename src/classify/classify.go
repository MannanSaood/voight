// Package classify gives every finding one of five classes, and says whether it
// is late. It is the only place that decides either.
package classify

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/ledger"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

// ErrField means that a check wrote a field that has no operation.
var ErrField = errors.New("field has no operation")

const (
	Unverifiable record.Classification = "unverifiable"
	InFlight     record.Classification = "in_flight"
	IdentityGap  record.Classification = "identity_gap"
	OperatorBug  record.Classification = "operator_bug"
	Drift        record.Classification = "drift"
)

// OperationOf returns the kind of change that would settle a difference, which
// decides the bound.
func OperationOf(field string) (bound.Operation, error) {
	for prefix, op := range map[string]bound.Operation{
		"config.": bound.ConfigChange, "acl.": bound.ACLChange,
		"partition.": bound.RollingRestart, "identity.": bound.CertificateRotation,
	} {
		if strings.HasPrefix(field, prefix) {
			return op, nil
		}
	}
	switch field {
	case "exists":
		return bound.Create, nil
	case "partitions", "replicationFactor":
		return bound.Reassignment, nil
	}
	return "", ErrField
}

// Clock is what the engine itself says about a resource.
type Clock struct {
	Behind bool       // the operator has not handled the current generation
	Ready  bool       // only if Since is set
	Since  *time.Time // when the ready condition last changed. Nil if it is not usable
}

// ClockOf reads the status of the resource that a record is about. A condition
// from an older generation is not used.
func ClockOf(s *snapshot.Snapshot, r record.Record) Clock {
	res, ok := resourceOf(s, r.Resource)
	if !ok {
		return Clock{}
	}
	if res.Annotations["strimzi.io/pause-reconciliation"] == "true" {
		return Clock{} // the operator was told to leave it alone, so no change is on its way
	}
	want, okWant := number(res.Generation)
	got, okGot := number(res.Status.ObservedGeneration)
	if !okWant || !okGot {
		return Clock{}
	}
	if got < want {
		return Clock{Behind: true}
	}
	for _, c := range res.Status.Conditions {
		if c.Type != "Ready" {
			continue
		}
		if at, err := time.Parse(time.RFC3339, c.LastTransitionTime); err == nil {
			return Clock{Ready: c.Status == "True", Since: &at}
		}
	}
	return Clock{}
}

func resourceOf(s *snapshot.Snapshot, id record.Resource) (snapshot.Resource, bool) {
	var list []snapshot.Resource
	switch id.Kind {
	case "Kafka":
		k, _, ok := s.Declared.Kafka.Get()
		return k, ok
	case "KafkaTopic":
		list, _, _ = s.Declared.Topics.Get()
	case "KafkaUser":
		list, _, _ = s.Declared.Users.Get()
	}
	for _, r := range list {
		if r.Name == id.Name {
			return r, true
		}
	}
	return snapshot.Resource{}, false
}

// EngineStart is the start of a divergence by the engine's clock, for the
// ledger. A resource that is ready has no problem that the engine dates, so its
// condition says nothing about when a difference began.
func (c Clock) EngineStart() *time.Time {
	if c.Behind || c.Ready {
		return nil
	}
	return c.Since
}

// Result is a finding with its class, its age and its bound.
type Result struct {
	finding.Finding
	Age       graph.Fact
	IsMinimum bool
	Bound     bound.Result
	Escalated bool
}

// Classify applies the rules in order. The first that matches wins.
func Classify(f finding.Finding, clock Clock, age ledger.Age, b bound.Result) Result {
	out := Result{Finding: f, Age: age.Seconds, IsMinimum: age.IsMinimum, Bound: b}
	if clock.Behind {
		// The operator has not seen this generation, so any age is about an
		// earlier state.
		out.Age, out.IsMinimum = finding.Unknown(graph.StatusBehind, "start time"), false
	}
	seconds, ageKnown := number(out.Age)
	limit, boundKnown := number(b.Seconds)
	within := ageKnown && boundKnown && seconds <= limit
	over := ageKnown && boundKnown && seconds > limit
	byEngine := clock.EngineStart() != nil
	d := f.Record.Difference

	class := Drift
	switch {
	case f.Record.Outcome == record.Unverifiable:
		class = Unverifiable
	case clock.Behind, byEngine && within, strings.HasPrefix(d.Field, "partition.") && within:
		class = InFlight
	case strings.HasPrefix(d.Field, "identity."):
		class = IdentityGap
	case byEngine && over:
		class = OperatorBug
	}
	out.Record.Classification = &class
	out.Escalated = over && class != InFlight && class != Unverifiable
	return out
}

func number(f graph.Fact) (int64, bool) {
	v, _ := f.Value()
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}
