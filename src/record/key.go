package record

import (
	"errors"
	"fmt"
	"strings"
)

// ErrKey means that a key, or a part of one, is not well formed.
var ErrKey = errors.New("bad key")

// Resource is the identity of the thing a record is about.
type Resource struct {
	Engine    string
	Kind      string
	Namespace string // empty for a resource that has none
	Name      string
}

// Key returns engine|kind|namespace|name. Telemetry carries this value.
func (r Resource) Key() string { return join(r.Engine, r.Kind, r.Namespace, r.Name) }

func (r Resource) validate() error {
	if r.Engine == "" || r.Kind == "" || r.Name == "" {
		return fmt.Errorf("%w: engine, kind and name are required, got %+v", ErrKey, r)
	}
	return nil
}

// UndeclaredName names something that no resource declares, such as an ACL
// principal found only on the broker. Kubernetes allows no colon in a custom
// resource's name, so this cannot be confused with a declared one.
func UndeclaredName(cluster, entity string) (string, error) {
	if cluster == "" || entity == "" || strings.Contains(cluster, ":") {
		return "", fmt.Errorf("%w: cluster %q, entity %q", ErrKey, cluster, entity)
	}
	return cluster + ":" + entity, nil
}

// Side is the side of a difference that is wrong.
type Side string

const (
	Application Side = "application"
	Operator    Side = "operator"
)

// Listener is the side for a Kafka listener.
func Listener(name string) Side { return Side("listener:" + name) }

// Consumer is the side for a workload that consumes something.
func Consumer(namespace, workload string) Side {
	return Side("consumer:" + namespace + "/" + workload)
}

func (s Side) validate() error {
	if s == Application || s == Operator {
		return nil
	}
	if name, ok := strings.CutPrefix(string(s), "listener:"); ok && name != "" {
		return nil
	}
	if consumer, ok := strings.CutPrefix(string(s), "consumer:"); ok {
		namespace, workload, _ := strings.Cut(consumer, "/")
		if namespace != "" && workload != "" && !strings.Contains(workload, "/") {
			return nil
		}
	}
	return fmt.Errorf("%w: side %q", ErrKey, s)
}

var escaper = strings.NewReplacer("%", "%25", "|", "%7C")

func join(parts ...string) string {
	escaped := make([]string, len(parts))
	for i, p := range parts {
		escaped[i] = escaper.Replace(p)
	}
	return strings.Join(escaped, "|")
}

// ParseKey splits a record's key into engine, kind, namespace, name, field and
// side. It accepts only what this package writes, so one divergence never has
// two spellings.
func ParseKey(key string) ([]string, error) {
	parts := strings.Split(key, "|")
	if len(parts) != 6 {
		return nil, fmt.Errorf("%w: %q has %d parts, want 6", ErrKey, key, len(parts))
	}
	for i, p := range parts {
		// %7C first: its result has no %, so nothing is decoded twice.
		parts[i] = strings.ReplaceAll(strings.ReplaceAll(p, "%7C", "|"), "%25", "%")
	}
	if join(parts...) != key {
		return nil, fmt.Errorf("%w: %q is not escaped as this package writes it", ErrKey, key)
	}
	return parts, nil
}
