// Package snapshot holds both sides of one cluster at one moment: what is
// declared in custom resources, and what the brokers, pods and listeners show.
// It compares nothing and connects to nothing. Its form is in
// contracts/snapshot.schema.json.
package snapshot

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/graph"
)

// ErrSnapshot means that a file is not a snapshot.
var ErrSnapshot = errors.New("bad snapshot")

// Maybe is something that was read, or the reason why it could not be. An
// empty list means that there are none. A refused list is an unknown.
type Maybe[T any] struct {
	value   T
	unknown *graph.Fact
}

// Got wraps something that was read.
func Got[T any](v T) Maybe[T] { return Maybe[T]{value: v} }

// Not records that it could not be read. The Fact must be an unknown one.
func Not[T any](f graph.Fact) Maybe[T] { return Maybe[T]{unknown: &f} }

// Get returns the value, or false and the unknown Fact that says why not.
func (m Maybe[T]) Get() (T, graph.Fact, bool) {
	if m.unknown != nil {
		return m.value, *m.unknown, false
	}
	return m.value, graph.Fact{}, true
}

func (m Maybe[T]) MarshalJSON() ([]byte, error) {
	if m.unknown != nil {
		if m.unknown.IsKnown() {
			return nil, fmt.Errorf("%w: a known Fact in place of an unknown one", ErrSnapshot)
		}
		return m.unknown.MarshalJSON()
	}
	return json.Marshal(m.value)
}

func (m *Maybe[T]) UnmarshalJSON(data []byte) error {
	var state struct{ State string }
	if json.Unmarshal(data, &state) == nil && state.State == "unknown" {
		var f graph.Fact
		if err := f.UnmarshalJSON(data); err != nil {
			return err
		}
		*m = Not[T](f)
		return nil
	}
	if string(data) == "null" {
		return fmt.Errorf("%w: null", ErrSnapshot)
	}
	m.unknown = nil
	return decode(bytes.NewReader(data), &m.value)
}

type Snapshot struct {
	Cluster  Cluster  `json:"cluster"`
	Declared Declared `json:"declared"`
	Observed Observed `json:"observed"`
}

type Cluster struct {
	Namespace      string     `json:"namespace"`
	Name           string     `json:"name"`
	StrimziVersion graph.Fact `json:"strimzi_version"`
	Legacy         graph.Fact `json:"legacy"`
	TakenAt        time.Time  `json:"taken_at"`
}

type Declared struct {
	Kafka  Maybe[Resource]   `json:"kafka"`
	Topics Maybe[[]Resource] `json:"topics"`
	Users  Maybe[[]Resource] `json:"users"`
}

// Resource is a custom resource. Annotations holds only the strimzi.io ones.
type Resource struct {
	Name        string            `json:"name"`
	Generation  graph.Fact        `json:"generation"`
	Annotations map[string]string `json:"annotations"`
	Spec        map[string]any    `json:"spec"`
	Status      Status            `json:"status"`
}

type Status struct {
	ObservedGeneration graph.Fact  `json:"observed_generation"`
	Conditions         []Condition `json:"conditions"`
}

type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	LastTransitionTime string `json:"last_transition_time"`
}

type Observed struct {
	Topics    Maybe[[]Topic]       `json:"topics"`
	Configs   Maybe[[]TopicConfig] `json:"configs"`
	ACLs      Maybe[[]ACL]         `json:"acls"`
	Groups    Maybe[[]Group]       `json:"groups"`
	Brokers   Maybe[[]Broker]      `json:"brokers"`
	Pods      Maybe[[]Pod]         `json:"pods"`
	Listeners Maybe[[]Listener]    `json:"listeners"`
}

type Topic struct {
	Name       string             `json:"name"`
	Internal   bool               `json:"internal"`
	Partitions Maybe[[]Partition] `json:"partitions"`
}

type Partition struct {
	ID       int32      `json:"id"`
	Replicas []int32    `json:"replicas"`
	ISR      []int32    `json:"isr"`
	Leader   int32      `json:"leader"` // below zero if there is none
	End      graph.Fact `json:"end"`
}

type TopicConfig struct {
	Topic   string          `json:"topic"`
	Entries Maybe[[]Config] `json:"entries"`
}

// SourceTopic is the source of a value that was set on the topic itself.
const SourceTopic = "DYNAMIC_TOPIC_CONFIG"

type Config struct {
	Name   string     `json:"name"`
	Value  graph.Fact `json:"value"`
	Source string     `json:"source"` // empty if the broker did not say
}

type ACL struct {
	Principal    string `json:"principal"`
	Permission   string `json:"permission"`
	Operation    string `json:"operation"`
	ResourceType string `json:"resource_type"`
	PatternType  string `json:"pattern_type"`
	ResourceName string `json:"resource_name"`
	Host         string `json:"host"`
}

type Group struct {
	Name    string          `json:"name"`
	State   graph.Fact      `json:"state"`
	Members Maybe[[]Member] `json:"members"`
	Commits Maybe[[]Commit] `json:"commits"`
}

type Member struct {
	ClientID string `json:"client_id"`
	Host     string `json:"host"`
}

// Commit is a partition that the group uses. Offset is unknown if the group has
// not committed one.
type Commit struct {
	Topic     string     `json:"topic"`
	Partition int32      `json:"partition"`
	Offset    graph.Fact `json:"offset"`
}

type Broker struct {
	ID   int32  `json:"id"`
	Host string `json:"host"`
}

// Pod holds what the checks need. No environment value is kept, because one can
// be a secret, except the operator timings in Settings.
type Pod struct {
	Name         string            `json:"name"`
	Workload     string            `json:"workload"` // the name in its owner reference, or its own
	IP           string            `json:"ip"`
	Ready        bool              `json:"ready"`
	GraceSeconds int64             `json:"grace_seconds"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	Containers   []Container       `json:"containers"`
}

type Container struct {
	Name      string            `json:"name"`
	StartedAt graph.Fact        `json:"started_at"`
	Secrets   []SecretUse       `json:"secrets"`
	Settings  map[string]string `json:"settings"`
}

// How a container receives a Secret.
const (
	ViaEnv     = "env"
	ViaSubPath = "subPath"
	ViaVolume  = "volume"
)

// SecretUse is a reference to a Secret. It never holds the content.
type SecretUse struct {
	Secret string `json:"secret"`
	Via    string `json:"via"`
}

type Listener struct {
	Name  string               `json:"name"`
	TLS   bool                 `json:"tls"`
	Chain Maybe[[]Certificate] `json:"chain"` // the server's own first; empty without TLS
}

type Certificate struct {
	Subject   string    `json:"subject"`
	Issuer    string    `json:"issuer"`
	SANs      []string  `json:"sans"`
	NotBefore time.Time `json:"not_before"`
	NotAfter  time.Time `json:"not_after"`
	Serial    string    `json:"serial"`
	CA        bool      `json:"ca"`
}

// Read loads a snapshot. It refuses unknown fields.
func Read(r io.Reader) (*Snapshot, error) {
	var s Snapshot
	if err := decode(r, &s); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrSnapshot, err)
	}
	if s.Cluster.Name == "" || s.Cluster.Namespace == "" || s.Cluster.TakenAt.IsZero() {
		return nil, fmt.Errorf("%w: the cluster's name, namespace and time are required", ErrSnapshot)
	}
	return &s, nil
}

// Write saves a snapshot.
func (s *Snapshot) Write(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(s)
}

func decode(r io.Reader, v any) error {
	d := json.NewDecoder(r)
	d.UseNumber()
	d.DisallowUnknownFields()
	return d.Decode(v)
}

// Legacy reports whether a Strimzi version can still run ZooKeeper: 0.45.0 or
// earlier. The result is unknown if the version is.
func Legacy(version graph.Fact) graph.Fact {
	v, _ := version.Value()
	text, _ := v.(string)
	parts := strings.SplitN(text, ".", 3)
	if len(parts) == 3 {
		major, err1 := strconv.Atoi(parts[0])
		minor, err2 := strconv.Atoi(parts[1])
		if err1 == nil && err2 == nil {
			f, err := graph.Known(major == 0 && minor <= 45, "strimzi version "+text)
			if err == nil {
				return f
			}
		}
	}
	reason := graph.NoEngineSignal
	if !version.IsKnown() && version.Reason() != "" {
		reason = version.Reason()
	}
	f, _ := graph.Unknown(reason, "strimzi version") // the reason is valid
	return f
}
