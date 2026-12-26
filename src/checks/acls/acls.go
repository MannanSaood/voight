// Package acls compares the rules in each KafkaUser with the ACLs on the
// brokers. It does not judge whether a rule is wise.
package acls

import (
	"maps"
	"slices"
	"strings"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/graph"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/snapshot"
)

const kind = "KafkaUser"

// Check returns one finding for each rule that is on one side only, and for
// each that could not be compared.
func Check(s *snapshot.Snapshot) ([]finding.Finding, error) {
	l := finding.New(s)
	users, why, ok := s.Declared.Users.Get()
	if !ok {
		l.Add(kind, l.Undeclared("*"), nil, "acl.undeclared", record.Application, why, finding.Unknown(why.Reason(), "KafkaUser resources"))
		return l.Done()
	}
	unverifiable := func(why graph.Fact) {
		for _, u := range users {
			for _, rule := range rulesOf(u) {
				l.Add(kind, u.Name, &u.Generation, "acl."+rule, record.Application, finding.Known(rule, "KafkaUser"), why)
			}
		}
		l.Add(kind, l.Undeclared("*"), nil, "acl.undeclared", record.Application, finding.Absent("KafkaUser"), why)
	}

	kafka, whyKafka, kafkaRead := s.Declared.Kafka.Get()
	auth := authorization(kafka)
	if kafkaRead && auth == nil {
		// Without authorisation the brokers enforce no rule at all.
		unverifiable(finding.Unknown(graph.NotDeclarable, "spec.kafka.authorization is not set"))
		return l.Done()
	}
	if !kafkaRead {
		l.Add(kind, l.Undeclared("*"), nil, "acl.superuser", record.Application, whyKafka, finding.Unknown(graph.NotDeclarable, "super users have no ACL"))
	}
	supers, _ := auth["superUsers"].([]any)
	for _, p := range supers {
		if name, _ := p.(string); name != "" {
			l.Add(kind, l.Undeclared(name), nil, "acl.superuser", record.Application,
				finding.Unknown(graph.NotDeclarable, "a super user has every right, and no ACL shows it"), finding.Known("present", "Kafka spec.kafka.authorization"))
		}
	}

	acls, why, ok := s.Observed.ACLs.Get()
	if !ok {
		unverifiable(why)
		return l.Done()
	}
	onBroker := map[string][]string{} // rules by principal
	for _, a := range acls {
		rule := canonical(a.Permission, a.Operation, a.ResourceType, a.PatternType, a.ResourceName, a.Host)
		if !slices.Contains(onBroker[a.Principal], rule) {
			onBroker[a.Principal] = append(onBroker[a.Principal], rule)
		}
	}
	for _, u := range users {
		p := principal(u)
		compare(l, u.Name, &u.Generation, p, rulesOf(u), onBroker[p])
		delete(onBroker, p)
	}
	for _, p := range slices.Sorted(maps.Keys(onBroker)) {
		compare(l, l.Undeclared(p), nil, p, nil, onBroker[p])
	}
	return l.Done()
}

func compare(l *finding.List, name string, generation *graph.Fact, principal string, declared, observed []string) {
	for _, rule := range declared {
		if !slices.Contains(observed, rule) {
			l.Add(kind, name, generation, "acl."+rule, record.Application, finding.Known(rule, "KafkaUser"), finding.Absent("describeAcls"), "principal "+principal)
		}
	}
	slices.Sort(observed)
	for _, rule := range observed {
		if !slices.Contains(declared, rule) {
			l.Add(kind, name, generation, "acl."+rule, record.Application, finding.Absent("KafkaUser"), finding.Known(rule, "describeAcls"), "principal "+principal)
		}
	}
}

func authorization(kafka snapshot.Resource) map[string]any {
	inner, _ := kafka.Spec["kafka"].(map[string]any)
	auth, _ := inner["authorization"].(map[string]any)
	return auth
}

// principal is how the User Operator names the user on the brokers. Both kinds
// of TLS user get the certificate form.
func principal(u snapshot.Resource) string {
	auth, _ := u.Spec["authentication"].(map[string]any)
	if t, _ := auth["type"].(string); strings.HasPrefix(t, "tls") {
		return "User:CN=" + u.Name
	}
	return "User:" + u.Name
}

// rulesOf expands a KafkaUser into canonical rules, one for each operation.
func rulesOf(u snapshot.Resource) []string {
	auth, _ := u.Spec["authorization"].(map[string]any)
	acls, _ := auth["acls"].([]any)
	var rules []string
	for _, a := range acls {
		acl, _ := a.(map[string]any)
		resource, _ := acl["resource"].(map[string]any)
		resourceType, resourceName := field(resource, "type", ""), field(resource, "name", "")
		if resourceType == "cluster" {
			resourceName = "kafka-cluster" // Kafka's fixed name for it
		}
		operations, _ := acl["operations"].([]any)
		for _, o := range operations {
			op, _ := o.(string)
			rule := canonical(field(acl, "type", "allow"), op, resourceType, field(resource, "patternType", "literal"), resourceName, field(acl, "host", "*"))
			if !slices.Contains(rules, rule) {
				rules = append(rules, rule)
			}
		}
	}
	return rules
}

func field(m map[string]any, name, unset string) string {
	if v, _ := m[name].(string); v != "" {
		return v
	}
	return unset
}

// canonical writes a rule in one form for both sides. Kafka says
// DESCRIBE_CONFIGS and PREFIXED where Strimzi says DescribeConfigs and prefix.
func canonical(permission, operation, resourceType, patternType, resourceName, host string) string {
	lower := func(s string) string { return strings.ToLower(strings.ReplaceAll(s, "_", "")) }
	pattern := lower(patternType)
	if pattern == "prefix" {
		pattern = "prefixed"
	}
	return strings.Join([]string{lower(permission), lower(operation), lower(resourceType), pattern, resourceName, host}, ":")
}
