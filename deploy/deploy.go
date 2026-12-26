// Package deploy holds the verifier's permissions, and the script that grants
// them.
package deploy

import (
	_ "embed"
	"errors"
	"regexp"
	"strings"
)

//go:embed verifier-rbac.yaml
var VerifierRBAC string

//go:embed verifier-kafka-user.yaml
var verifierKafkaUser string

//go:embed setup.sh
var setup string

// ErrValue means that a value cannot go into the script.
var ErrValue = errors.New("not a valid name or address")

var (
	name    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)
	address = regexp.MustCompile(`^[A-Za-z0-9.:,_\[\]-]*$`)
)

// Setup returns the script for one cluster. An empty bootstrap means the address
// that the Kafka resource shows.
func Setup(namespace, cluster, listener, bootstrap string) (string, error) {
	if !name.MatchString(namespace) || !name.MatchString(cluster) || !name.MatchString(listener) || !address.MatchString(bootstrap) {
		return "", ErrValue
	}
	return strings.NewReplacer(
		"@NAMESPACE@", namespace, "@CLUSTER@", cluster, "@LISTENER@", listener, "@BOOTSTRAP@", "'"+bootstrap+"'",
		"@RBAC@", strings.TrimSpace(VerifierRBAC),
		"@USER@", strings.TrimSpace(strings.Replace(verifierKafkaUser, "my-cluster", cluster, 1)),
	).Replace(setup), nil
}
