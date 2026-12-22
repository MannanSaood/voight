// Package p1f05 holds the acceptance cases for P1-F05. All of them are about
// what a real cluster allows and refuses, so none can pass without one. The
// client code itself is tested against fake servers in src/access.
package p1f05

import (
	"testing"

	"totem/tests/fixture"
)

func TestCases(t *testing.T) {
	fixture.Live(t,
		"read-strimzi", "watch-strimzi", "read-pods", "describe-cluster", "describe-topics", "describe-configs",
		"describe-acls", "describe-groups", "handshake",
		"secret-get-refused", "secret-list-refused", "pod-logs-refused", "topic-data-refused", "topic-alter-refused",
		"strimzi-patch-refused", "other-namespace-refused", "removed-grant-gives-permission-unknown")
}
