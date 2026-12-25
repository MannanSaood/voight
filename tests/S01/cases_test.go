// Package s01 tests the verifier on a cluster with many topics, users and ACLs.
package s01

import (
	"testing"

	"voight/src/lab"
	"voight/tests/scale"
)

func TestCases(t *testing.T) {
	scale.Survey(t, scale.Size{Brokers: 3, Controllers: 1, Topics: 1000, Partitions: 3, Users: 200, Heap: "768m", Each: 10}, lab.Options{})
}
