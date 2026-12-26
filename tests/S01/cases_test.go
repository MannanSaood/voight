// Package s01 tests the verifier on a cluster with many topics, users and ACLs.
package s01

import (
	"testing"

	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/tests/scale"
)

func TestCases(t *testing.T) {
	scale.Survey(t, scale.Size{Brokers: 3, Controllers: 1, Topics: 3000, Partitions: 3, Users: 500, Groups: 1000, Heap: "1024m", Each: 20}, lab.Options{})
}
