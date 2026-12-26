// Package s02 tests the verifier on Kubernetes that runs on the machine itself,
// and not in a container as with kind.
package s02

import (
	"testing"

	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/tests/scale"
)

func TestCases(t *testing.T) {
	scale.Survey(t, scale.Size{Brokers: 3, Controllers: 3, Topics: 100, Partitions: 6, Users: 30, Groups: 300, Heap: "384m", Each: 5}, lab.Options{K3s: true})
}
