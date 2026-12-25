// Package p3f06 holds the acceptance cases for P3-F06. Nothing has been
// reproduced: that needs a live cluster. The candidates are in
// design/reproduction-candidates.md.
package p3f06

import (
	"testing"

	"voight/tests/fixture"
)

func TestCases(t *testing.T) {
	for _, name := range []string{"mixed-replica-counts", "removed-replicas-field", "unrenewed-certificate"} {
		fixture.Live(t, name+"-reproduced", name+"-has-detectability")
	}
	fixture.Live(t, "healthy-twenty-runs")
}
