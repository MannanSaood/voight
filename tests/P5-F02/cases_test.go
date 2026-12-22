// Package p5f02 names the acceptance cases for P5-F02. The adapter for Juju is
// not written, because no Juju controller was available to test it on.
package p5f02

import "testing"

func TestCases(t *testing.T) {
	for _, name := range []string{"seeded-divergence-one-record", "write-refused", "refused-read-unverifiable", "graph-valid-without-schema-change", "strimzi-unchanged", "healthy-zero"} {
		t.Run(name, func(t *testing.T) {
			t.Skip("NOT RUN: this case needs a running Juju controller, and the adapter is not written")
		})
	}
}
