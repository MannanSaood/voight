// Package p2f02 holds the acceptance cases for P2-F02. A seed is a change to a
// real cluster, so none of these can pass without one.
package p2f02

import (
	"testing"

	"totem/tests/fixture"
)

func TestCases(t *testing.T) {
	fixture.Live(t,
		"seed-1-applied", "seed-1-fails-later", "seed-1-reverted", "seed-2-applied", "seed-2-fails-later", "seed-2-reverted",
		"seed-3-applied", "seed-3-fails-later", "seed-3-reverted", "seed-4-applied", "seed-4-fails-later", "seed-4-reverted",
		"healthy-after-all")
}
