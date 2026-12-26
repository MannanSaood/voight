// Package s04 tests the verifier on one cluster that is spread over many
// machines. .github/workflows/mesh.yml joins the machines and starts it.
package s04

import (
	"os"
	"strconv"
	"testing"

	"github.com/MannanSaood/voight/src/lab"
	"github.com/MannanSaood/voight/tests/scale"
)

func TestCases(t *testing.T) {
	machines, _ := strconv.Atoi(os.Getenv("VOIGHT_K3S_MACHINES"))
	if machines < 2 {
		t.Run("many-machines", func(t *testing.T) { t.Skip("NOT RUN: this needs several machines, see .github/workflows/mesh.yml") })
		return
	}
	// Two brokers on each machine, and not more than the lab has ports for.
	size := scale.Size{Brokers: min(30, 2*machines), Controllers: 3, Topics: 400 * machines, Partitions: 6, Users: 50 * machines, Groups: 100 * machines, Heap: "1024m", Each: 25, Spread: true}
	scale.Survey(t, size, lab.Options{K3s: true})
}
