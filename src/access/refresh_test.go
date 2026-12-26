package access

import (
	"testing"

	"github.com/MannanSaood/voight/src/checks/finding"
	"github.com/MannanSaood/voight/src/snapshot"
)

func TestRefreshTakesTheNewerGeneration(t *testing.T) {
	list := func(generation int) snapshot.Maybe[[]snapshot.Resource] {
		return snapshot.Got([]snapshot.Resource{{Name: "a", Generation: finding.Known(generation, "test")}})
	}
	first := list(1)
	refresh(first, list(2))
	v, _, _ := first.Get()
	if n, _ := v[0].Generation.Value(); n != mustValue(2) {
		t.Errorf("generation %v", n)
	}
}

func mustValue(n int) any { v, _ := finding.Known(n, "test").Value(); return v }
