package checkpoint

import (
	"testing"

	"voight/src/checks/finding"
	"voight/src/graph"
	"voight/src/snapshot"
)

func TestMessages(t *testing.T) {
	unread := snapshot.Not[[]string](finding.Unknown(graph.Unreachable, "messages"))
	for _, c := range []struct {
		name, was string
		found     snapshot.Maybe[[]string]
		want      string
		reasons   int
	}{
		{"all there", Met, snapshot.Got([]string{"b", "a", "a"}), Met, 0},
		{"one gone", Met, snapshot.Got([]string{"a"}), NotMet, 1},
		{"all gone", Unknown, snapshot.Got([]string{}), NotMet, 1},
		{"not read", Met, unread, Unknown, 1},
		{"not read, and failed before", NotMet, unread, NotMet, 1},
		{"there, but failed before", NotMet, snapshot.Got([]string{"a", "b"}), NotMet, 0},
	} {
		r := &Result{Result: c.was}
		r.Messages([]string{"a", "b"}, c.found)
		if r.Result != c.want || len(r.Reasons) != c.reasons {
			t.Errorf("%s: %+v", c.name, r)
		}
	}
}
