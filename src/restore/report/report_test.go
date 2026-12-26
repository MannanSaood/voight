package report_test

import (
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/restore/report"
	"github.com/MannanSaood/voight/tests/fixture"
	"github.com/MannanSaood/voight/tests/sample"
)

func result(t *testing.T) *equivalence.Result {
	t.Helper()
	r, err := equivalence.Compare(fixture.Healthy(), sample.Restored(), sample.Messages())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// The frozen verdict rule, one row for each way to reach a verdict.
func TestVerdictRule(t *testing.T) {
	with := func(s string) *equivalence.Result { r := result(t); r.Result = s; return r }
	stages := func(n int, last string) drill.Log {
		s := sample.Log(drill.Done)[:n]
		s[n-1].Result = last
		return drill.Log{Stages: s}
	}
	for name, x := range map[string]struct {
		log     drill.Log
		result  *equivalence.Result
		verdict string
		code    int
	}{
		"all good":              {stages(5, drill.Done), with(equivalence.Equivalent), report.Restored, 0},
		"not equivalent":        {stages(5, drill.Done), with(equivalence.NotEquivalent), report.NotRestored, 1},
		"comparison unknown":    {stages(5, drill.Done), with(equivalence.Unknown), report.Unknown, 2},
		"no comparison":         {stages(5, drill.Done), nil, report.Unknown, 2},
		"a stage is missing":    {drill.Log{Stages: append(sample.Log(drill.Done)[:2], sample.Log(drill.Done)[3:]...)}, with(equivalence.Equivalent), report.Unknown, 2},
		"backup failed":         {stages(2, drill.Failed), nil, report.NotRestored, 1},
		"destroy not proved":    {stages(3, drill.Unknown), nil, report.Unknown, 2},
		"stopped after a stage": {stages(3, drill.Done), nil, report.Unknown, 2},
		"settle failed":         {stages(5, drill.Failed), with(equivalence.Equivalent), report.NotRestored, 1},
		"failure beats unknown": {stages(5, drill.Failed), with(equivalence.Unknown), report.NotRestored, 1},
	} {
		r := report.Build(x.log, x.result)
		if r.Verdict != x.verdict || r.ExitCode() != x.code || len(r.Reasons) == 0 {
			t.Errorf("%s: %s, exit %d, %q", name, r.Verdict, r.ExitCode(), r.Reasons)
		}
	}
}

func TestRestoreTimeIncludesSettling(t *testing.T) {
	r := report.Build(drill.Log{Stages: sample.Log(drill.Done)}, result(t))
	if !strings.Contains(r.Page(), "Restore time: 120 seconds") {
		t.Errorf("%s", r.Page())
	}
	// Verify never became clean, and the limit is not printed instead.
	r = report.Build(drill.Log{Stages: sample.Log(drill.Failed)}, result(t))
	if r.RestoreSeconds.IsKnown() || !strings.Contains(r.Page(), "Restore time unknown.") {
		t.Errorf("%s", r.Page())
	}
}
