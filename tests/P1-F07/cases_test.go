// Package p1f07 holds the acceptance cases for P1-F07.
package p1f07

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/join"
	"github.com/MannanSaood/voight/src/record"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/tests/contract"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	t.Run("one-record-one-match", func(t *testing.T) {
		// One real divergence, from a live cluster.
		r := divergence(t, func() *report.Report { return build(t, "fixtures", "seeds", "seed-1", "snapshot.json") })
		if got := match(t, r, traces(t, r.Resource.Key(), otherTopic)); len(got.Traces) != 1 {
			t.Errorf("%+v", got)
		}
	})

	t.Run("other-topic-not-matched", func(t *testing.T) {
		r := constructed(t)
		if got := match(t, r, traces(t, otherTopic)); len(got.Traces) != 0 || got.NoKey != 0 {
			t.Errorf("%+v", got)
		}
		// The same file has a match as soon as the right key is in it.
		if got := match(t, r, traces(t, otherTopic, r.Resource.Key())); len(got.Traces) != 1 {
			t.Errorf("%+v", got)
		}
	})

	t.Run("trace-without-key-not-matched", func(t *testing.T) {
		if got := match(t, constructed(t), traces(t, "")); len(got.Traces) != 0 || got.NoKey != 1 {
			t.Errorf("%+v", got)
		}
	})

	t.Run("healthy-topic-gives-no-record", func(t *testing.T) {
		if r := build(t, "fixtures", "healthy", "snapshot.json"); len(r.Divergences) != 0 {
			t.Errorf("%d records", len(r.Divergences))
		}
	})
}

const otherTopic = "strimzi|KafkaTopic|kafka|payments"

func build(t *testing.T, path ...string) *report.Report {
	t.Helper()
	r, err := report.Build(fixture.Recorded(t, path...), report.Options{Checks: []string{"topics"}})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// constructed is a record from the handwritten snapshot. It tests the join only.
func constructed(t *testing.T) record.Record {
	return divergence(t, func() *report.Report {
		r, err := report.Build(fixture.Seed(fixture.Healthy(), 1), report.Options{Checks: []string{"topics"}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	})
}

func divergence(t *testing.T, from func() *report.Report) record.Record {
	t.Helper()
	r := from()
	if len(r.Divergences) != 1 {
		t.Fatalf("%d divergences, want 1", len(r.Divergences))
	}
	d := r.Divergences[0].Record
	b, err := d.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if err := contract.Matches("../../contracts/record.schema.json", b); err != nil {
		t.Fatal(err)
	}
	if d.Resource.Kind != "KafkaTopic" || d.Difference.Side != record.Application || !strings.HasPrefix(d.Difference.Field, "config.") {
		t.Fatalf("%s", *d.Key)
	}
	return d
}

func match(t *testing.T, r record.Record, file []byte) join.Result {
	t.Helper()
	got, err := join.Match(r, bytes.NewReader(file))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// traces runs the fixture's client once for each key. The key goes in through
// the environment, as a user would set it.
func traces(t *testing.T, keys ...string) []byte {
	t.Helper()
	dir := t.TempDir()
	client := filepath.Join(dir, "trace.exe")
	if out, err := exec.Command("go", "build", "-o", client, "../../fixtures/trace").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	file := filepath.Join(dir, "traces.jsonl")
	for _, key := range keys {
		cmd := exec.Command(client, file)
		cmd.Env = append(os.Environ(), "OTEL_RESOURCE_ATTRIBUTES=deployment.environment=test")
		if key != "" {
			cmd.Env = append(cmd.Env, "OTEL_RESOURCE_ATTRIBUTES="+record.AttributeName+"="+strings.ReplaceAll(key, "%", "%25"))
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
