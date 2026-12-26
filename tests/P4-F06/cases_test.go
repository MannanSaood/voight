// Package p4f06 holds the acceptance cases for P4-F06. Each directory has a
// target, the versions the cluster has, and the fact that must refuse it.
package p4f06

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/MannanSaood/voight/src/plan/build"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/sample"
)

type given struct {
	Strimzi   string  `json:"strimzi"`
	Kafka     string  `json:"kafka"`
	OwnCA     bool    `json:"own_ca"`
	Expires   *int    `json:"certificate_expires_days_before_window_ends"`
	RefusedBy *string `json:"refused_by"`
}

func load(t *testing.T, name string) (given, build.Target, *snapshot.Snapshot) {
	t.Helper()
	read := func(file string) []byte {
		b, err := os.ReadFile(filepath.Join(name, file))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var g given
	if err := json.Unmarshal(read("case.json"), &g); err != nil {
		t.Fatal(err)
	}
	target, err := build.ReadTarget(read("target.json"))
	if err != nil {
		t.Fatal(err)
	}
	s := sample.At(g.Strimzi, g.Kafka)
	if g.OwnCA {
		k, _, _ := s.Declared.Kafka.Get()
		k.Spec["clusterCa"] = map[string]any{"generateCertificateAuthority": false}
	}
	if g.Expires != nil {
		sample.Expire(s, target.Window.End.AddDate(0, 0, -*g.Expires))
	}
	return g, target, s
}

func TestCases(t *testing.T) {
	refused := []string{"kafka-metadata-downgrade", "crossplane-1.19-to-2", "juju-controller-in-place", "certificate-expires-in-window", "strimzi-downgrade-metadata"}
	for _, name := range refused {
		t.Run(name, func(t *testing.T) {
			g, target, s := load(t, name)
			p := sample.Plan(t, s, target, sample.Facts(t))
			if p.Verdict != build.NoGo || p.ExitCode() != 1 || len(p.Steps) != 0 || len(p.Reasons) != 1 {
				t.Fatalf("%s, %d steps, %+v", p.Verdict, len(p.Steps), p.Reasons)
			}
			if r := p.Reasons[0]; r.Fact == nil || *r.Fact != *g.RefusedBy || r.Source == nil || !strings.HasPrefix(*r.Source, "https://") || r.From == nil || r.To == nil {
				t.Errorf("%+v", r)
			}
			if g.OwnCA { // with a renewal planned it is a step
				target.Rotations = []string{"tls"}
				if p := sample.Plan(t, s, target, sample.Facts(t)); p.Verdict != build.Go || p.Steps[0].Operation != build.Rotation {
					t.Errorf("with a rotation: %s, %+v", p.Verdict, p.Reasons)
				}
			}
		})
	}

	t.Run("allowed-upgrade", func(t *testing.T) {
		_, target, s := load(t, "allowed-upgrade")
		if p := sample.Plan(t, s, target, sample.Facts(t)); p.Verdict != build.Go || p.ExitCode() != 0 || len(p.Reasons) != 0 || len(p.Steps) != 2 {
			t.Errorf("%s, %d steps, %+v", p.Verdict, len(p.Steps), p.Reasons)
		}
	})

	t.Run("missing-fact-gives-incomplete", func(t *testing.T) {
		for _, name := range refused {
			g, target, s := load(t, name)
			if p := sample.Plan(t, s, target, sample.Facts(t, *g.RefusedBy)); p.Verdict != build.Incomplete || p.ExitCode() != 2 {
				t.Errorf("%s: %s, %+v", name, p.Verdict, p.Reasons)
			}
		}
		// The versions are in the facts, and not in the code.
		code, err := filepath.Glob("../../src/plan/refuse/*.go")
		if err != nil || len(code) == 0 {
			t.Fatal(code, err)
		}
		for _, file := range code {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if v := regexp.MustCompile(`\d+\.\d+`).Find(b); v != nil {
				t.Errorf("%s has version %s", file, v)
			}
		}
	})
}
