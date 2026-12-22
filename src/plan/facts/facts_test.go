package facts

import (
	"testing"
	"testing/fstest"
)

func TestCompare(t *testing.T) {
	order := []string{"0.45.0", "0.46.0", "1.0.1", "1.4.0", "1.10.0", "2.0"}
	for i := range order {
		for j := range order {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			if got := Compare(order[i], order[j]); got != want {
				t.Errorf("%s and %s: %d", order[i], order[j], got)
			}
		}
	}
	if Compare("v1.38.0+k3s1", "1.38") != 0 {
		t.Error("a prefix or a build changes the order")
	}
	for _, v := range []string{"", "1..2", "1.4.0-rc1", "+1.2", "1.-2", "4.x"} {
		if Valid(v) {
			t.Errorf("%q is valid", v)
		}
	}
}

// Both ends of a range belong to it, and a short end covers its patches.
func TestRange(t *testing.T) {
	r := Range{"1.34", "1.36"}
	for v, want := range map[string]bool{"1.33.9": false, "1.34": true, "1.34.0": true, "1.36.7": true, "1.37.0": false, "1.3": false} {
		if r.contains(v) != want {
			t.Errorf("%s: %v", v, !want)
		}
	}
	exact := Range{"none known", "0.45.0"}
	for v, want := range map[string]bool{"0.1.0": true, "0.45.0": true, "0.45.1": false} {
		if exact.contains(v) != want {
			t.Errorf("%s: %v", v, !want)
		}
	}
	if Covers("1.34", "1.3") || Covers("1.34", "1.340.0") || !Covers("1.34.0", "1.34") {
		t.Error("covers")
	}
}

func TestLoadRefuses(t *testing.T) {
	doc := func(id, lower, upper string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(`{"id":"` + id + `","engine":"kafka","operation":"upgrade","from_range":{"lower":"` + lower + `","upper":"` + upper + `"},
			"to_range":{"lower":"2.0","upper":"2.0"},"reversibility":"one-way","statement":"x","condition":null,"source":"https://example.org","checked_on":"2026-12-23","read_by":"assistant","inferred":null}`)}
	}
	if _, err := Load(fstest.MapFS{"kafka/a.json": doc("a", "1.0", "1.0.5")}); err != nil {
		t.Error(err)
	}
	for name, files := range map[string]fstest.MapFS{
		"wrong name":   {"kafka/b.json": doc("a", "1.0", "1.0")},
		"wrong engine": {"strimzi/a.json": doc("a", "1.0", "1.0")},
		"empty range":  {"kafka/a.json": doc("a", "1.2", "1.1")},
		"all versions": {"kafka/a.json": doc("a", "all versions", "1.1")},
	} {
		if _, err := Load(files); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
