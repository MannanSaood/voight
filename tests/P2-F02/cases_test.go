// Package p2f02 holds the acceptance cases for P2-F02. Each seed is created on
// the live cluster, taken as far as its failure, and undone. It takes hours.
// With VOIGHT_RECORD set, the snapshots in fixtures/ are written as well.
package p2f02

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/tests/fixture"
)

func TestCases(t *testing.T) {
	var healthy *snapshot.Snapshot
	if os.Getenv("VOIGHT_FIXTURE") != "" {
		healthy = fixture.Take(t)
		for _, x := range shape(t, healthy) {
			if strings.HasPrefix(x, unread) {
				t.Fatalf("the cluster is not healthy at the start: %s", x)
			}
		}
		fixture.Record(t, healthy, "fixtures", "healthy", "snapshot.json")
	}

	// What the administrator must see while a seed is applied.
	applied := map[int]func(t *testing.T, seen string){
		1: func(t *testing.T, seen string) { contains(t, seen, "retention.ms=1000 ") },
		2: func(t *testing.T, seen string) {
			contains(t, seen, "principal=User:CN=consumer, host=*, operation=WRITE")
		},
		3: heldCertificates,
		4: func(t *testing.T, seen string) {
			contains(t, seen, "renewalDays=400 ")
			_, date, _ := strings.Cut(strings.TrimSpace(seen), "notAfter=")
			end, err := time.Parse("Jan _2 15:04:05 2006 MST", date)
			if err != nil || end.After(time.Now().AddDate(0, 0, 400)) || end.Before(time.Now()) {
				t.Errorf("%v, %s", err, seen)
			}
		},
	}
	for _, n := range slices.Sorted(maps.Keys(applied)) {
		seed := fmt.Sprintf("seed-%d", n)
		script := func(t *testing.T, name string) string { return fixture.Script(t, "fixtures/seeds/"+seed+"/"+name) }
		ok := t.Run(seed+"-applied", func(t *testing.T) {
			fixture.NeedsCluster(t)
			script(t, "apply")
			seen := script(t, "observe")
			t.Log(seen)
			applied[n](t, seen)
			fixture.Record(t, fixture.Take(t), "fixtures", "seeds", seed, "snapshot.json")
		})
		t.Run(seed+"-fails-later", func(t *testing.T) {
			fixture.NeedsCluster(t)
			if !ok {
				t.Fatal("the seed was not applied")
			}
			t.Log(script(t, "fails-later"))
		})
		t.Run(seed+"-reverted", func(t *testing.T) {
			fixture.NeedsCluster(t)
			script(t, "revert")
			same(t, healthy)
		})
	}

	t.Run("healthy-after-all", func(t *testing.T) {
		fixture.NeedsCluster(t)
		s := same(t, healthy)
		kafka, _, _ := s.Declared.Kafka.Get()
		topics, _, _ := s.Declared.Topics.Get()
		users, _, _ := s.Declared.Users.Get()
		for _, r := range slices.Concat([]snapshot.Resource{kafka}, topics, users) {
			if !slices.ContainsFunc(r.Status.Conditions, func(c snapshot.Condition) bool { return c.Type == "Ready" && c.Status == "True" }) {
				t.Errorf("%s is not ready: %+v", r.Name, r.Status)
			}
		}
	})
}

func contains(t *testing.T, seen, want string) {
	t.Helper()
	if !strings.Contains(seen, want) {
		t.Errorf("no %q in %s", want, seen)
	}
}

// heldCertificates checks which certificate each consumer of seed 3 has. The
// file of a whole-volume mount is current, whatever the process has read.
func heldCertificates(t *testing.T, seen string) {
	serial := map[string]string{}
	for _, m := range regexp.MustCompile(`(?m)^([a-z-]+): .*?serial=(\w+)`).FindAllStringSubmatch(seen, -1) {
		serial[m[1]] = m[2]
	}
	now := serial["current"]
	if len(serial) != 5 || serial["stale"] == now || serial["restarted"] != now || serial["reloading"] != now || serial["stale-mounted"] != now {
		t.Errorf("%v", serial)
	}
}

// same waits until the cluster looks as it did when it was healthy, and returns
// what it looks like.
func same(t *testing.T, healthy *snapshot.Snapshot) *snapshot.Snapshot {
	t.Helper()
	want := shape(t, healthy)
	for end := time.Now().Add(10 * time.Minute); ; time.Sleep(10 * time.Second) {
		s := fixture.Take(t)
		got := shape(t, s)
		if slices.Equal(got, want) {
			return s
		}
		if time.Now().After(end) {
			for _, x := range got {
				if !slices.Contains(want, x) {
					t.Errorf("only now: %s", x)
				}
			}
			for _, x := range want {
				if !slices.Contains(got, x) {
					t.Errorf("only before: %s", x)
				}
			}
			t.FailNow()
		}
	}
}

// shape lists what a seed could have changed, and what could not be read. It
// leaves out times, generations, serial numbers, offsets, addresses and which
// broker leads.
func shape(t *testing.T, s *snapshot.Snapshot) []string {
	t.Helper()
	var out []string
	add := func(kind string, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, kind+" "+string(b))
	}
	resource := func(r snapshot.Resource) { add("resource "+r.Name, []any{r.Annotations, r.Spec}) }
	resource(read(&out, s.Declared.Kafka))
	for _, r := range read(&out, s.Declared.Topics) {
		resource(r)
	}
	for _, r := range read(&out, s.Declared.Users) {
		resource(r)
	}
	for _, x := range read(&out, s.Observed.Topics) {
		for _, p := range read(&out, x.Partitions) {
			slices.Sort(p.Replicas)
			slices.Sort(p.ISR)
			add("partition", []any{x.Name, p.ID, p.Replicas, p.ISR, p.Leader >= 0})
		}
	}
	for _, x := range read(&out, s.Observed.Configs) {
		add("settings", x)
	}
	for _, x := range read(&out, s.Observed.ACLs) {
		add("acl", x)
	}
	for _, x := range read(&out, s.Observed.Groups) {
		add("group", []any{x.Name, x.State, len(read(&out, x.Members))})
	}
	for _, x := range read(&out, s.Observed.Pods) {
		add("pod", []any{x.Workload, x.Ready, len(x.Containers)})
	}
	for _, x := range read(&out, s.Observed.Listeners) {
		add("listener", []any{x.Name, x.TLS, len(read(&out, x.Chain))})
	}
	slices.Sort(out)
	return out
}

const unread = "not read: "

func read[T any](out *[]string, m snapshot.Maybe[T]) T {
	v, why, ok := m.Get()
	if !ok {
		*out = append(*out, unread+why.Missing()+", "+string(why.Reason()))
	}
	return v
}
