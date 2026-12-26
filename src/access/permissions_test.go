package access_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/yaml"

	"github.com/MannanSaood/voight/tests/fixture"
)

// The Role holds what note 8.3 lists and nothing more.
func TestRoleHoldsNoMoreThanTheNoteAllows(t *testing.T) {
	f, err := os.Open(fixture.Path("deploy", "verifier-rbac.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	type object struct {
		Kind  string
		Rules []struct {
			APIGroups []string `json:"apiGroups"`
			Resources []string
			Verbs     []string
		}
	}
	docs := yaml.NewYAMLOrJSONDecoder(f, 4096)
	var kinds []string
	for {
		var o object
		if docs.Decode(&o) != nil {
			break
		}
		kinds = append(kinds, o.Kind)
		if o.Kind != "Role" {
			continue
		}
		if len(o.Rules) != 2 {
			t.Fatalf("%d rules", len(o.Rules))
		}
		if r := o.Rules[0]; !slices.Equal(r.APIGroups, []string{"kafka.strimzi.io"}) || !slices.Equal(r.Verbs, []string{"get", "list", "watch"}) {
			t.Errorf("%+v", r)
		}
		if r := o.Rules[1]; !slices.Equal(r.Resources, []string{"pods"}) || !slices.Equal(r.Verbs, []string{"get", "list"}) {
			t.Errorf("%+v", r)
		}
	}
	if strings.Join(kinds, ",") != "ServiceAccount,Role,RoleBinding" {
		t.Errorf("kinds = %v", kinds)
	}
}
