package dispatchers

// access_domain_1730_test.go — #1730: the access-domain deriver for an access
// stage. Literal fields → exact; templated namespace/name → namespace-set;
// templated verb/group/resource → wildcard on the templated part. The stage
// contributes no class for a path (it has none) and no escape.

import (
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func accessStep(a templatesv1.AccessSpec) *templatesv1.API {
	return &templatesv1.API{Name: "perm", Access: &a}
}

func TestDerive_AccessStage_Rows(t *testing.T) {
	cases := []struct {
		name string
		spec templatesv1.AccessSpec
		want string
	}{
		{"literal cluster scope", templatesv1.AccessSpec{Verb: "list", Group: "composition.krateo.io", Resource: "foos"},
			`exact(list composition.krateo.io/foos ns="" name="")`},
		{"literal namespaced + name", templatesv1.AccessSpec{Verb: "get", Group: "apps", Resource: "deployments", Namespace: "team-a", Name: "web"},
			`exact(get apps/deployments ns="team-a" name="web")`},
		{"templated namespace", templatesv1.AccessSpec{Verb: "list", Group: "apps", Resource: "deployments", Namespace: "${ .ns }"},
			`namespace-set(list apps/deployments)`},
		{"templated name", templatesv1.AccessSpec{Verb: "get", Group: "apps", Resource: "deployments", Namespace: "x", Name: "${ .n }"},
			`namespace-set(get apps/deployments)`},
		{"templated resource", templatesv1.AccessSpec{Verb: "get", Group: "apps", Resource: "${ .r }"},
			`wildcard(get apps/*)`},
		{"templated group", templatesv1.AccessSpec{Verb: "get", Group: "${ .g }", Resource: "pods"},
			`wildcard(get */pods)`},
		{"templated verb", templatesv1.AccessSpec{Verb: "${ . }", Group: "apps", Resource: "pods"},
			`wildcard(* apps/pods)`},
	}
	for _, c := range cases {
		d := DeriveRESTActionAccessDomain(ra(accessStep(c.spec)), NilChainResolver)
		if len(d.Classes) != 1 {
			t.Errorf("%s: want exactly one class, got %d: %v", c.name, len(d.Classes), d.Classes)
			continue
		}
		if got := d.Classes[0].String(); got != c.want {
			t.Errorf("%s: class = %s, want %s", c.name, got, c.want)
		}
		if len(d.Escapes) != 0 {
			t.Errorf("%s: an access stage is no escape: %v", c.name, d.Escapes)
		}
	}
}
