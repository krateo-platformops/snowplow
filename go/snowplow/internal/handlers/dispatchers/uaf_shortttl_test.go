// uaf_shortttl_test.go — the UAF predicate (restactionHasUAFStage) and the
// #1651 guard that no Put site stamps a TTLOverride from HasUAF. The #118 (d)
// short-TTL arms that lived here were removed with the cap; the lifetime and
// rotation falsifiers are in uaf_rbac_rotation_1651_test.go and
// internal/cache/uaf_cell_lifetime_1651_test.go.

package dispatchers

import (
	"os"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// TestUAF_1651_NoPutSiteStampsATTLOverrideFromHasUAF is the SOURCE-LEVEL guard
// behind the behavioural arms: the dispatcher Put sites of a resolved cell must
// not derive a TTLOverride (the #118 (d) cap) from HasUAF. The behavioural arms
// fail if a cap comes back through any of them; this names the sites so the
// failure says where.
func TestUAF_1651_NoPutSiteStampsATTLOverrideFromHasUAF(t *testing.T) {
	for _, f := range []string{"restactions.go", "resolve_populate.go", "phase1_pip_seed.go", "widgets.go"} {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		if strings.Contains(string(src), "uafTTLOverrideForEntry") || strings.Contains(string(src), "UAFTTLOverrideForEntry") {
			t.Fatalf("#1651: %s derives a TTLOverride from HasUAF — the #118 (d) cap was removed; a permission-filtered cell lives the standard store lifetime", f)
		}
	}
}

func uafRA() *templatesv1.RESTAction {
	return &templatesv1.RESTAction{
		Spec: templatesv1.RESTActionSpec{
			API: []*templatesv1.API{
				{Name: "list"},
				{Name: "refilter", UserAccessFilter: &templatesv1.UserAccessFilterSpec{}},
			},
		},
	}
}

func plainRA() *templatesv1.RESTAction {
	return &templatesv1.RESTAction{
		Spec: templatesv1.RESTActionSpec{
			API: []*templatesv1.API{{Name: "list"}, {Name: "project"}},
		},
	}
}

// C-118-1 predicate — restactionHasUAFStage fires iff some api-step declares a
// userAccessFilter; nil-guards each *API and *UserAccessFilterSpec.
func TestUAF_HasUAFStagePredicate(t *testing.T) {
	if !restactionHasUAFStage(uafRA()) {
		t.Fatal("an RA with a userAccessFilter stage must be detected")
	}
	if restactionHasUAFStage(plainRA()) {
		t.Fatal("an RA with no userAccessFilter stage must NOT be detected")
	}
	if restactionHasUAFStage(nil) {
		t.Fatal("nil RA must be false")
	}
	// nil api-step element + nil UAF are guarded.
	mixed := &templatesv1.RESTAction{Spec: templatesv1.RESTActionSpec{API: []*templatesv1.API{
		nil,
		{Name: "s", UserAccessFilter: nil},
	}}}
	if restactionHasUAFStage(mixed) {
		t.Fatal("nil step + nil UAF must be false (nil-guarded)")
	}
}
