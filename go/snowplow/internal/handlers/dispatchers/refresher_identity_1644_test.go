package dispatchers

// refresher_identity_1644_test.go — #1644 (review of the first push): every
// place that builds a username-less group representative goes through
// rbac.WithBackgroundIdentity, so the seed, the refresher's rebuild and the
// repick resolve under the SAME identity and the SAME RBAC evaluation.
//
// The cell under test is a group representative's RESTAction cell whose body
// depends on a binding to system:authenticated (the stub resolve renders the
// verdict the real evaluator gives for the identity on its ctx). If the
// refresher rebuilds the representative without the mark, or the repick
// returns [g, system:authenticated] as the identity, the refreshed body or key
// diverges from the seeded one.

import (
	"context"
	"reflect"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const (
	r1644APIGroup = "r1644.test"
	r1644Res      = "viaauth"
	r1644RAName   = "l262-ra-0"
)

// r1644AuthOnly grants `get r1644.test/viaauth` to system:authenticated only.
func r1644AuthOnly() []runtime.Object {
	cr := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "r1644-auth-only"},
		Rules:      []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{r1644APIGroup}, Resources: []string{r1644Res}}},
	}
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "r1644-auth-only", UID: types.UID("uid-r1644-auth-only")},
		Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: "system:authenticated"}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "r1644-auth-only"},
	}
	return []runtime.Object{cr, crb}
}

// r1644Render is the stub resolve: its body is the evaluator's verdict for the
// identity on ctx, on a resource only system:authenticated grants.
func r1644Render(t *testing.T, ctx context.Context) []byte {
	t.Helper()
	ui, uerr := xcontext.UserInfo(ctx)
	if uerr != nil {
		t.Fatalf("no identity on the resolve ctx: %v", uerr)
	}
	ok, _, err := rbac.EvaluateRBAC(ctx, rbac.EvaluateOptions{
		Username: ui.Username, Groups: ui.Groups, Verb: "get", Group: r1644APIGroup, Resource: r1644Res,
	})
	if err != nil {
		t.Fatalf("EvaluateRBAC: %v", err)
	}
	if ok {
		return []byte(`{"granted":true}`)
	}
	return []byte(`{"granted":false}`)
}

func r1644Fixture(t *testing.T, extraUsers ...string) (seedCtx context.Context, key string, inputs cache.ResolvedKeyInputs, seeded []byte) {
	t.Helper()
	cache.CompleteRBACSnapshotForTest(t)
	l262Setup(t, l262Opts{extraObjs: r1644AuthOnly(), extraUsers: extraUsers})
	seedCtx = withCohortSeedContext(context.Background(), seedTarget{Groups: []string{l262Group}}, endpoints.Endpoint{}, nil)
	k, h, in := dispatchCacheLookupKey(seedCtx, "restactions", restActionGVR.Group, restActionGVR.Version,
		restActionGVR.Resource, h1NS, r1644RAName, -1, -1, nil)
	if h == nil || k == "" || in == nil || in.BindingUID == "" {
		t.Fatal("precondition: the group representative has a live restactions key")
	}
	seeded = r1644Render(t, seedCtx)
	if string(seeded) != `{"granted":true}` {
		t.Fatalf("precondition: the seeded body depends on the system:authenticated binding; got %s", seeded)
	}
	// The resident cell holds a stale body; a refresh must replace it with the
	// seeded one.
	in.RepresentativeGroups = []string{l262Group}
	if !cache.ResolvedCache().PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: []byte(`{"granted":"stale"}`), CreatedAt: time.Now(), Inputs: in}) {
		t.Fatal("precondition: the resident cell was refused")
	}
	return seedCtx, k, *in, seeded
}

func TestRefresherRebuildsGroupRepresentativeAsSeeded1644(t *testing.T) {
	_, key, inputs, seeded := r1644Fixture(t)
	if !reflect.DeepEqual(inputs.RepresentativeGroups, []string{l262Group}) || inputs.RepresentativeUsername != "" {
		t.Fatalf("the recorded representative is the credential's own groups, got %q / %q", inputs.RepresentativeUsername, inputs.RepresentativeGroups)
	}
	before := rbac.UnmarkedUsernamelessEvaluations()
	restore := setResolveOnceForTest(func(ctx context.Context, _ cache.ResolvedKeyInputs) ([]byte, error) {
		return r1644Render(t, ctx), nil
	})
	defer restore()
	if err := resolveAndPopulateL1(context.Background(), inputs, nil, nil); err != nil {
		t.Fatalf("resolveAndPopulateL1: %v", err)
	}
	ent, ok := cache.ResolvedCache().Get(key)
	if !ok {
		t.Fatalf("the refresh stored nothing under the seeded key")
	}
	if string(ent.RawJSON) != string(seeded) {
		t.Errorf("refreshed body %s differs from the seeded body %s: the refresher rebuilt the representative narrower", ent.RawJSON, seeded)
	}
	if got := rbac.UnmarkedUsernamelessEvaluations() - before; got != 0 {
		t.Errorf("%d username-less evaluations reached EvaluateRBAC without the group-representative mark", got)
	}
}

// A representative that drifted out of the class is repicked to the group
// representative; the repicked identity is the BARE groups and the refresh under
// it equals the seeded body, under the unchanged key.
func TestRepickReturnsBareGroupsAndRefreshEqualsSeed1644(t *testing.T) {
	const drifter = "r1644-drifter"
	_, key, inputs, seeded := r1644Fixture(t, drifter)

	u, g, src, ok := repickRepresentative(context.Background(), &inputs, nil)
	if !ok || src != repSourceGroup || u != "" {
		t.Fatalf("repick = (%q, %v, %q, %v), want the group representative", u, g, src, ok)
	}
	if !reflect.DeepEqual(g, []string{l262Group}) {
		t.Fatalf("repick returned %q, want the credential's own groups (no system:authenticated)", g)
	}

	// Record a drifted representative (a user holding a binding of their own), so
	// the refresher itself takes the repick branch.
	drifted := inputs
	drifted.RepresentativeUsername, drifted.RepresentativeGroups = drifter, []string{l262Group}
	before := rbac.UnmarkedUsernamelessEvaluations()
	restore := setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		if in.RepresentativeUsername != "" || !reflect.DeepEqual(in.RepresentativeGroups, []string{l262Group}) {
			t.Errorf("the refresh ran under %q / %q, want the repicked bare group representative", in.RepresentativeUsername, in.RepresentativeGroups)
		}
		return r1644Render(t, ctx), nil
	})
	defer restore()
	if err := resolveAndPopulateL1(context.Background(), drifted, nil, nil); err != nil {
		t.Fatalf("resolveAndPopulateL1: %v", err)
	}
	ent, found := cache.ResolvedCache().Get(key)
	if !found {
		t.Fatalf("the repicked refresh stored nothing under the unchanged key")
	}
	if string(ent.RawJSON) != string(seeded) {
		t.Errorf("repicked refresh body %s differs from the seeded body %s", ent.RawJSON, seeded)
	}
	if ent.Inputs == nil || ent.Inputs.RepresentativeUsername != "" || !reflect.DeepEqual(ent.Inputs.RepresentativeGroups, []string{l262Group}) {
		t.Errorf("the re-Put must record the bare group representative")
	}
	if got := rbac.UnmarkedUsernamelessEvaluations() - before; got != 0 {
		t.Errorf("%d username-less evaluations reached EvaluateRBAC without the mark", got)
	}
}
