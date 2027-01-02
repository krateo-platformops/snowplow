// issue1730_access_stage_test.go — #1730: a RESTAction access stage answers
// "may the CALLER <verb> <group>/<resource> [in <ns>] [named <n>]?" with
// rbac.UserCan, under the identity on the resolve's context.
//
// Driven through the real resolver (api.Resolve) against the real RBAC
// snapshot; the stage dials nothing, so no apiserver is needed.
//
// What each arm pins:
//   - tenant vs admin, at cluster and at namespace scope, and a resourceName;
//   - a namespaced grant does NOT satisfy a cluster-scope question, a
//     ClusterRoleBinding does;
//   - "*" is the literal RBAC wildcard request: per-kind grants only → false,
//     a wildcard grant → true;
//   - an iterator yields one element per item, in iterator order; a templated
//     verb renders per item;
//   - a RoleBinding added changes the answer on the next call AND the identity
//     segment of the cache key (SubjectBindingSetDigest) — the key rotation
//     that is the invalidation, with no key input added;
//   - request extras cannot inject the stage's name;
//   - the stage runs as the caller, never as the ServiceAccount.
package evaltest

import (
	"context"
	"reflect"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	api "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
)

const (
	a1730NS    = "team-a"
	a1730Group = "templates.krateo.io"
	a1730Res   = "restactions"
)

func a1730Seed() []runtime.Object {
	readVerbs := []string{"get", "list"}
	return []runtime.Object{
		// admin: ClusterRole with the literal wildcard in every position.
		clusterRole("everything", rbacv1.PolicyRule{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}),
		clusterRoleBinding("crb-admin", "everything", userSubject("admin")),
		// snowplow's own ServiceAccount is all-powerful, as in production: an
		// access stage evaluated as it would answer true for everyone.
		clusterRoleBinding("crb-sa", "everything", saSubject("krateo-system", "snowplow")),
		// tenant: a namespaced Role only.
		role(a1730NS, "ra-read", rule([]string{a1730Group}, []string{a1730Res}, readVerbs)),
		roleBinding(a1730NS, "rb-tenant", "Role", "ra-read", userSubject("tenant")),
		// kinduser: per-kind CLUSTER grants, no wildcard anywhere.
		clusterRole("ra-read-cluster", rule([]string{a1730Group}, []string{a1730Res}, readVerbs)),
		clusterRoleBinding("crb-kind", "ra-read-cluster", userSubject("kinduser")),
		// named: get on ONE object (resourceNames), namespaced.
		role(a1730NS, "ra-x", rbacv1.PolicyRule{APIGroups: []string{a1730Group}, Resources: []string{a1730Res},
			Verbs: []string{"get"}, ResourceNames: []string{"x"}}),
		roleBinding(a1730NS, "rb-named", "Role", "ra-x", userSubject("named")),
		// nobody holds an unrelated grant.
		role(a1730NS, "pods", rule([]string{""}, []string{"pods"}, []string{"get"})),
		roleBinding(a1730NS, "rb-nobody", "Role", "pods", userSubject("nobody")),
	}
}

func a1730Ctx(user string) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://sar.test", Token: user}),
	)
}

func a1730Stage(name string, a templates.AccessSpec) *templates.API {
	return &templates.API{Name: name, Access: &a}
}

// a1730Resolve resolves items as user and returns the dict.
func a1730Resolve(t *testing.T, user string, items []*templates.API, extras map[string]any) map[string]any {
	t.Helper()
	return api.Resolve(a1730Ctx(user), api.ResolveOptions{
		RC: &rest.Config{Host: "https://unused.test"}, Items: items, Extras: extras,
		Watcher: cache.Global(),
	})
}

// a1730Answers flattens dict[stage] to its allowed flags.
func a1730Answers(t *testing.T, dict map[string]any, stage string) []bool {
	t.Helper()
	list, ok := dict[stage].([]any)
	if !ok {
		t.Fatalf("dict[%q] = %#v, want a list", stage, dict[stage])
	}
	out := make([]bool, 0, len(list))
	for _, e := range list {
		m := e.(map[string]any)
		out = append(out, m["allowed"].(bool))
	}
	return out
}

func a1730One(t *testing.T, user string, a templates.AccessSpec) bool {
	t.Helper()
	got := a1730Answers(t, a1730Resolve(t, user, []*templates.API{a1730Stage("q", a)}, nil), "q")
	if len(got) != 1 {
		t.Fatalf("a stage without an iterator must yield exactly one element, got %d", len(got))
	}
	return got[0]
}

// okf-feature: permissions
func TestIssue1730_Access_TenantVsAdmin_ClusterAndNamespace(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	list := templates.AccessSpec{Verb: "list", Group: a1730Group, Resource: a1730Res}
	listNS := list
	listNS.Namespace = a1730NS

	cases := []struct {
		user          string
		cluster, inNS bool
	}{
		{"admin", true, true},
		// the tenant's grant is a Role: in its namespace yes, cluster scope no.
		{"tenant", false, true},
		// per-kind CLUSTER grants satisfy both scopes.
		{"kinduser", true, true},
		{"nobody", false, false},
	}
	for _, c := range cases {
		if got := a1730One(t, c.user, list); got != c.cluster {
			t.Errorf("%s cluster-scope list = %v, want %v", c.user, got, c.cluster)
		}
		if got := a1730One(t, c.user, listNS); got != c.inNS {
			t.Errorf("%s list in %s = %v, want %v", c.user, a1730NS, got, c.inNS)
		}
	}
	// discrimination: the matrix says both yes and no for the same stage.
	if a1730One(t, "tenant", list) == a1730One(t, "tenant", listNS) {
		t.Fatalf("the namespaced grant must separate cluster scope from its namespace")
	}
}

func TestIssue1730_Access_ResourceName(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	get := func(name string) templates.AccessSpec {
		return templates.AccessSpec{Verb: "get", Group: a1730Group, Resource: a1730Res, Namespace: a1730NS, Name: name}
	}
	if !a1730One(t, "named", get("x")) {
		t.Errorf("named holds get on x: want true")
	}
	if a1730One(t, "named", get("y")) {
		t.Errorf("named holds get on x only: get on y must be false")
	}
	// the kind as a whole is not what a resourceNames grant gives.
	if a1730One(t, "named", get("")) {
		t.Errorf("a resourceNames-scoped grant does not answer the kind as a whole (list-like question)")
	}
}

func TestIssue1730_Access_WildcardIsTheLiteralRBACRequest(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	star := []templates.AccessSpec{
		{Verb: "*", Group: a1730Group, Resource: a1730Res},
		{Verb: "list", Group: "*", Resource: a1730Res},
		{Verb: "list", Group: a1730Group, Resource: "*"},
	}
	for _, q := range star {
		// per-kind grants only (cluster-wide, even): "*" is NOT "any".
		if a1730One(t, "kinduser", q) {
			t.Errorf("kinduser holds per-kind grants only: %+v must be false (only a rule granting \"*\" matches)", q)
		}
		// a wildcard grant answers the literal wildcard request.
		if !a1730One(t, "admin", q) {
			t.Errorf("admin holds a wildcard grant: %+v must be true", q)
		}
	}
}

func TestIssue1730_Access_IteratorOrderAndTemplatedVerb(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	// "q" iterates the extras' verbs: templated verb, element order preserved.
	first := a1730Stage("first", templates.AccessSpec{Verb: "get", Group: a1730Group, Resource: a1730Res})
	q := &templates.API{
		Name: "q",
		Access: &templates.AccessSpec{
			Verb: "${ . }", Group: a1730Group, Resource: a1730Res, Namespace: a1730NS,
		},
		DependsOn: &templates.Dependency{Name: "first", Iterator: ptr.To(".verbs")},
	}
	verbs := []any{"delete", "get", "create", "list"}
	dict := a1730Resolve(t, "tenant", []*templates.API{first, q}, map[string]any{"verbs": verbs})

	list, ok := dict["q"].([]any)
	if !ok || len(list) != len(verbs) {
		t.Fatalf("dict[q] = %#v, want %d elements", dict["q"], len(verbs))
	}
	var gotVerbs []any
	var gotAllowed []bool
	for _, e := range list {
		m := e.(map[string]any)
		gotVerbs = append(gotVerbs, m["verb"])
		gotAllowed = append(gotAllowed, m["allowed"].(bool))
		for _, k := range []string{"verb", "group", "resource", "namespace", "name", "allowed"} {
			if _, ok := m[k]; !ok {
				t.Errorf("element lacks %q: %#v", k, m)
			}
		}
	}
	if !reflect.DeepEqual(gotVerbs, verbs) {
		t.Errorf("elements out of iterator order: %v, want %v", gotVerbs, verbs)
	}
	// tenant: get+list in its namespace; delete/create not.
	if want := []bool{false, true, false, true}; !reflect.DeepEqual(gotAllowed, want) {
		t.Errorf("per-verb answers = %v, want %v", gotAllowed, want)
	}
}

func TestIssue1730_Access_RoleBindingChangeRotatesTheAnswerAndTheKey(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	listNS := templates.AccessSpec{Verb: "list", Group: a1730Group, Resource: a1730Res, Namespace: "team-b"}
	groups := []string{"portal"}
	digestBefore := rbac.SubjectBindingSetDigest("tenant", groups)
	if a1730One(t, "tenant", listNS) {
		t.Fatalf("PRE: tenant has no grant in team-b")
	}

	// A RoleBinding for tenant in team-b appears (a new published snapshot).
	old := cache.Global().Snapshot()
	next := &cache.RBACSnapshot{
		PublishSeq:          old.PublishSeq + 1,
		ClusterRoleBindings: old.ClusterRoleBindings,
		RoleBindingsByNS:    map[string][]*rbacv1.RoleBinding{},
		ClusterRolesByName:  old.ClusterRolesByName,
		RolesByNSName:       old.RolesByNSName,
	}
	for ns, rbs := range old.RoleBindingsByNS {
		next.RoleBindingsByNS[ns] = append([]*rbacv1.RoleBinding(nil), rbs...)
	}
	next.RoleBindingsByNS["team-b"] = append(next.RoleBindingsByNS["team-b"],
		roleBinding("team-b", "rb-tenant-b", "ClusterRole", "ra-read-cluster", userSubject("tenant")))
	cache.RebuildSubjectIndexesForTest(next)
	cache.PublishRBACSnapshotForTest(next)

	if !a1730One(t, "tenant", listNS) {
		t.Errorf("a RoleBinding was added: the next call must answer true")
	}
	if digestAfter := rbac.SubjectBindingSetDigest("tenant", groups); digestAfter == digestBefore {
		t.Errorf("the verdict changed but the key's identity segment did not: the cell would not rotate")
	}
}

func TestIssue1730_Access_ExtrasCannotInjectTheStageName(t *testing.T) {
	items := []*templates.API{a1730Stage("allowed", templates.AccessSpec{Verb: "get", Resource: "pods"})}
	err := api.CheckReservedExtras(items, map[string]any{"allowed": []any{map[string]any{"allowed": true}}})
	if err == nil {
		t.Fatalf("extras naming an access stage's output must be refused (#1116)")
	}
	if err := api.CheckReservedExtras(items, map[string]any{"other": 1}); err != nil {
		t.Fatalf("CONTROL: an unrelated extra must pass: %v", err)
	}
}

// okf-feature: permissions
func TestIssue1730_Access_EvaluatesAsTheCallerNotTheServiceAccount(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	// nobody has no grant while the ServiceAccount holds everything: the
	// verdict must follow the caller's UserInfo, never the ServiceAccount's.
	q := templates.AccessSpec{Verb: "list", Group: a1730Group, Resource: a1730Res}
	if a1730One(t, "nobody", q) {
		t.Fatalf("nobody must be denied")
	}
	if !a1730One(t, "admin", q) {
		t.Fatalf("CONTROL: admin must be allowed")
	}
}

// The executed stage marks the resolve: an identity-free Put (widgetContent)
// declines on this sink, and it is NOT the UAF sink.
// An iterator that yields nothing asked no question: dict[stage] is the empty
// list, never unset (the output is always a list), through the real RBAC path.
func TestIssue1730_Access_EmptyIteratorYieldsAnEmptyList(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	first := a1730Stage("first", templates.AccessSpec{Verb: "get", Group: a1730Group, Resource: a1730Res})
	q := &templates.API{
		Name:      "q",
		Access:    &templates.AccessSpec{Verb: "${ . }", Group: a1730Group, Resource: a1730Res},
		DependsOn: &templates.Dependency{Name: "first", Iterator: ptr.To(".verbs")},
	}
	d := a1730Resolve(t, "tenant", []*templates.API{first, q}, map[string]any{"verbs": []any{}})
	got, present := d["q"]
	if !present {
		t.Fatalf("an empty iterator must leave dict[q] = [] but the key is unset")
	}
	if l, ok := got.([]any); !ok || len(l) != 0 {
		t.Fatalf("dict[q] = %#v, want an empty list", got)
	}
}

func TestIssue1730_Access_ExecutionBumpsTheAccessSinkOnly(t *testing.T) {
	newTestWatcher(t, a1730Seed()...)
	t.Setenv("TEST_MODE", "true")

	ctx, access := cache.WithAccessTouchedSink(a1730Ctx("tenant"))
	ctx, uaf := cache.WithUAFTouchedSink(ctx)
	_ = api.Resolve(ctx, api.ResolveOptions{
		RC:    &rest.Config{Host: "https://unused.test"},
		Items: []*templates.API{a1730Stage("q", templates.AccessSpec{Verb: "list", Resource: a1730Res})},
	})
	if access.Count() == 0 {
		t.Errorf("a resolve that ran an access stage must mark the access sink")
	}
	if uaf.Count() != 0 {
		t.Errorf("the access stage must not feed the UAF sink (no UAF short TTL)")
	}
}
