// issue351_several_kinds_test.go — #351: a ns-scoped iterator whose elements name several
// kinds gets every kind, and every kind gets its informer. The iterator collapse once
// answered such a stage with one LIST of element 0's kind: the others were missing from
// the answer, and their DELETEs went unseen. The collapse is gone (#2018).
//
//   A_content: the result contains BOTH the widget AND the gadget kind, also when the
//     widgets of every namespace are stored.
//   C_informer: with ONLY widgets pre-registered, after the resolve the gadgets
//     informer exists.

package api

import (
	"context"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

// Two GVRs in ONE group so a single ns-scoped path template collapses by
// interpolating the resource segment (.plural) — the heterogeneous shape.
var (
	gizmoWidgetsGVR = schema.GroupVersionResource{Group: "gizmos.krateo.io", Version: "v1", Resource: "widgets"}
	gizmoGadgetsGVR = schema.GroupVersionResource{Group: "gizmos.krateo.io", Version: "v1", Resource: "gadgets"}
)

const gizmoBroadUser = "gizmo-broad-user"

func gizmoObject(apiVersion, kind, ns, name string) runtime.Object {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": apiVersion, "kind": kind,
		"metadata": map[string]any{"namespace": ns, "name": name},
	}}
}

// newGizmoWatcher seeds widgets + gadgets in team-a, grants gizmoBroadUser
// cluster-wide `list` on BOTH resources, and syncs an informer for widgets. The
// gadgets informer is pre-synced ONLY when registerGadgets is true (the content
// arm needs it live to serve gadgets in the fallback); the informer arm passes
// false so that the RESOLVE's own lazy registration is what the assertion
// observes.
func newGizmoWatcher(t *testing.T, registerGadgets bool) *cache.ResourceWatcher {
	t.Helper()
	iterFailFastRetries(t) // any stray httpcall 4xx/5xx fails fast, not 5x15s
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() {
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})

	seed := []runtime.Object{
		gizmoObject("gizmos.krateo.io/v1", "Widget", "team-a", "widget-a"),
		gizmoObject("gizmos.krateo.io/v1", "Gadget", "team-a", "gadget-a"),
	}
	cr := &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: "gizmo-lister"},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{gizmoWidgetsGVR.Group},
			Resources: []string{gizmoWidgetsGVR.Resource, gizmoGadgetsGVR.Resource},
			Verbs:     []string{"list"},
		}},
	}
	crb := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: "gizmo-broad-binding"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: gizmoBroadUser}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "gizmo-lister"},
	}
	seed = append(seed, cr, crb)

	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		gizmoWidgetsGVR: "WidgetList",
		gizmoGadgetsGVR: "GadgetList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(rw.Stop)

	toSync := []schema.GroupVersionResource{gizmoWidgetsGVR}
	if registerGadgets {
		toSync = append(toSync, gizmoGadgetsGVR)
	}
	for _, gvr := range toSync {
		added, syncCh := rw.EnsureResourceType(gvr)
		if !added {
			t.Fatalf("EnsureResourceType(%s): want added=true", gvr)
		}
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s informer did not sync within 5s", gvr)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(ctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	waitOwnRBACPublish(t, rw)
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	return rw
}

// heteroGizmoStage is a single iterator stage over (plural) in team-a, with an
// ns-scoped LIST path — the heterogeneous shape.
func heteroGizmoStage() *templates.API {
	return &templates.API{
		Name: "gizmos",
		Path: `${ "/apis/gizmos.krateo.io/v1/namespaces/" + .ns + "/" + .plural }`,
		Verb: ptr.To("GET"),
		DependsOn: &templates.Dependency{
			Iterator: ptr.To(`[{"ns":"team-a","plural":"widgets"},{"ns":"team-a","plural":"gadgets"}]`),
		},
	}
}

func gizmoCtx() context.Context {
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: gizmoBroadUser}),
	)
	return cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
}

// storeAllWidgets stores the widgets of every namespace.
func storeAllWidgets(t *testing.T, ctx context.Context) {
	t.Helper()
	Resolve(ctx, ResolveOptions{
		RC:                  &rest.Config{},
		Items:               []*templates.API{{Name: "all", Path: "/apis/gizmos.krateo.io/v1/widgets", Verb: ptr.To("GET")}},
		RESTActionNamespace: "default",
		RESTActionName:      "gizmo-all-widgets",
	})
	if _, ok := cache.ResolvedCache().GetNoTouch(cache.ComputeKey(contentKeyInputs(gizmoWidgetsGVR, "", ""))); !ok {
		t.Fatal("precondition: the widgets of every namespace are not stored")
	}
}

func gizmoResolve(t *testing.T, ctx context.Context) map[string]any {
	t.Helper()
	return Resolve(ctx, ResolveOptions{
		RC:                  &rest.Config{},
		Items:               []*templates.API{heteroGizmoStage()},
		RESTActionNamespace: "default",
		RESTActionName:      "gizmo-hetero-restaction",
	})
}

// collectKinds recursively walks any decoded-JSON value and returns the set of
// every object "kind" string it contains — robust to whatever merge shape the
// iterator aggregation produces (per-item Widget/Gadget and
// the WidgetList/GadgetList envelope kinds alike).
func collectKinds(v any) map[string]bool {
	out := map[string]bool{}
	var walk func(any)
	walk = func(x any) {
		switch xx := x.(type) {
		case map[string]any:
			if k, ok := xx["kind"].(string); ok {
				out[k] = true
			}
			for _, vv := range xx {
				walk(vv)
			}
		case []any:
			for _, e := range xx {
				walk(e)
			}
		}
	}
	walk(v)
	return out
}

func TestIssue351_A_Content_HeterogeneousIteratorServesEveryKind(t *testing.T) {
	newGizmoWatcher(t, true /*gadgets live so the fallback can serve it*/)
	ctx := gizmoCtx()
	storeAllWidgets(t, ctx)
	dict := gizmoResolve(t, ctx)

	kinds := collectKinds(dict["gizmos"])
	if !kinds["Widget"] && !kinds["WidgetList"] {
		t.Fatalf("#351 content precondition: result is missing the widget kind entirely — got %v", f351Keys(kinds))
	}
	if !kinds["Gadget"] && !kinds["GadgetList"] {
		t.Fatalf("RED #351 CONTENT: the heterogeneous iterator's result is MISSING the gadget kind — only "+
			"element-0's kind (widgets) was served. got kinds %v", f351Keys(kinds))
	}
}

func TestIssue351_C_Informer_ResolveRegistersEveryGVR(t *testing.T) {
	rw := newGizmoWatcher(t, false /*only widgets pre-registered*/)
	ctx := gizmoCtx()
	storeAllWidgets(t, ctx)
	_ = gizmoResolve(t, ctx)

	// After the heterogeneous resolve the gadgets informer MUST exist:
	// EnsureResourceType returns added=false for an already-registered GVR.
	addedG, _ := rw.EnsureResourceType(gizmoGadgetsGVR)
	if addedG {
		t.Fatalf("RED #351 INFORMER COVERAGE: after the heterogeneous resolve the gadgets GVR still had NO " +
			"informer (EnsureResourceType added=true), " +
			"so a gadgets DELETE would never dirty-mark the cell. The per-element fan-out must register every GVR.")
	}
}

func f351Keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
