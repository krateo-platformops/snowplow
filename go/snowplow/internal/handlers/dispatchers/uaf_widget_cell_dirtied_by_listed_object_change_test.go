// uaf_widget_cell_dirtied_by_listed_object_change_test.go — the widget half of
// the question the restactions twin asks (restactions/api
// uaf_cell_dirtied_by_listed_object_change_test.go): does a change to an object
// a UAF RESTAction lists mark the RESOLVED WIDGET cell that folds that RESTAction's
// rows dirty, so the refresher re-resolves it and it holds the new data? And the
// same for a resourcesRefsTemplate target the widget expands from those rows.
//
// ANSWERS PINNED HERE
//
//	(3) widget cell folding a UAF RA's rows: YES. No dispatcher edge is involved.
//	    apiref.Resolve runs the real RESTAction in-process under the WIDGET's L1
//	    key, and the stage loop's edge-3 recorder (api/resolve.go "Edge type 3")
//	    records the listed GVR under that key.
//	(4) resourcesRefsTemplate target: YES, by a different record. The edge on the
//	    expanded target is written by recordWidgetDeps from the RESOLVED widget's
//	    status.resourcesRefs.items (deps_extract.go "Edge type 1"); the template
//	    itself records nothing.
//
// WHAT IS REAL. A real ResourceWatcher with real informers over a fake apiserver;
// real object mutations through the dynamic client; the real widgets.Resolve
// (apiRef -> real restactions resolve with a real UAF stage and the real RBAC
// refilter -> widgetDataTemplate -> resourcesRefsTemplate -> resourcesrefs); the
// real recordWidgetDeps; the real DepTracker, ResolvedCacheStore and refresher.
// STAND-IN: the RefreshFunc. resolveAndPopulateL1 pulls in the dispatcher's
// request machinery; the stand-in has its shape (WithL1KeyContext, widgets.Resolve,
// recordWidgetDeps, gated Replace) and stamps the UAF TTLOverride through the shared
// cache.UAFTTLOverrideForEntry. The CRD-status validation hop is swapped for a
// no-op (it needs discovery); nothing else in widgets.Resolve is.
package dispatchers

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const (
	uafwUser = "uafw-user"
	uafwNS   = "team-a"
	uafwRAns = "krateo-system"
	uafwRA   = "uafw-ra"
)

var (
	uafwBacking = schema.GroupVersionResource{Group: "things.krateo.io", Version: "v1", Resource: "things"}
	uafwOther   = schema.GroupVersionResource{Group: "others.krateo.io", Version: "v1", Resource: "others"}
	uafwRAGVR   = schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}
	uafwPanel   = schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "panels"}
	uafwCMGVR   = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
)

func uafwThing(gvr schema.GroupVersionResource, kind, ns, name, label string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.GroupVersion().String(),
		"kind":       kind,
		"metadata":   map[string]any{"namespace": ns, "name": name},
		"spec":       map[string]any{"label": label},
	}}
}

// uafwRACR is the UAF RESTAction: list things (SA-dispatched, informer-served),
// refilter per object by `get` in the object's namespace, project name/ns/label.
func uafwRACR() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "templates.krateo.io/v1",
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": uafwRA, "namespace": uafwRAns},
		"spec": map[string]any{
			"api": []any{map[string]any{
				"name":   "rows",
				"path":   "/apis/things.krateo.io/v1/things",
				"verb":   "GET",
				"filter": "[.rows.items[]? | {name: .metadata.name, ns: .metadata.namespace, label: .spec.label}]",
				"userAccessFilter": map[string]any{
					"verb": "get", "group": "things.krateo.io", "resource": "things",
					"namespaceFrom": ".metadata.namespace",
				},
			}},
			"filter": "{rows: .rows}",
		},
	}}
}

// uafwWidget folds the RA's rows into widgetData and expands one ConfigMap ref per
// row through resourcesRefsTemplate.
func uafwWidget() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "uafw-panel", "namespace": uafwRAns},
		"spec": map[string]any{
			"apiRef": map[string]any{"name": uafwRA, "namespace": uafwRAns},
			"widgetDataTemplate": []any{map[string]any{
				"forPath": "rows", "expression": "${ .rows }",
			}},
			"resourcesRefsTemplate": []any{map[string]any{
				"iterator": "${ .rows }",
				"template": map[string]any{
					"id": "${ \"cm-\" + .name }", "apiVersion": "v1", "resource": "configmaps",
					"namespace": "${ .ns }", "name": "${ .name }", "verb": "GET",
				},
			}},
		},
	}}
}

type uafwFixture struct {
	dyn       dynamic.Interface
	store     *cache.ResolvedCacheStore
	key       string
	refreshes atomic.Int32
}

func (f *uafwFixture) resolveWidget(parent context.Context, k string) (*widgets.Widget, error) {
	ctx := xcontext.BuildContext(parent,
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: uafwUser}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://test.invalid"}))
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: "https://test.invalid"})
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	w := uafwWidget()
	got, err := widgets.Resolve(ctx, widgets.ResolveOptions{In: w, RC: &rest.Config{}, AuthnNS: uafwRAns})
	if err != nil {
		return nil, err
	}
	// The dispatcher records the widget's declarative edges from the RESOLVED object.
	recordWidgetDeps(ctx, slog.Default(), k, uafwPanel, got)
	return got, nil
}

func uafwBody(w *widgets.Widget) []byte {
	b, _ := json.Marshal(w.Object["status"])
	return b
}

func newUAFWidgetFixture(t *testing.T) *uafwFixture {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("UAF_RESOLVED_TTL_SECONDS", "300")
	prev := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	cache.ResetRefresherForTest()
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() {
		cache.ResetRefresherForTest()
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})
	t.Cleanup(cache.SetRefresherRateFloorForTest("0"))

	cmRule := []rbacv1.PolicyRule{
		{APIGroups: []string{"templates.krateo.io"}, Resources: []string{"restactions"}, Verbs: []string{"get", "list"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}},
	}
	seed := []runtime.Object{
		uafwThing(uafwBacking, "Thing", uafwNS, "thing-a", "v1"),
		uafwThing(uafwBacking, "Thing", "team-b", "thing-b", "v1"),
		uafwThing(uafwOther, "Other", uafwNS, "other-a", "v1"),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"namespace": uafwNS, "name": "thing-a"},
			"data":     map[string]any{"k": "v1"},
		}},
		uafwRACR(),
		&rbacv1.ClusterRole{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafw-reader"}, Rules: cmRule,
		},
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafw-reader-b"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: uafwUser}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "uafw-reader"},
		},
		&rbacv1.Role{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafw-things", Namespace: uafwNS},
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{"things.krateo.io"},
				Resources: []string{"things"}, Verbs: []string{"get", "list"}}},
		},
		&rbacv1.RoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafw-things-b", Namespace: uafwNS},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: uafwUser}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "uafw-things"},
		},
	}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	rb := func(r string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: r}
	}
	listKinds := map[schema.GroupVersionResource]string{
		uafwBacking: "ThingList", uafwOther: "OtherList", uafwRAGVR: "RESTActionList",
		uafwPanel: "PanelList", uafwCMGVR: "ConfigMapList",
		rb("roles"): "RoleList", rb("rolebindings"): "RoleBindingList",
		rb("clusterroles"): "ClusterRoleList", rb("clusterrolebindings"): "ClusterRoleBindingList",
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(rw.Stop)
	for _, g := range []schema.GroupVersionResource{uafwBacking, uafwOther, uafwRAGVR, uafwCMGVR} {
		_, syncCh := rw.EnsureResourceType(g)
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("%v informer did not sync", g)
		}
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(wctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	for end := time.Now().Add(5 * time.Second); !rw.IsServable(uafwRAGVR); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("restactions GVR never became servable — objects.Get would leave the informer")
		}
	}
	// The own-RBAC snapshot publish is async; the first RBAC verdict must see it.
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("own initial RBAC publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	cache.CompleteRBACSnapshotForTest(t)

	t.Cleanup(restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://sa.invalid"}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	f := &uafwFixture{dyn: dyn, store: cache.ResolvedCache()}
	in := cache.ResolvedKeyInputs{CacheEntryClass: "widgets", Group: uafwPanel.Group, Version: uafwPanel.Version,
		Resource: uafwPanel.Resource, Namespace: uafwRAns, Name: "uafw-panel", HasUAF: true}
	f.key = cache.ComputeKey(in)

	cache.RegisterRefreshFunc("widgets", func(hctx context.Context, k string, used cache.ResolvedKeyInputs) error {
		f.refreshes.Add(1)
		gen0 := f.store.CaptureGen(k)
		rctx := cache.WithL1KeyContext(hctx, k)
		w, rerr := f.resolveWidget(rctx, k)
		if rerr != nil {
			return rerr
		}
		f.store.ReplaceResolvedIfGen(rctx, fixtureStoreVerdict, k, &cache.ResolvedEntry{
			RawJSON: uafwBody(w), Inputs: &used, TTLOverride: cache.UAFTTLOverrideForEntry(&used),
		}, gen0)
		return nil
	})
	rctx, rcancel := context.WithCancel(context.Background())
	t.Cleanup(rcancel)
	cache.StartRefresher(rctx)

	// Cold fill through the real widgets.Resolve, Put as the dispatcher does.
	octx := cache.WithL1KeyContext(context.Background(), f.key)
	gen0 := f.store.CaptureGen(f.key)
	w, err := f.resolveWidget(octx, f.key)
	if err != nil {
		t.Fatalf("setup: widgets.Resolve: %v", err)
	}
	body := string(uafwBody(w))
	if !strings.Contains(body, `"name":"thing-a"`) || strings.Contains(body, "thing-b") {
		t.Fatalf("setup: the widget must fold the UAF-narrowed rows (thing-a only, real RBAC); status=%s", body)
	}
	if !strings.Contains(body, `"path"`) || !strings.Contains(body, "configmaps") {
		t.Fatalf("setup: the resourcesRefsTemplate must have expanded a configmaps ref per row; status=%s", body)
	}
	if !f.store.PutResolvedIfGen(octx, fixtureStoreVerdict, f.key, &cache.ResolvedEntry{
		RawJSON: uafwBody(w), Inputs: &in, TTLOverride: cache.UAFTTLOverrideForEntry(&in),
	}, gen0) {
		t.Fatalf("setup: PutResolvedIfGen refused")
	}
	if e, ok := f.store.Get(f.key); !ok || e.TTLOverride <= 0 {
		t.Fatalf("setup: the widget cell must be resident and UAF-capped; ok=%v", ok)
	}
	return f
}

func (f *uafwFixture) waitBody(want string) (string, bool) {
	var last string
	for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(15 * time.Millisecond) {
		if e, hit := f.store.Get(f.key); hit {
			last = string(e.RawJSON)
			if strings.Contains(last, want) {
				return last, true
			}
		}
	}
	return last, false
}

func uafwMutate(t *testing.T, dyn dynamic.Interface, obj *unstructured.Unstructured, gvr schema.GroupVersionResource) {
	t.Helper()
	seq0 := cache.DepEventSeqForTest()
	if _, err := dyn.Resource(gvr).Namespace(obj.GetNamespace()).Update(context.Background(), obj, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update %v %s/%s: %v", gvr, obj.GetNamespace(), obj.GetName(), err)
	}
	for end := time.Now().Add(5 * time.Second); cache.DepEventSeqForTest() == seq0; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the dep event never reached OnObjectEvent for %v %s", gvr, obj.GetName())
		}
	}
}

func uafwEdgeOn(key string, gvr schema.GroupVersionResource) bool {
	for _, e := range cache.Deps().EdgesUnder(key) {
		if e.GVR == gvr {
			return true
		}
	}
	return false
}

// TestUAFWidgetCell_DirtiedByListedObjectChange — cases 3 (rows fold), 4
// (resourcesRefsTemplate target) and the case-5 negative, on the widget cell.
func TestUAFWidgetCell_DirtiedByListedObjectChange(t *testing.T) {
	f := newUAFWidgetFixture(t)

	// Case 3 precondition: the WIDGET's key carries the listed GVR (recorded by
	// the stage loop under the widget's L1 key; not copied from the content key).
	if !uafwEdgeOn(f.key, uafwBacking) {
		t.Fatalf("CASE 3: the widget cell %s holds no edge on the RA's listed GVR %v; edges=%v",
			f.key, uafwBacking, cache.Deps().EdgesUnder(f.key))
	}
	// Case 4 precondition: and on the expanded resourcesRefsTemplate target.
	if !uafwEdgeOn(f.key, uafwCMGVR) {
		t.Fatalf("CASE 4: the widget cell %s holds no edge on the resourcesRefsTemplate target GVR %v; edges=%v",
			f.key, uafwCMGVR, cache.Deps().EdgesUnder(f.key))
	}

	// Case 3: a jq-read field of a listed, visible object changes.
	before := f.refreshes.Load()
	uafwMutate(t, f.dyn, uafwThing(uafwBacking, "Thing", uafwNS, "thing-a", "v2"), uafwBacking)
	got, ok := f.waitBody(`"label":"v2"`)
	if !ok {
		t.Fatalf("CASE 3: RESOLVED UAF WIDGET CELL NOT REFRESHED after a listed object changed; cell=%s (refreshes=%d)",
			got, f.refreshes.Load()-before)
	}

	// Case 4: the resourcesRefsTemplate target (a ConfigMap the rows name) changes.
	// The widget cell does not hold its data, only the ref, so the observable is
	// the enqueue: the real refresher must re-resolve the widget cell.
	before = f.refreshes.Load()
	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": uafwNS, "name": "thing-a"},
		"data":     map[string]any{"k": "v2"},
	}}
	uafwMutate(t, f.dyn, cm, uafwCMGVR)
	for end := time.Now().Add(6 * time.Second); f.refreshes.Load() == before && time.Now().Before(end); time.Sleep(15 * time.Millisecond) {
	}
	if f.refreshes.Load() == before {
		t.Fatalf("CASE 4: a change to the resourcesRefsTemplate target did not enqueue the UAF widget cell")
	}

	// Case 5: an unrelated GVR does not enqueue it.
	time.Sleep(300 * time.Millisecond) // let case 4's refresh settle
	settle := f.refreshes.Load()
	uafwMutate(t, f.dyn, uafwThing(uafwOther, "Other", uafwNS, "other-a", "v2"), uafwOther)
	time.Sleep(500 * time.Millisecond)
	if n := f.refreshes.Load() - settle; n != 0 {
		t.Fatalf("CASE 5: an UNRELATED object change enqueued the UAF widget cell %d time(s)", n)
	}

	// The instrument is alive after the negative.
	uafwMutate(t, f.dyn, uafwThing(uafwBacking, "Thing", uafwNS, "thing-a", "v3"), uafwBacking)
	if got, ok := f.waitBody(`"label":"v3"`); !ok {
		t.Fatalf("refresher no longer converging after the negative arm: %s", got)
	}
}
