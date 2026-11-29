// uaf_cell_dirtied_by_listed_object_change_test.go — does a change to an object
// in the listed set of a UAF-bearing RESTAction mark the RESOLVED cell dirty,
// so the refresher re-resolves it and it holds the new data?
//
// WHY THE QUESTION. A userAccessFilter (UAF) cell carries the short
// UAF_RESOLVED_TTL_SECONDS cap and is excluded from the proactive keep-warm
// sweep (TTLOverride != 0, cache/resolved.go "m.TTLOverrideSeconds == 0"). Its
// only freshness path is therefore the dep-event dirty-mark. The apistage
// content cell records its edges on its OWN contentKey (apistage.go
// Record/RecordList(ctx, contentKey, ...)); the question is whether the resolved
// cell ALSO carries an edge on the listed GVR under ITS key.
//
// ANSWER (pinned here). It does, from a second, independent record: the stage
// loop's edge-3 recorder (resolve.go, "Edge type 3 dep recording") records
// (gvr, ns, name|*) under cache.L1KeyFromContext(ctx) — the resolved cell's key —
// for every inner GET, UAF or not, whichever way the call is then served
// (informer, content cell, apiserver). The refresher's re-resolve re-records it.
//
// WHAT IS REAL. A real ResourceWatcher over a fake apiserver with real
// informers; real object mutations through the dynamic client (dep events reach
// Deps().OnObjectEvent through the real watch handler); the real api.Resolve
// stage loop with a real UAF stage (SA-dispatched list from the informer, the
// per-object refilter run through the real RBAC evaluator); the real
// DepTracker, ResolvedCacheStore and refresher (StartRefresher). WHAT IS
// STAND-IN. The RefreshFunc: resolveAndPopulateL1 lives in dispatchers, which
// this package cannot import. The stand-in mirrors its shape (WithL1KeyContext,
// re-resolve, gated Replace) and stamps the same UAF TTLOverride via the shared
// cache.UAFTTLOverrideForEntry.
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"sync/atomic"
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
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const uafCellUser = "uaf-cell-user"

// uafCellObj is an object with a label the RA's jq reads.
func uafCellObj(gvr schema.GroupVersionResource, kind, ns, name, label string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.Group + "/" + gvr.Version,
		"kind":       kind,
		"metadata":   map[string]any{"namespace": ns, "name": name},
		"spec":       map[string]any{"label": label},
	}}
}

// newUAFCellWatcher: widgets in team-a (visible to uafCellUser) and team-b
// (denied by the UAF refilter), gadgets in team-a (unrelated GVR). The user may
// get widgets only in team-a, so the UAF narrowing is real.
func newUAFCellWatcher(t *testing.T) dynamic.Interface {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("UAF_RESOLVED_TTL_SECONDS", "300")
	cache.ResetRefresherForTest()
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() {
		cache.ResetRefresherForTest()
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})
	seed := []runtime.Object{
		uafCellObj(f1WidgetsGVR, "Widget", "team-a", "widget-a", "v1"),
		uafCellObj(f1WidgetsGVR, "Widget", "team-b", "widget-b", "v1"),
		uafCellObj(g375Gadgets, "Gadget", "team-a", "gadget-a", "v1"),
		&rbacv1.Role{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafc-getter", Namespace: "team-a"},
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{f1WidgetsGVR.Group},
				Resources: []string{f1WidgetsGVR.Resource}, Verbs: []string{"get", "list"}}},
		},
		&rbacv1.RoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "uafc-getter-b", Namespace: "team-a"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: uafCellUser}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "uafc-getter"},
		},
	}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		f1WidgetsGVR: "WidgetList",
		g375Gadgets:  "GadgetList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(rw.Stop)
	for _, g := range []schema.GroupVersionResource{f1WidgetsGVR, g375Gadgets} {
		_, syncCh := rw.EnsureResourceType(g)
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("%v informer did not sync", g)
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

	orig := serviceAccountEndpointFn
	serviceAccountEndpointFn = func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://sa.invalid"}, nil
	}
	t.Cleanup(func() { serviceAccountEndpointFn = orig })
	return dyn
}

// uafCellStage is the UAF stage: list widgets (SA-dispatched, informer-served),
// refilter per object by `get` in the object's namespace, project name+label.
func uafCellStage() *templates.API {
	return &templates.API{
		Name:   "rows",
		Path:   "/apis/" + f1WidgetsGVR.Group + "/" + f1WidgetsGVR.Version + "/" + f1WidgetsGVR.Resource,
		Verb:   ptr.To(http.MethodGet),
		Filter: ptr.To("[.rows.items[]? | {name: .metadata.name, label: .spec.label}]"),
		UserAccessFilter: &templates.UserAccessFilterSpec{
			Verb: "get", Group: f1WidgetsGVR.Group, Resource: f1WidgetsGVR.Resource,
			NamespaceFrom: ".metadata.namespace",
		},
	}
}

func uafCellResolve(parent context.Context, stages ...*templates.API) map[string]any {
	ctx := xcontext.BuildContext(parent, xcontext.WithUserInfo(jwtutil.UserInfo{Username: uafCellUser}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	return Resolve(ctx, ResolveOptions{
		RC: &rest.Config{}, Items: stages,
		RESTActionNamespace: "default", RESTActionName: "uafc",
	})
}

// uafCellRows renders dict["rows"] as "name=label" pairs, sorted.
func uafCellRows(dict map[string]any) string {
	var out []string
	rows, _ := dict["rows"].([]any)
	for _, r := range rows {
		m, _ := r.(map[string]any)
		n, _ := m["name"].(string)
		l, _ := m["label"].(string)
		out = append(out, n+"="+l)
	}
	sort.Strings(out)
	b, _ := json.Marshal(out)
	return string(b)
}

// uafCellMutate updates (gvr, ns, name).spec.label through the dynamic client and
// blocks until the dep event reached OnObjectEvent (depEventSeq advanced).
func uafCellMutate(t *testing.T, dyn dynamic.Interface, gvr schema.GroupVersionResource, kind, ns, name, label string) {
	t.Helper()
	seq0 := cache.DepEventSeqForTest()
	if _, err := dyn.Resource(gvr).Namespace(ns).Update(context.Background(),
		uafCellObj(gvr, kind, ns, name, label), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update %v %s/%s: %v", gvr, ns, name, err)
	}
	for end := time.Now().Add(5 * time.Second); cache.DepEventSeqForTest() == seq0; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the dep event for %v %s/%s never reached OnObjectEvent", gvr, ns, name)
		}
	}
}

type uafCellFixture struct {
	dyn       dynamic.Interface
	store     *cache.ResolvedCacheStore
	key       string
	refreshes atomic.Int32
}

// newUAFCellFixture resolves the UAF RA once (cold fill, real resolve), Puts the
// cell the way the dispatcher does (HasUAF stamped, UAF TTLOverride), and starts
// the real refresher with the dispatcher-shaped RefreshFunc stand-in.
func newUAFCellFixture(t *testing.T) *uafCellFixture {
	t.Helper()
	f := &uafCellFixture{dyn: newUAFCellWatcher(t)}
	t.Cleanup(cache.SetRefresherRateFloorForTest("0"))
	cache.ResetRefresherForTest()
	f.store = cache.ResolvedCache()
	in := cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Namespace: "default", Name: "uafc"}
	f.key = cache.ComputeKey(in)

	cache.RegisterRefreshFunc("restactions", func(hctx context.Context, k string, used cache.ResolvedKeyInputs) error {
		f.refreshes.Add(1)
		gen0 := f.store.CaptureGen(k)
		rctx, sink := cache.WithUAFTouchedSink(cache.WithL1KeyContext(hctx, k))
		dict := uafCellResolve(rctx, uafCellStage())
		body, _ := json.Marshal(dict["rows"])
		// Stamped from the OBSERVED sink, as resolveAndPopulateL1 does (never by hand).
		if sink.Count() > 0 {
			used.HasUAF = true
		}
		f.store.ReplaceResolvedIfGen(rctx, fixtureStoreVerdict, k, &cache.ResolvedEntry{
			RawJSON: body, Inputs: &used, TTLOverride: cache.UAFTTLOverrideForEntry(&used),
		}, gen0)
		return nil
	})
	rctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cache.StartRefresher(rctx)
	// Quiesce before the reset cleanups run: the last mutation's dep event may still
	// be walking its marks on the dep worker, and ResetResolvedCacheForTest would
	// race its read of the sliceability worker (CI -race, #1642).
	t.Cleanup(func() {
		for end := time.Now().Add(5 * time.Second); cache.DepWatchStatsSnapshot().DeleteQueueDepth != 0 && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		}
		time.Sleep(200 * time.Millisecond)
	})

	octx, sink := cache.WithUAFTouchedSink(cache.WithL1KeyContext(context.Background(), f.key))
	gen0 := f.store.CaptureGen(f.key)
	dict := uafCellResolve(octx, uafCellStage())
	if sink.Count() > 0 {
		in.HasUAF = true // the observed-sink stamp the dispatcher Put sites use
	}
	if got := uafCellRows(dict); got != `["widget-a=v1"]` {
		t.Fatalf("setup: the UAF refilter must narrow to team-a's widget only (real RBAC); got %s", got)
	}
	body, _ := json.Marshal(dict["rows"])
	if !f.store.PutResolvedIfGen(octx, fixtureStoreVerdict, f.key, &cache.ResolvedEntry{
		RawJSON: body, Inputs: &in, TTLOverride: cache.UAFTTLOverrideForEntry(&in),
	}, gen0) {
		t.Fatalf("setup: PutResolvedIfGen refused")
	}
	e, ok := f.store.Get(f.key)
	if !ok || e.TTLOverride <= 0 {
		t.Fatalf("setup: the cell must be resident and UAF-capped (the keep-warm-excluded shape); ok=%v entry=%+v", ok, e)
	}
	return f
}

func (f *uafCellFixture) waitRows(want string) (string, bool) {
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

func uafCellEdgeOnWidgets(edges []cache.DepKey) bool {
	for _, e := range edges {
		if e.GVR == f1WidgetsGVR {
			return true
		}
	}
	return false
}

// TestUAFCell_RA_DirtiedByListedObjectChange — cases 1+2 and the case-5 negative.
//
// (1) the UAF RA cell is resident (UAF-capped); (2) an update of a field the
// RA's jq reads, on an object it lists and the user may see, enqueues the
// RESOLVED cell and the refresh leaves the new data in it; (5) an update of an
// unrelated GVR does not enqueue it (the refresher is proven live in the same
// run by the positive arm before and after).
func TestUAFCell_RA_DirtiedByListedObjectChange(t *testing.T) {
	f := newUAFCellFixture(t)

	// The resolved key must hold an edge on the listed GVR: the stage recorded
	// it under the L1 key, not only under the stage's contentKey.
	if !uafCellEdgeOnWidgets(cache.Deps().EdgesUnder(f.key)) {
		t.Fatalf("the resolved UAF cell %s holds no edge on %v — edges: %v", f.key, f1WidgetsGVR, cache.Deps().EdgesUnder(f.key))
	}

	// (2) a real update of a jq-read field of a listed, visible object.
	before := f.refreshes.Load()
	uafCellMutate(t, f.dyn, f1WidgetsGVR, "Widget", "team-a", "widget-a", "v2")
	got, ok := f.waitRows(`"label":"v2"`)
	if !ok {
		t.Fatalf("RESOLVED UAF RA CELL NOT REFRESHED: after a listed object's jq-read field changed, the cell still holds %s "+
			"(refreshes enqueued=%d)", got, f.refreshes.Load()-before)
	}
	if strings.Contains(got, "widget-b") {
		t.Fatalf("the refreshed UAF cell leaked a namespace the user may not see: %s", got)
	}

	// (5) negative control: an unrelated GVR's change must not enqueue the cell.
	settle := f.refreshes.Load()
	uafCellMutate(t, f.dyn, g375Gadgets, "Gadget", "team-a", "gadget-a", "v2")
	time.Sleep(500 * time.Millisecond)
	if n := f.refreshes.Load() - settle; n != 0 {
		t.Fatalf("an UNRELATED object change enqueued the UAF cell %d time(s)", n)
	}

	// The instrument is still alive after the negative: a second positive change lands.
	uafCellMutate(t, f.dyn, f1WidgetsGVR, "Widget", "team-a", "widget-a", "v3")
	if got, ok := f.waitRows(`"label":"v3"`); !ok {
		t.Fatalf("refresher no longer converging after the negative arm: %s", got)
	}
}
