package apiref

// full_list_page_dependencies_test.go — a widget served a page cut from a full list
// depends on what that list was read from, whether or not the list itself is stored.
//
// The real watcher, RBAC, store and tracker (edge3NewWatcher), and a stub RESTAction
// that records what it reads under its context's key, as the resolver does. The shape is
// known to be sliceable and the full list is not stored: the repopulate branch.
//
//	D1  the full list's write is refused, because its cell was stored and removed
//	    again while it was resolved. The page is stored in its widget, an object of
//	    the list changes, and the page shows the change. RED ON MAIN: nothing
//	    refreshes the widget, and since #1724 it has no time limit.
//	D2  every way out of that branch that serves a page leaves the widget the
//	    dependency, also where the widget is not stored today: that is the widget's
//	    own decision, taken elsewhere. RED ON MAIN but for "stored".
//	D3  a resolve memo that shares the page of D1 with a sibling widget shares the
//	    dependency too. RED ON MAIN.
//
// Mutations: take the dependencies from the full list's key instead of the capture →
// D1, D3 RED; replay them only after a stored write → D1, D2, D3 RED.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

type fullListPage struct {
	t       *testing.T
	dyn     *dynamicfake.FakeDynamicClient
	base    context.Context
	name    string
	raKey   string
	marker  string
	resolve func(context.Context, int, int) (map[string]any, error)
}

func newFullListPage(t *testing.T, name string) *fullListPage {
	t.Helper()
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	f := &fullListPage{t: t, name: name, marker: "OLD"}
	f.dyn = edge3NewWatcher(t, f6BuildFixture()...)
	cache.Deps().SetStore(cache.ResolvedCache())
	f.base = f6CtxWithUser(t, "admin", []string{"system:masters"})
	_, key, ok := seedFullListRAKey(f.base, gvr(), edge3BackingNS, name, nil)
	if !ok {
		t.Fatal("PRECONDITION: the requester derives no key for the full list")
	}
	f.raKey = key
	cache.RecordSliceability(key, seedFullListShape(gvr(), edge3BackingNS, name, ra(raSliceJQ)), true)
	f.resolve = edge3StubResolveRA(t, &f.marker, edge3BackingGVR())
	return f
}

// serve serves page 1 to widget; during runs once the full list is resolved and before
// its write is decided.
func (f *fullListPage) serve(widget string, during func(ctx context.Context)) map[string]any {
	f.t.Helper()
	before := cache.RAFullListServeSnapshot()
	got, ok, err := raFullListServe(cache.WithL1KeyContext(f.base, widget), gvr(), edge3BackingNS, f.name, ra(raSliceJQ), 5, 1, nil,
		func(ctx context.Context, perPage, page int) (map[string]any, error) {
			if perPage != 0 || page != 0 {
				f.t.Error("PRECONDITION: the page was resolved on its own: this is not the repopulate branch")
			}
			full, err := f.resolve(ctx, perPage, page)
			during(ctx)
			return full, err
		})
	if err != nil || !ok || !f6ContainsMarker(f.t, got, f.marker) {
		f.t.Fatalf("PRECONDITION: no page was served: ok=%v err=%v page=%v", ok, err, got)
	}
	after := cache.RAFullListServeSnapshot()
	if after.Hit != before.Hit || after.VerifiedSlice != before.VerifiedSlice {
		f.t.Fatalf("PRECONDITION: this is not the repopulate branch: %+v -> %+v", before, after)
	}
	return got
}

// refuse stores the full list's cell and removes it again, so the write of the resolve
// in flight is refused. Its dependencies go with the cell.
func (f *fullListPage) refuse(context.Context) {
	store := cache.ResolvedCache()
	store.PutResolved(fixtureStoreVerdict, f.raKey, &cache.ResolvedEntry{RawJSON: []byte(`{"other":"request"}`)})
	store.DeleteForTest(f.raKey)
}

func (f *fullListPage) wantDependency(widget, red string) {
	f.t.Helper()
	if edges := cache.Deps().EdgesUnder(widget); !edge3EdgesContainBacking(edges, edge3BackingGVR()) {
		f.t.Errorf("RED: %s: the widget was served a page of the list and depends on %v: nothing refreshes it when an object of the list changes", red, edges)
	}
}

func TestFullListPage_D1_TheListsWriteIsRefused(t *testing.T) {
	f := newFullListPage(t, "full-list-d1")
	const widget = "L1_full_list_d1"
	refused := cache.ResolvedCache().Stats().PutRefusedGenerationMovedTotal
	page := f.serve(widget, f.refuse)
	if got := cache.ResolvedCache().Stats().PutRefusedGenerationMovedTotal - refused; got != 1 || cache.ResolvedCache().Has(f.raKey) {
		t.Fatalf("PRECONDITION: the full list's write was not refused (refused %d, stored %v)", got, cache.ResolvedCache().Has(f.raKey))
	}
	if !cache.ResolvedCache().PutResolved(fixtureStoreVerdict, widget, &cache.ResolvedEntry{RawJSON: edge3MustJSON(t, page), Inputs: edge3WidgetInputs("d1")}) {
		t.Fatal("PRECONDITION: the widget is stored")
	}
	f.wantDependency(widget, "the list's write was refused")
	edge3MutateAndAssertConverge(t, f.base, gvr(), edge3BackingGVR(), f.name, &f.marker, f.resolve,
		[]edge3Widget{{widget, cache.WithL1KeyContext(f.base, widget), 1, "d1"}})
}

func TestFullListPage_D2_EveryWayOutThatServesAPage(t *testing.T) {
	for i, c := range []struct {
		name   string
		stored bool
		during func(f *fullListPage, ctx context.Context)
	}{
		{"stored", true, func(*fullListPage, context.Context) {}},
		{"write refused", false, func(f *fullListPage, ctx context.Context) { f.refuse(ctx) }},
		{"a stage failed", false, func(_ *fullListPage, ctx context.Context) { cache.StageErrorSinkFromContext(ctx).Bump("s", "failed") }},
		{"an external endpoint", false, func(_ *fullListPage, ctx context.Context) { cache.ExternalTouchedSinkFromContext(ctx).Bump() }},
		{"a Secret was read", false, func(_ *fullListPage, ctx context.Context) { cache.SensitiveTouchedSinkFromContext(ctx).Bump() }},
		{"the requester's rights moved", false, func(f *fullListPage, _ context.Context) { f.grant() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFullListPage(t, fmt.Sprintf("full-list-d2-%d", i))
			f.base, _ = cache.WithSensitiveTouchedSink(f.base)
			widget := fmt.Sprintf("L1_full_list_d2_%d", i)
			f.serve(widget, func(ctx context.Context) { c.during(f, ctx) })
			if got := cache.ResolvedCache().Has(f.raKey); got != c.stored {
				t.Fatalf("PRECONDITION: the full list is stored: %v, want %v", got, c.stored)
			}
			f.wantDependency(widget, c.name)
		})
	}
}

// grant binds another role to the requester, which moves their class and with it the
// full list's key.
func (f *fullListPage) grant() {
	f.t.Helper()
	crb := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding",
		"metadata": map[string]any{"name": f.name, "uid": "uid-" + f.name},
		"subjects": []any{map[string]any{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": "admin"}},
		"roleRef":  map[string]any{"kind": "ClusterRole", "apiGroup": "rbac.authorization.k8s.io", "name": "widgets-reader"},
	}}
	if _, err := f.dyn.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}).
		Create(context.Background(), crb, metav1.CreateOptions{}); err != nil {
		f.t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, key, _ := seedFullListRAKey(f.base, gvr(), edge3BackingNS, f.name, nil); key != f.raKey {
			return
		}
		if time.Now().After(end) {
			f.t.Fatal("PRECONDITION: the grant did not move the requester's key")
		}
	}
}

func TestFullListPage_D3_TheMemoSharesTheDependency(t *testing.T) {
	f := newFullListPage(t, "full-list-d3")
	const widget = "L1_full_list_d3"
	// What apiref.Resolve does around the resolve whose result its memo shares.
	capture := cache.Deps().BeginCapture(widget)
	f.serve(widget, f.refuse)
	if deps := cache.Deps().EndCapture(widget, capture); !edge3EdgesContainBacking(deps, edge3BackingGVR()) {
		t.Errorf("RED: the memo shares a page of the list with every sibling widget, with the dependencies %v", deps)
	}
}
