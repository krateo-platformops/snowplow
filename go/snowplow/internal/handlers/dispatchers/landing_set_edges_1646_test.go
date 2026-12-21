package dispatchers

// landing_set_edges_1646_test.go — #1646: the declared edges the landing set
// reads. The REAL deep-page drain records them (through the same helper as
// descendChildren, which skips an unresolved template token), a one-cycle in the
// declared graph terminates, and a forgotten widget's edges and nav fact go with it.

import (
	"context"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func e1646Path(name string) string {
	return "/call?resource=panels&apiVersion=widgets.templates.krateo.io%2Fv1beta1&name=" + name + "&namespace=krateo-system"
}

func e1646Children(t *testing.T, h *navWidgetHarvester, widget string) map[string]bool {
	t.Helper()
	got := map[string]bool{}
	for _, c := range l1646Unit(t, h, widget).Children {
		got[c.Name] = true
	}
	return got
}

// The deep-page drain records the declared edge for every recursed child it
// meets (one already walked included), skips a templated name and a non-GET.
func TestE1646_TheDeepPageDrainRecordsItsDeclaredEdges_AndSkipsAnUnresolvedToken(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("WIDGET_CONTENT_L1_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)

	paginationTestMu.Lock()
	defer paginationTestMu.Unlock()
	drainAllCustomerInFlight()
	oldCap := phase1MaxApiRefPagesForTest
	phase1MaxApiRefPagesForTest = 2 // drain page 2 only
	t.Cleanup(func() { phase1MaxApiRefPagesForTest = oldCap })

	const ns, name = "krateo-system", "compositions-page-datagrid"
	prevFetch, prevResolve := paginationFetchPageFn, paginationResolvePageFn
	t.Cleanup(func() { paginationFetchPageFn, paginationResolvePageFn = prevFetch, prevResolve })
	paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return fetchOKResult(ns, name)
	}
	var resolved bool
	paginationResolvePageFn = func(context.Context, widgets.ResolveOptions) (*unstructured.Unstructured, error) {
		resolved = true
		e := nonRBACSensitivePageEnvelope(ns, name, 2, false)
		status := e.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)
		status["items"] = []any{
			map[string]any{"id": "a", "path": e1646Path("row-1"), "verb": "GET", "allowed": true},
			map[string]any{"id": "b", "path": e1646Path("row-2"), "verb": "GET", "allowed": true},
			map[string]any{"id": "c", "path": e1646Path("{name}-templated"), "verb": "GET", "allowed": true},
			map[string]any{"id": "d", "path": e1646Path("a-write"), "verb": "POST", "allowed": true},
		}
		return e, nil
	}

	gvr := drainPageCellGVR()
	h := newNavWidgetHarvester()
	in := newUnstructuredWidget(ns, name)
	harvestLive(h, in.DeepCopy(), gvr, unpaginatedPrewarm)
	w := newPhase1Walker(nil, ns, withNavWidgetHarvester(h))
	// row-1 was walked on page 1: the drain still records its declared edge.
	seen, _ := objects.ParseCallPathToObjectRef(e1646Path("row-1"))
	w.visited[navWidgetEndpointKey(seen)] = struct{}{}

	iterateApiRefPages(context.Background(), w, in, gvr, fakePage1Driven(), 1, newPrewarmPagination(5, 1), nil, ns)
	if !resolved {
		t.Fatal("PRECONDITION: the drain never reached the page resolve")
	}
	got := e1646Children(t, h, name)
	if !got["row-1"] || !got["row-2"] || len(got) != 2 {
		t.Fatalf("E1 RED: the drain's declared edges = %v, want row-1 (already walked) and row-2; not the templated name, not the POST", got)
	}
}

// descendChildren and the drain share the helper: a templated child is skipped
// in the page-1 loop too.
func TestE1646_DescendChildrenSkipsAnUnresolvedToken_NoEdge(t *testing.T) {
	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(h))
	root := l1646Widget("the-root")
	harvestLive(h, root.DeepCopy(), h1WidgetGVR, unpaginatedPrewarm)
	_ = w.descendChildren(context.Background(), h1WidgetGVR, root, 0, []navChildRef{
		{ID: "a", Path: e1646Path("fine"), Verb: "GET"},
		{ID: "b", Path: e1646Path("{name}-composition-tablist"), Verb: "GET"},
	}, nil, unpaginatedPrewarm, true)
	got := e1646Children(t, h, "the-root")
	if !got["fine"] || len(got) != 1 {
		t.Fatalf("edges = %v, want only the resolved child", got)
	}
}

func TestE1646_DeclareChildIsTheOneHelper(t *testing.T) {
	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(h))
	parent := l1646Widget("p")
	harvestLive(h, parent.DeepCopy(), h1WidgetGVR, unpaginatedPrewarm)
	ok, _ := objects.ParseCallPathToObjectRef(e1646Path("kid"))
	bad, _ := objects.ParseCallPathToObjectRef(e1646Path("{x}"))
	if !w.declareChild(h1WidgetGVR, parent, ok) || w.declareChild(h1WidgetGVR, parent, bad) {
		t.Fatal("declareChild: true for a resolved ref, false for one with an unresolved token")
	}
	if got := e1646Children(t, h, "p"); !got["kid"] || len(got) != 1 {
		t.Fatalf("edges = %v", got)
	}
}

// ── a one-cycle in the declared graph ────────────────────────────────────────

func TestC1646_ACycleInTheDeclaredGraph_Terminates_EachUnitOnce(t *testing.T) {
	h := newNavWidgetHarvester()
	for _, n := range []string{"a", "b", "c"} {
		harvestLive(h, l1646Widget(n), h1WidgetGVR, unpaginatedPrewarm)
		h.noteNavDeclared(h1WidgetGVR, h1NS, n, map[string]any{}) // resolved, no nav
	}
	edge := func(p, c string) {
		h.noteEdge(h1WidgetGVR, h1NS, p, navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: c})
	}
	edge("a", "b")
	edge("b", "a") // the cycle a -> b -> a
	edge("b", "c")
	edge("c", "c") // and a self-loop
	tree := newLandingTree(h.snapshot())
	got, unknown := tree.subtree(navWidgetCoordKey(h1WidgetGVR, h1NS, "a"))
	if unknown {
		t.Fatal("every widget was resolved")
	}
	l1646Same(t, l1646Names(got), []string{"a", "b", "c"})
}

func TestC1646_ACycleBackToTheRootStillTerminates_InTheShell(t *testing.T) {
	h := l1646Declared(l1646Id)
	// a page declares the root as a child: ishell -> ... -> pa -> ishell
	h.noteEdge(h1WidgetGVR, h1NS, "pa", navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: "ishell"})
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return l1646StdMenu(), nil })
	units, home, _ := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if !home {
		t.Fatal("home page")
	}
	seen := map[string]int{}
	for _, u := range units {
		seen[l1646Name(u)]++
	}
	for n, c := range seen {
		if c != 1 {
			t.Fatalf("%s appears %d times in the landing set", n, c)
		}
	}
}

// ── forget ───────────────────────────────────────────────────────────────────

func TestF1646_AForgottenWidgetsEdgesAndNavFactGoWithIt(t *testing.T) {
	h := newNavWidgetHarvester()
	w := l1646Widget("gone")
	harvestLive(h, w.DeepCopy(), h1WidgetGVR, unpaginatedPrewarm)
	h.noteEdge(h1WidgetGVR, h1NS, "gone", navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: "kid"})
	h.noteNavDeclared(h1WidgetGVR, h1NS, "gone", l1646ResolvedMenu([]any{l1646Item("/a", "ra", nil, nil)}, nil))
	if e := l1646Unit(t, h, "gone"); !e.NavKnown || !e.DeclaresNav || len(e.Children) != 1 {
		t.Fatalf("PRECONDITION: known, declares nav, one edge; got %+v", e)
	}
	if h.forgetCoordinate(h1WidgetGVR, h1NS, "gone") == 0 {
		t.Fatal("PRECONDITION: the forget dropped the entry")
	}
	// Re-harvested after the forget: it must not inherit what the gone one declared.
	harvestLive(h, w.DeepCopy(), h1WidgetGVR, unpaginatedPrewarm)
	e := l1646Unit(t, h, "gone")
	if e.NavKnown || e.DeclaresNav || len(e.Children) != 0 {
		t.Fatalf("F RED: a re-harvested widget kept stale values: known=%v declares=%v children=%v", e.NavKnown, e.DeclaresNav, e.Children)
	}
}
