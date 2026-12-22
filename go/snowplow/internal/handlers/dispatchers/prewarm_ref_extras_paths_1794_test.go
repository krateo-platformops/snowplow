package dispatchers

// prewarm_ref_extras_paths_1794_test.go — #1794 on top of #1793, #1646 and #1718:
// every path that builds, claims, refreshes or serves the cell of a child whose
// ref carries extras uses ONE key and ONE resolve input for it.
//
//	P1  a refresh of a SEEDED per-value cell renders that value (the walk's cell:
//	    TestPrewarm1792_W6);
//	P2  a refresh of a page the deep-page DRAIN stored renders that value;
//	P3  the request part of a warmed cell's inputs is the ref's extras alone, not
//	    the widget's inline extras, though the key folds both;
//	P4  a /call?extras= is served the walk's cell without a resolve, and a
//	    /refreshes subscription with the same extras arms the seeded cell's key;
//	P8  two refs to one RESTACTION with different extras are two cells, each equal
//	    to its own refresh (a RESTAction declares nothing: its key folds them all).
//
// The first-login lane (P5-P7): prewarm_ref_extras_lane_1794_test.go.
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// p1794Inline declares currency and region and has an inline region: its key folds
// the inline region, and its title shows only what a REQUEST carried, so a resolve
// handed the whole key material shows reg=inline.
const p1794Inline = "p1794-inline"

func p1794InlineTile() *unstructured.Unstructured {
	w := e1792Panel(p1794Inline, []any{"currency", "region"})
	w.Object["spec"].(map[string]any)["resourcesRefsTemplateExtras"] = map[string]any{"region": "inline"}
	return w
}

func p1794Setup(t *testing.T) *e1792Fixture {
	t.Helper()
	return e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("t-eur", e1792Tile, r1794Cur("EUR")),
			e1792Ref("t-usd", e1792Tile, r1794Cur("USD")),
			e1792Ref("i-eur", p1794Inline, r1794Cur("EUR")),
			e1792Ref("i-usd", p1794Inline, r1794Cur("USD")),
		),
		e1792Panel(e1792Tile, []any{"currency"}),
		p1794InlineTile(),
		e1792EchoRA(),
	})
}

// p1794WidgetsKey is the per-user key the dispatcher mints for name's
// /call?extras= under ctx.
func (f *e1792Fixture) p1794WidgetsKey(t *testing.T, ctx context.Context, name string, extras map[string]any) string {
	t.Helper()
	key, _, _ := dispatchCacheLookupKey(ctx, "widgets", h643WidgetGVR.Group, h643WidgetGVR.Version, h643WidgetGVR.Resource,
		h643NS, name, -1, -1, effectiveKeyExtras(ctx, f.cr(t, name).Object, extras))
	if key == "" {
		t.Fatal("PRECONDITION: the dispatcher mints a widgets key")
	}
	return key
}

// p1794AssertRefresh re-resolves the cell as the refresher does and wants the
// cell's own body, showing title.
func p1794AssertRefresh(t *testing.T, ctx context.Context, f *e1792Fixture, name, title string, cell *cache.ResolvedEntry) {
	t.Helper()
	if cell == nil || cell.Inputs == nil {
		t.Fatalf("PRECONDITION: a stored cell of %s with inputs", name)
	}
	if got := s966Title(t, cell.RawJSON); got != title {
		t.Fatalf("PRECONDITION: the cell of %s holds %q, want %q", name, got, title)
	}
	re, err := resolveWidgetForRefresh(cache.WithInternalRESTConfig(ctx, f.env.deps.saRC),
		objects.Result{GVR: h643WidgetGVR, Unstructured: f.cr(t, name)}, *cell.Inputs, f.env.deps.authnNS)
	if err != nil {
		t.Fatalf("refresh of %s: %v", name, err)
	}
	if got := s966Title(t, re); got != title {
		t.Fatalf("#1794 RED: a refresh of the %s cell keyed for %q renders %q: the refresh resolves with other extras than the key encodes", name, title, got)
	}
	if !bytes.Equal(re, cell.RawJSON) {
		t.Fatalf("#1794 RED: a refresh of the %s cell is not the cell\n refreshed: %s\n cell:      %s",
			name, psTrunc(string(re), 400), psTrunc(string(cell.RawJSON), 400))
	}
}

func p1794Seed(t *testing.T, f *e1792Fixture, ctx context.Context) (seeded int) {
	t.Helper()
	for _, e := range f.env.deps.navHarv.snapshot() {
		if len(e.Extras) == 0 {
			continue
		}
		if err := seedOneWidget(ctx, e, f.env.deps.authnNS, seedModeBoot); err != nil {
			t.Fatalf("seedOneWidget(%s %v): %v", e.Name, e.Extras, err)
		}
		seeded++
	}
	return seeded
}

// P1, P3.
func TestPaths1794_P1_ARefreshOfASeededCellRendersItsOwnValue(t *testing.T) {
	f := p1794Setup(t)
	cohort := h643CohortCtx(f.env)
	if n := p1794Seed(t, f, cohort); n != 4 {
		t.Fatalf("PRECONDITION: %d extras-bearing seed entries, want 4", n)
	}
	for _, name := range []string{e1792Tile, p1794Inline} {
		for _, cur := range []string{"EUR", "USD"} {
			cell, ok := cache.ResolvedCache().GetNoTouch(f.p1794WidgetsKey(t, cohort, name, r1794Cur(cur)))
			if !ok {
				t.Fatalf("PRECONDITION: no seeded cell of %s for %s", name, cur)
			}
			p1794AssertRefresh(t, cohort, f, name, "cur="+cur+"|reg=none", cell)
		}
	}
}

// P3: also for the walk's identity-free cells.
func TestPaths1794_P3_TheInputsSeparateTheRefsExtrasFromTheInlineOnes(t *testing.T) {
	f := p1794Setup(t)
	cohort := h643CohortCtx(f.env)
	p1794Seed(t, f, cohort)
	for _, cur := range []string{"EUR", "USD"} {
		walked, ok := f.contentCell(t, p1794Inline, r1794Cur(cur))
		if !ok {
			t.Fatalf("PRECONDITION: no walked cell of %s for %s", p1794Inline, cur)
		}
		seeded, ok := cache.ResolvedCache().GetNoTouch(f.p1794WidgetsKey(t, cohort, p1794Inline, r1794Cur(cur)))
		if !ok {
			t.Fatalf("PRECONDITION: no seeded cell of %s for %s", p1794Inline, cur)
		}
		for path, cell := range map[string]*cache.ResolvedEntry{"walk": walked, "seed": seeded} {
			if want := map[string]any{"currency": cur, "region": "inline"}; !reflect.DeepEqual(cell.Inputs.Extras, want) {
				t.Fatalf("PRECONDITION (%s): the key folds %v, want %v", path, cell.Inputs.Extras, want)
			}
			if want := r1794Cur(cur); !reflect.DeepEqual(cell.Inputs.RequestExtras, want) {
				t.Fatalf("#1794 RED (%s): the request part of the inputs is %v, want %v", path, cell.Inputs.RequestExtras, want)
			}
		}
		p1794AssertRefresh(t, s966SACtx(f.env), f, p1794Inline, "cur="+cur+"|reg=none", walked)
	}
}

// P2. The page resolve is the real one: the seams are only set because the drain
// env clears them.
func TestPaths1794_P2_ARefreshOfADrainedPageRendersItsOwnValue(t *testing.T) {
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil),
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	r1794DrainEnv(t)
	phase1MaxApiRefPagesForTest = 2
	paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{Unstructured: f.cr(t, e1792Tile), GVR: h643WidgetGVR}
	}
	paginationResolvePageFn = widgets.Resolve
	saCtx := s966SACtx(f.env)
	iterateApiRefPages(saCtx, newPhase1Walker(f.env.deps.saRC, h643NS), f.cr(t, e1792Tile), h643WidgetGVR,
		fakePage1Driven(), 1, newPrewarmPagination(5, 1), r1794Cur("EUR"), f.env.deps.authnNS)

	key, _, _ := dispatchWidgetContentKey(saCtx, h643WidgetGVR.Group, h643WidgetGVR.Version, h643WidgetGVR.Resource,
		h643NS, e1792Tile, 5, 2, effectiveKeyExtras(saCtx, f.cr(t, e1792Tile).Object, r1794Cur("EUR")))
	cell, ok := cache.ResolvedCache().GetNoTouch(key)
	if !ok {
		t.Fatal("PRECONDITION: the drain stored page 2 under the key the reader's /call?extras=&page=2 mints")
	}
	p1794AssertRefresh(t, saCtx, f, e1792Tile, "cur=EUR|reg=none", cell)
}

// P4.
func TestPaths1794_P4_ACallIsServedTheWalksCell_AndASubscriptionArmsTheSeededOne(t *testing.T) {
	f := p1794Setup(t)
	cohort := h643CohortCtx(f.env)
	p1794Seed(t, f, cohort)

	t.Cleanup(setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true }))
	resolves := 0
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		resolves++
		return widgets.Resolve(ctx, o)
	}))
	for _, name := range []string{e1792Tile, p1794Inline} {
		for _, cur := range []string{"EUR", "USD"} {
			// unknown is an extra the page sends and the widget does not declare.
			extras := map[string]any{"currency": cur, "unknown": "x"}
			restore := setFetchObjectForTest(func(*http.Request) objects.Result {
				return objects.Result{GVR: h643WidgetGVR, Unstructured: f.cr(t, name)}
			})
			b, _ := json.Marshal(extras)
			rec := httptest.NewRecorder()
			(&widgetsHandler{authnNS: f.env.deps.authnNS, saRC: f.env.deps.saRC}).ServeHTTP(rec,
				httptest.NewRequest("GET", "/call?extras="+url.QueryEscape(string(b)), nil).WithContext(cohort))
			restore()
			if rec.Code != 200 {
				t.Fatalf("/call of %s: %d %s", name, rec.Code, psTrunc(rec.Body.String(), 300))
			}
			if got, want := s966Title(t, rec.Body.Bytes()), "cur="+cur+"|reg=none"; got != want {
				t.Fatalf("#1794 RED: /call?extras of %s is answered %q, want %q", name, got, want)
			}
			if resolves != 0 {
				t.Fatalf("#1794 RED: /call?extras of %s (%s) resolved: the warmed cell is not the one it reads", name, cur)
			}

			coords := SubscriptionCoordinates{Class: "widgets", Group: h643WidgetGVR.Group, Version: h643WidgetGVR.Version,
				Resource: h643WidgetGVR.Resource, Namespace: h643NS, Name: name, Extras: extras}
			armed, inputs, ok := deriveSubscription(cohort, coords)
			if !ok {
				t.Fatalf("PRECONDITION: the subscription for %s arms", name)
			}
			cell, ok := cache.ResolvedCache().GetNoTouch(armed)
			if !ok {
				t.Fatalf("#1794 RED: the subscription for %s (%s) arms a key the seed did not store under", name, cur)
			}
			if !reflect.DeepEqual(cell.Inputs.RequestExtras, inputs.RequestExtras) {
				t.Fatalf("#1794 RED: seed and subscription disagree on the request part: %v vs %v", cell.Inputs.RequestExtras, inputs.RequestExtras)
			}
		}
	}
}

// ── a RESTAction target ──────────────────────────────────────────────────────

// P8.
func TestPaths1794_P8_TwoRefsToOneRESTActionAreTwoCells_EachEqualToItsRefresh(t *testing.T) {
	f := p1794Setup(t)
	cohort := h643CohortCtx(f.env)
	ref, ok := objects.ParseCallPathToObjectRef(e1792EchoPath)
	if !ok {
		t.Fatal("setup: the RESTAction path does not parse")
	}
	fetch := func() objects.Result { return objects.Get(s966SACtx(f.env), ref) }
	if got := fetch(); got.Err != nil || got.Unstructured == nil {
		t.Fatalf("PRECONDITION: the RESTAction is served: %v", got.Err)
	}
	t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result { return fetch() }))
	t.Cleanup(setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true }))

	// The parent answers each ref's extras beside its path: what a reader sends.
	raRef := func(id, cur string) map[string]any {
		return map[string]any{"id": id, "apiVersion": ref.APIVersion, "resource": ref.Resource,
			"name": ref.Name, "namespace": ref.Namespace, "verb": "GET", "extras": map[string]any{"currency": cur, "region": "eu"}}
	}
	res, err := widgets.Resolve(s966SACtx(f.env), widgets.ResolveOptions{
		In: e1792Panel(e1792Root, nil, raRef("a", "EUR"), raRef("b", "USD")),
		RC: f.env.deps.saRC, AuthnNS: f.env.deps.authnNS, PerPage: -1, Page: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	children := extractResourcesRefsItems(res.Object)
	if len(children) != 2 {
		t.Fatalf("PRECONDITION: %d resolved refs, want 2", len(children))
	}
	for _, c := range children {
		if c.Path == "" || c.Failed {
			t.Fatalf("PRECONDITION: a ref did not resolve: %+v", res.Object["status"])
		}
	}
	keys := map[string]bool{}
	for i, cur := range []string{"EUR", "USD"} {
		b, _ := json.Marshal(children[i].Extras)
		rec := httptest.NewRecorder()
		(&restActionHandler{authnNS: f.env.deps.authnNS, saRC: &rest.Config{Host: f.env.deps.saRC.Host}}).ServeHTTP(rec,
			httptest.NewRequest("GET", children[i].Path+"&extras="+url.QueryEscape(string(b)), nil).
				WithContext(cache.WithInternalRESTConfig(cohort, f.env.deps.saRC)))
		if rec.Code != 200 {
			t.Fatalf("/call for %s: %d %s", cur, rec.Code, psTrunc(rec.Body.String(), 300))
		}
		key, _, _ := dispatchCacheLookupKey(cohort, "restactions", restActionGVR.Group, restActionGVR.Version, restActionGVR.Resource,
			ref.Namespace, ref.Name, -1, -1, children[i].Extras)
		cell, ok := cache.ResolvedCache().GetNoTouch(key)
		if !ok {
			t.Fatalf("#1794 RED: no RESTAction cell under the key of the ref's extras (%s)", cur)
		}
		keys[key] = true
		var body map[string]any
		if err := json.Unmarshal(cell.RawJSON, &body); err != nil {
			t.Fatal(err)
		}
		if got, want := renderedTitle1792(t, body), "cur="+cur+"|reg=eu"; got != want {
			t.Fatalf("#1794 RED: the RESTAction cell for %s shows %q, want %q", cur, got, want)
		}
		re, err := resolveRestActionForRefresh(cache.WithInternalRESTConfig(cohort, f.env.deps.saRC), fetch(), *cell.Inputs, f.env.deps.authnNS)
		if err != nil {
			t.Fatalf("refresh for %s: %v", cur, err)
		}
		if !bytes.Equal(re, cell.RawJSON) {
			t.Fatalf("#1794 RED: a refresh of the RESTAction cell for %s is not the cell\n refreshed: %s\n cell:      %s",
				cur, psTrunc(string(re), 400), psTrunc(string(cell.RawJSON), 400))
		}
	}
	if len(keys) != 2 {
		t.Fatal("#1794 RED: two refs with different extras share one RESTAction cell")
	}
}
