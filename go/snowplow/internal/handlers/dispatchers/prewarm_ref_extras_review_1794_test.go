package dispatchers

// prewarm_ref_extras_review_1794_test.go — the review rulings on #1794 (#1792).
//
//	R1  the deep-page drain stops when the widget it re-fetches no longer
//	    declares the extras its job carries (no page stored under a key that
//	    leaves them out);
//	R2  no extras VALUE reaches a log line on the walk, seed or drain paths;
//	R3  an extras value that disappears from the parent's data is pruned from
//	    the seed set after the next successful walk of that parent, and a
//	    failed walk prunes nothing;
//	R4  the extras a node was walked with reach its children only through their
//	    refs, as the reader sends them;
//	R5  the seed's full-list pre-resolve carries the extras its gate checked;
//	R6  a child is walked with the subset of the extras it declares: one walk
//	    per distinct subset, and units_planned counted after that dedupe.
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const r1794Sentinel = "zz-sentinel-1794"

func r1794Cur(c string) map[string]any { return map[string]any{"currency": c} }

// r1794Currencies is the sorted currency values of the seed entries of `name`.
func r1794Currencies(f *e1792Fixture, name string) []string {
	var got []string
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == name {
			c, _ := e.Extras["currency"].(string)
			got = append(got, c)
		}
	}
	sort.Strings(got)
	return got
}

// r1794Rewalk runs the real root walk again over the same harvester.
func r1794Rewalk(t *testing.T, f *e1792Fixture) {
	t.Helper()
	roots, err := f.env.deps.lister(context.Background())
	if err != nil || len(roots) != 1 {
		t.Fatalf("lister: %v (%d roots)", err, len(roots))
	}
	if err := resolveNavigationRoot(context.Background(), roots[0].Root, roots[0].GVR, f.env.deps.saEP, f.env.deps.saRC,
		f.env.deps.authnNS, f.env.deps.harvester, f.env.deps.navHarv, nil); err != nil {
		t.Fatalf("phase1 root walk: %v", err)
	}
}

// r1794DrainEnv prepares the package state iterateApiRefPages needs, and
// returns a cleanup-registered seam pair.
func r1794DrainEnv(t *testing.T) {
	t.Helper()
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("WIDGET_CONTENT_L1_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	paginationTestMu.Lock()
	t.Cleanup(paginationTestMu.Unlock)
	drainAllCustomerInFlight()
	oldCap := phase1MaxApiRefPagesForTest
	phase1MaxApiRefPagesForTest = 2 // page 2 only, then halt
	t.Cleanup(func() { phase1MaxApiRefPagesForTest = oldCap })
	prevFetch, prevResolve := paginationFetchPageFn, paginationResolvePageFn
	t.Cleanup(func() { paginationFetchPageFn, paginationResolvePageFn = prevFetch, prevResolve })
}

// R1 — the widget is edited between collection and drain.
func TestReview1794_R1_TheDrainStopsWhenTheWidgetNoLongerDeclaresItsExtras(t *testing.T) {
	const ns, name = "krateo-system", "r1794-grid"
	gvr := drainPageCellGVR()
	extras := r1794Cur("EUR")

	r1794DrainEnv(t) // once: it takes the package pagination lock
	run := func(keyExtras []any) (calls int, gotExtras map[string]any, l1Key string) {
		cache.ResetResolvedCacheForTest()
		paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
			w := newUnstructuredWidget(ns, name)
			if keyExtras != nil {
				w.Object["spec"] = map[string]any{"keyExtras": keyExtras}
			}
			return objects.Result{Unstructured: w}
		}
		paginationResolvePageFn = func(ctx context.Context, o widgets.ResolveOptions) (*unstructured.Unstructured, error) {
			calls++
			gotExtras = o.Extras
			l1Key = cache.L1KeyFromContext(ctx)
			return nonRBACSensitivePageEnvelope(ns, name, 2, false), nil
		}
		iterateApiRefPages(context.Background(), newPhase1Walker(nil, "krateo-system"),
			newUnstructuredWidget(ns, name), gvr, fakePage1Driven(), 1, newPrewarmPagination(5, 1), extras, "krateo-system")
		return
	}

	// Control: still declared — the page is resolved with the extras and stored
	// under the key that folds them.
	calls, got, l1Key := run([]any{"currency"})
	if calls != 1 || got["currency"] != "EUR" {
		t.Fatalf("control: the declared widget's page was resolved %d times with extras %v, want once with currency=EUR", calls, got)
	}
	declared := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"keyExtras": []any{"currency"}}}}
	want, _ := widgetContentL1Key(gvr, ns, name, 5, 2, effectiveKeyExtras(context.Background(), declared.Object, extras))
	if l1Key != want {
		t.Fatalf("control: the page cell key leaves out the extras it was resolved with")
	}

	// The widget was edited: it no longer declares them. The job stops.
	calls, got, _ = run(nil)
	if calls != 0 {
		t.Fatalf("#1794 R1 RED: the drain resolved a page %d time(s) with extras %v for a widget that no longer declares them; "+
			"it is stored under a key that leaves them out", calls, got)
	}
}

// R2 — values never reach a log line.
type r1794LogBuf struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *r1794LogBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}
func (b *r1794LogBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestReview1794_R2_NoExtrasValueReachesALogLine(t *testing.T) {
	var buf r1794LogBuf
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	sent := r1794Cur(r1794Sentinel)
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("tile-s", e1792Tile, sent),
			e1792Ref("gone-s", "r1794-missing", sent), // the child fetch fails: the WARN line
		),
		e1792Panel(e1792Tile, []any{"currency"}),
	})

	// The seed path: the real seed primitive for the entry harvested with the sentinel.
	cohort := h643CohortCtx(f.env)
	seeded := false
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == e1792Tile && e.Extras["currency"] == r1794Sentinel {
			seeded = true
			if err := seedOneWidget(cohort, e, f.env.deps.authnNS, seedModeBoot); err != nil {
				t.Fatalf("seedOneWidget: %v", err)
			}
		}
	}
	if !seeded {
		t.Fatal("PRECONDITION: no seed entry carries the sentinel extras")
	}

	// The drain path: a job whose widget no longer declares the extras (logs),
	// then one that does.
	r1794DrainEnv(t)
	const ns, name = "krateo-system", "r1794-grid"
	paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{Unstructured: newUnstructuredWidget(ns, name)}
	}
	paginationResolvePageFn = func(context.Context, widgets.ResolveOptions) (*unstructured.Unstructured, error) {
		return nonRBACSensitivePageEnvelope(ns, name, 2, false), nil
	}
	iterateApiRefPages(context.Background(), newPhase1Walker(nil, "krateo-system"),
		newUnstructuredWidget(ns, name), drainPageCellGVR(), fakePage1Driven(), 1, newPrewarmPagination(5, 1), sent, "krateo-system")

	logs := buf.String()
	if !strings.Contains(logs, "phase1.walk.child_fetch_failed") {
		t.Fatalf("PRECONDITION: the walk's child_fetch_failed line was not logged (the arm does not reach the line under test)")
	}
	if !strings.Contains(logs, `"currency"`) {
		t.Fatalf("PRECONDITION: the log lines name no extras key (the key names are what a line may say)")
	}
	if strings.Contains(logs, r1794Sentinel) {
		i := strings.Index(logs, r1794Sentinel)
		lo := max(0, i-160)
		t.Fatalf("#1794 R2 RED: an extras VALUE reached a log line: ...%s...", logs[lo:min(len(logs), i+80)])
	}
}

// R3 — pruning.
func TestReview1794_R3_AnExtrasValueThatDisappearsIsPrunedAfterASuccessfulWalk(t *testing.T) {
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("eur", e1792Tile, r1794Cur("EUR")),
			e1792Ref("usd", e1792Tile, r1794Cur("USD")),
		),
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	if got := strings.Join(r1794Currencies(f, e1792Tile), ","); got != "EUR,USD" {
		t.Fatalf("PRECONDITION: seed entries = %s, want EUR,USD", got)
	}

	// A failed walk of the parent removes nothing: the list now names a child that
	// cannot be fetched, so the walk of the parent is partial.
	b2Update(t, f.env, h643WidgetGVR, e1792Root, func(u *unstructured.Unstructured) {
		*u = *e1792Panel(e1792Root, nil,
			e1792Ref("eur", e1792Tile, r1794Cur("EUR")),
			e1792Ref("gbp", e1792Tile, r1794Cur("GBP")),
			e1792Ref("gone", "r1794-missing", r1794Cur("EUR")),
		)
	})
	r1794Rewalk(t, f)
	if got := strings.Join(r1794Currencies(f, e1792Tile), ","); got != "EUR,GBP,USD" {
		t.Fatalf("#1794 R3: a partial walk of the parent changed the seed set: %s, want EUR,GBP,USD (nothing removed)", got)
	}

	// The next successful walk: [EUR, USD] became [EUR, GBP]; the USD entry is gone.
	b2Update(t, f.env, h643WidgetGVR, e1792Root, func(u *unstructured.Unstructured) {
		*u = *e1792Panel(e1792Root, nil,
			e1792Ref("eur", e1792Tile, r1794Cur("EUR")),
			e1792Ref("gbp", e1792Tile, r1794Cur("GBP")),
		)
		u.SetResourceVersion("3")
	})
	r1794Rewalk(t, f)
	if got := strings.Join(r1794Currencies(f, e1792Tile), ","); got != "EUR,GBP" {
		t.Fatalf("#1794 R3 RED: seed entries after the next successful walk = %s, want EUR,GBP (USD removed)", got)
	}
}

// R4 — a node's extras are its own. The reader sends an item's extras with that
// item's read and none of them with its children's, so a child whose ref carries
// none is reached with none; a parent passes a value on by naming it in its ref.
func TestReview1794_R4_AParentsExtrasReachItsChildrenOnlyThroughTheirRefs(t *testing.T) {
	const p, c, passed = "r1794-p", "r1794-c", "r1794-passed"
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("p-eur", p, r1794Cur("EUR")),
			e1792Ref("p-usd", p, r1794Cur("USD")),
		),
		p1794PassOn(e1792Panel(p, []any{"currency"}, e1792Ref("c", c, nil)), "passed", passed),
		e1792Panel(c, []any{"currency"}),
		e1792Panel(passed, []any{"currency"}),
	})
	plain, ok := f.contentCell(t, c, nil)
	if !ok || s966Title(t, plain.RawJSON) != "cur=none|reg=none" {
		t.Fatalf("#1794 R4 RED: the cell the reader asks for (a child whose ref carries no extras) is not warm (warm=%v)", ok)
	}
	for _, cur := range []string{"EUR", "USD"} {
		if _, ok := f.contentCell(t, c, r1794Cur(cur)); ok {
			t.Fatalf("#1794 R4 RED: the child has a cell for currency=%s, which no reader asks for", cur)
		}
		cell, ok := f.contentCell(t, passed, r1794Cur(cur))
		if !ok || s966Title(t, cell.RawJSON) != "cur="+cur+"|reg=none" {
			t.Fatalf("#1794 R4 RED: the child whose ref passes the currency on has no cell for %s (warm=%v)", cur, ok)
		}
	}
}

// R5 — the seed's full-list pre-resolve carries the extras the gate checked.
func TestReview1794_R5_TheFullListPreResolveCarriesTheEntrysExtras(t *testing.T) {
	const ra = "rafl431-r5"
	_, saEP, saRC := i431Fixture(t, ra)
	widget := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "w1794", "namespace": h1NS},
		"spec": map[string]any{
			"keyExtras": []any{"currency"},
			"apiRef":    map[string]any{"name": ra, "namespace": h1NS},
		},
	}}
	cohort := withCohortSeedContext(context.Background(), seedTarget{Username: "", Groups: []string{psGroup}}, *saEP, saRC)
	extras := r1794Cur("EUR")
	seedRAFullListForWidget(cohort, widget, psAuthnNS, h1NS, "w1794", newPrewarmPagination(5, 1), extras)

	withKey := func(e map[string]any) string {
		in, ok := apiref.SeedFullListRAKeyInputsForTest(cohort, h1RAGVR, h1NS, ra, e)
		if !ok {
			t.Fatal("PRE: no raKey for this identity")
		}
		return cache.ComputeKey(in)
	}
	if _, ok := cache.ResolvedCache().Get(withKey(widgets.ApiRefExtras(cohort, widget.Object, extras))); !ok {
		t.Fatalf("#1794 R5 RED: no full-list cell under the key a customer request carrying the entry's extras reads")
	}
	if _, ok := cache.ResolvedCache().Get(withKey(nil)); ok {
		t.Fatalf("#1794 R5: the pre-resolve also warmed the extras-free cell")
	}
}

// R6 — a child is walked with the subset it declares.
func TestReview1794_R6_AChildIsWalkedOncePerSubsetOfExtrasItDeclares(t *testing.T) {
	two := func(region string) map[string]any { return map[string]any{"currency": "EUR", "region": region} }
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("a", e1792Tile, two("north")), // region is not declared by the tile
			e1792Ref("b", e1792Tile, two("south")),
		),
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	if got := b2WalkObs(e1792Tile); got != 1 {
		t.Fatalf("#1794 R6 RED: %s was walked %d times, want 1 (both refs differ only in a key it does not declare)", e1792Tile, got)
	}
	n := 0
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == e1792Tile {
			n++
			if len(e.Extras) != 1 || e.Extras["currency"] != "EUR" {
				t.Fatalf("#1794 R6: the seed entry carries extras %v, want only the declared currency=EUR", e.Extras)
			}
		}
	}
	if n != 1 {
		t.Fatalf("#1794 R6 RED: %d seed entries, want 1", n)
	}
}

func TestReview1794_R6_UnitsPlannedIsCountedAfterTheDedupe(t *testing.T) {
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil),
		e1792Panel(e1792Undeclared, nil), // declares nothing: both refs below are one visit
	})
	r1794DrainEnv(t)
	path := "/call?apiVersion=" + h643WidgetGVR.Group + "/" + h643WidgetGVR.Version +
		"&resource=" + h643WidgetGVR.Resource + "&namespace=" + h643NS + "&name=" + e1792Undeclared
	page := nonRBACSensitivePageEnvelope(h643NS, e1792Root, 2, false)
	page.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)["items"] = []any{
		map[string]any{"id": "x", "path": path, "verb": "GET", "allowed": true, "extras": r1794Cur("EUR")},
		map[string]any{"id": "y", "path": path, "verb": "GET", "allowed": true, "extras": r1794Cur("USD")},
	}
	paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{Unstructured: f.cr(t, e1792Root), GVR: h643WidgetGVR}
	}
	paginationResolvePageFn = func(context.Context, widgets.ResolveOptions) (*unstructured.Unstructured, error) {
		return page, nil
	}
	before := prewarmUnitsPlanned.Load()
	iterateApiRefPages(s966SACtx(f.env), newPhase1Walker(f.env.deps.saRC, h643NS), f.cr(t, e1792Root), h643WidgetGVR,
		fakePage1Driven(), 1, newPrewarmPagination(5, 1), nil, f.env.deps.authnNS)
	// one planned unit for the page cell is not counted here; the child is one visit.
	if got := prewarmUnitsPlanned.Load() - before; got != 2 {
		t.Fatalf("#1794 R6 RED: units_planned grew by %d, want 2 (the drained page + ONE child visit; both refs reach %s with no extras it declares)", got, e1792Undeclared)
	}
}
