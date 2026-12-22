package dispatchers

// prewarm_ref_extras_bounds_1794_test.go — #1794: what the walk does and does not
// reach through refs that carry extras.
//
//	F1  a widget is not walked again below itself, whatever its extras: a widget
//	    that computes a child's extras from its own terminates, on the first page
//	    and on a deeper one; the same widget beside itself, or under two parents,
//	    is still one visit per value;
//	F2  a page's landing set holds the variants that page lists, not the ones
//	    another page lists;
//	F5  a value a parent computes from the viewer's identity is not seeded.
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// p1794TemplateRef adds to w a templated ref to child whose extras are templates.
func p1794TemplateRef(w *unstructured.Unstructured, id, child string, extras map[string]any) *unstructured.Unstructured {
	spec := w.Object["spec"].(map[string]any)
	tpl, _ := spec["resourcesRefsTemplate"].([]any)
	spec["resourcesRefsTemplate"] = append(tpl, map[string]any{"template": e1792Ref(id, child, extras)})
	return w
}

// p1794PassOn adds to w a ref to child that passes w's own currency on.
func p1794PassOn(w *unstructured.Unstructured, id, child string) *unstructured.Unstructured {
	return p1794TemplateRef(w, id, child, map[string]any{"currency": "${ .currency }"})
}

func p1794SeedCount(f *e1792Fixture) int { return len(f.env.deps.navHarv.snapshot()) }

// ── F1 ───────────────────────────────────────────────────────────────────────

const f1794Tree = "f1794-tree"

func TestBounds1794_F1_AWidgetThatReachesItselfWithComputedExtrasTerminates(t *testing.T) {
	grow := func(w *unstructured.Unstructured, child string) *unstructured.Unstructured {
		p1794TemplateRef(w, "zero", child, map[string]any{"currency": `${ .currency + "0" }`})
		return p1794TemplateRef(w, "one", child, map[string]any{"currency": `${ .currency + "1" }`})
	}
	root := func() *unstructured.Unstructured {
		return e1792Panel(e1792Root, nil, e1792Ref("t", f1794Tree, r1794Cur("r")))
	}
	t.Run("directly", func(t *testing.T) {
		f := e1792SetupObjs(t, []*unstructured.Unstructured{root(),
			grow(e1792Panel(f1794Tree, []any{"currency"}), f1794Tree)})
		if got := b2WalkObs(f1794Tree); got != 1 {
			t.Fatalf("#1794 F1 RED: the widget was walked %d times, want 1 (it is on its own path)", got)
		}
		if got := p1794SeedCount(f); got != 2 {
			t.Fatalf("#1794 F1 RED: %d seed entries, want 2 (the root and the widget)", got)
		}
	})
	t.Run("through another widget", func(t *testing.T) {
		const mid = "f1794-mid"
		f := e1792SetupObjs(t, []*unstructured.Unstructured{root(),
			grow(e1792Panel(f1794Tree, []any{"currency"}), mid),
			grow(e1792Panel(mid, []any{"currency"}), f1794Tree)})
		if got := b2WalkObs(f1794Tree); got != 1 {
			t.Fatalf("#1794 F1 RED: the widget was walked %d times, want 1", got)
		}
		if got := n1794Seeds(f, mid); got != "r0,r1" {
			t.Fatalf("#1794 F1: the widget between has seed entries %q, want r0,r1", got)
		}
	})
}

// The same widget beside itself, under a sibling's child, and under two parents:
// none of these is on its own path.
func TestBounds1794_F1_TheSameWidgetElsewhereIsWalkedPerValue(t *testing.T) {
	const a, b = "f1794-a", "f1794-b"
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("one", e1792Tile, r1794Cur("SIB1")), e1792Ref("two", e1792Tile, r1794Cur("SIB2")),
			e1792Ref("a", a, nil), e1792Ref("b", b, nil)),
		e1792Panel(a, nil, e1792Ref("x", e1792Tile, r1794Cur("A"))),
		e1792Panel(b, nil, e1792Ref("x", e1792Tile, r1794Cur("B")), e1792Ref("nested", f1794Tree, nil)),
		e1792Panel(f1794Tree, nil, e1792Ref("x", e1792Tile, r1794Cur("COUSIN"))),
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	if got, want := n1794Seeds(f, e1792Tile), "A,B,COUSIN,SIB1,SIB2"; got != want {
		t.Fatalf("#1794 F1 RED: seed entries %q, want %q", got, want)
	}
	for _, cur := range []string{"A", "B", "COUSIN", "SIB1", "SIB2"} {
		if _, ok := f.contentCell(t, e1792Tile, r1794Cur(cur)); !ok {
			t.Fatalf("#1794 F1 RED: no warm cell for %s", cur)
		}
	}
}

// ── a paginated parent, walked and drained through the real chain ────────────

type f1794Page struct {
	currency string
	page     int
}

const (
	f1794Grid = "f1794-grid"
	f1794Item = "f1794-item"
)

// f1794WalkAndDrain walks root -> mid{region} -> grid{EUR}, grid{USD}, where the
// grid's source has two pages, then drains the collected jobs. It returns the pages
// the drain resolved. Page n lists the item with currency "<cur>-<n>" and, from
// page 2, mid with another region and the grid itself with another currency.
func f1794WalkAndDrain(t *testing.T) (f *e1792Fixture, drained []f1794Page) {
	t.Helper()
	const mid = "f1794-mid"
	gridRef := func(cur string) map[string]any {
		r := e1792Ref("g-"+cur, f1794Grid, r1794Cur(cur))
		r["slice"] = map[string]any{"page": int64(1), "perPage": int64(5)}
		return r
	}
	grid := e1792Panel(f1794Grid, []any{"currency"})
	spec := grid.Object["spec"].(map[string]any)
	delete(spec, "widgetDataTemplate")
	delete(spec, "resourcesRefs")
	spec["apiRef"] = map[string]any{"name": "f1794-source", "namespace": h643NS}
	each := func(rows, child, extra string) map[string]any {
		return map[string]any{"iterator": "${ ." + rows + " }", "template": e1792Ref("${ .id }", child, map[string]any{extra: "${ .v }"})}
	}
	spec["resourcesRefsTemplate"] = []any{
		each("items", f1794Item, "currency"), each("above", mid, "region"), each("self", f1794Grid, "currency"),
	}

	b2StubSeeds(t)
	env := b2Setup(t, 1, e1792Root, &b2Tree{objs: []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("m", mid, map[string]any{"region": "eu"})),
		e1792Panel(mid, []any{"region"}, gridRef("EUR"), gridRef("USD")),
		grid,
		e1792Panel(f1794Item, []any{"currency"}),
	}})
	t.Cleanup(widgets.SetResolveApiRefForTest(func(_ context.Context, o widgets.ResolveOptions) (map[string]any, error) {
		if o.In.GetName() != f1794Grid {
			return map[string]any{}, nil
		}
		cur, _ := o.Extras["currency"].(string)
		row := func(id, v string) []any { return []any{map[string]any{"id": id, "v": v}} }
		out := map[string]any{"items": row("i", fmt.Sprintf("%s-%d", cur, o.Page)), "above": []any{}, "self": []any{},
			"slice": map[string]any{"continue": o.Page < 2}}
		if o.Page == 2 {
			out["above"], out["self"] = row("a", "again"), row("s", "again")
		}
		return out, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	paginationTestMu.Lock()
	t.Cleanup(paginationTestMu.Unlock)
	drainAllCustomerInFlight()
	prev := paginationResolvePageFn
	t.Cleanup(func() { paginationResolvePageFn = prev })
	paginationResolvePageFn = func(ctx context.Context, o widgets.ResolveOptions) (*unstructured.Unstructured, error) {
		cur, _ := o.Extras["currency"].(string)
		drained = append(drained, f1794Page{cur, o.Page})
		return widgets.Resolve(ctx, o)
	}

	roots, err := env.deps.lister(context.Background())
	if err != nil || len(roots) != 1 {
		t.Fatalf("lister: %v (%d roots)", err, len(roots))
	}
	jobs := newApiRefPaginationCollector()
	if err := resolveNavigationRoot(context.Background(), roots[0].Root, roots[0].GVR, env.deps.saEP, env.deps.saRC,
		env.deps.authnNS, env.deps.harvester, env.deps.navHarv, jobs); err != nil {
		t.Fatalf("phase1 root walk: %v", err)
	}
	f = &e1792Fixture{env: env}
	for _, j := range jobs.drain() {
		drainOneApiRefPaginationJob(s966SACtx(env), j, env.deps.saRC)
	}
	sort.Slice(drained, func(i, j int) bool { return drained[i].currency < drained[j].currency })
	return f, drained
}

// Each value of a paginated widget is its own job, resolved with its own extras.
func TestBounds1794_TheDrainPagesEachValueWithItsOwnExtras(t *testing.T) {
	f, drained := f1794WalkAndDrain(t)
	if want := []f1794Page{{"EUR", 2}, {"USD", 2}}; !reflect.DeepEqual(drained, want) {
		t.Fatalf("#1794 RED: the drain resolved %v, want %v (one job per value, with its extras)", drained, want)
	}
	for _, cur := range []string{"EUR-1", "USD-1", "EUR-2", "USD-2"} {
		if _, ok := f.contentCell(t, f1794Item, r1794Cur(cur)); !ok {
			t.Fatalf("#1794 RED: no warm cell for the item %s", cur)
		}
	}
}

// F1 on a deeper page: its children are below the same widgets as page 1's.
func TestBounds1794_F1_ADeeperPageDoesNotWalkAWidgetAboveIt(t *testing.T) {
	f, drained := f1794WalkAndDrain(t)
	if len(drained) != 2 {
		t.Fatalf("PRECONDITION: the drain resolved %v, want two pages", drained)
	}
	if _, ok := f.contentCell(t, "f1794-mid", map[string]any{"region": "again"}); ok {
		t.Fatal("#1794 F1 RED: page 2 walked the widget the grid is inside of, with other extras")
	}
	if got := b2WalkObs(f1794Grid); got != 2 {
		t.Fatalf("#1794 F1 RED: the grid was walked %d times, want 2 (EUR and USD; page 2 lists it inside itself)", got)
	}
}

// ── F2 ───────────────────────────────────────────────────────────────────────

// Two pages list one tile: the landing set of the home page holds home's tile.
func TestBounds1794_F2_ALandingSetHoldsTheVariantsItsOwnPageLists(t *testing.T) {
	const others = 500
	h := l1646DeclaredOpt(l1646Id, l1646Opt{shared: true})
	tile := l1646Widget("tile")
	tile.Object["spec"] = map[string]any{"keyExtras": []any{"currency"}}
	putLive(h1WidgetGVR, tile)
	h.noteNavDeclared(h1WidgetGVR, h1NS, "tile", map[string]any{})
	key := func(name string, extras map[string]any) string {
		return navWidgetHarvestKey(h1WidgetGVR, h1NS, name, unpaginatedPrewarm.PerPage, unpaginatedPrewarm.Page, extras)
	}
	owner := func(name string, extras map[string]any) walkOwner {
		return walkOwner{base: key(name, extras), page: unpaginatedPrewarm.Page}
	}
	// A plain widget below the tile, declared by one value only.
	leaf := func(name, cur string) {
		harvestLive(h, l1646Widget(name), h1WidgetGVR, unpaginatedPrewarm)
		h.noteNavDeclared(h1WidgetGVR, h1NS, name, map[string]any{})
		h.noteEdge(h1WidgetGVR, h1NS, "tile", unpaginatedPrewarm, r1794Cur(cur),
			navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: name})
	}
	// pb is home (l1646StdMenu), pa is another page.
	h.harvestNavWidget(tile, h1WidgetGVR, unpaginatedPrewarm, r1794Cur("HOME"), owner("pb", nil))
	leaf("home-leaf", "HOME")
	for i := 0; i < others; i++ {
		h.harvestNavWidget(tile, h1WidgetGVR, unpaginatedPrewarm, r1794Cur(fmt.Sprint("v", i)), owner("pa", nil))
	}
	leaf("other-leaf", "v0")

	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return l1646StdMenu(), nil })
	units, home, _ := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if !home {
		t.Fatal("PRECONDITION: the home page is found")
	}
	var tiles, leaves []string
	for _, u := range units {
		switch {
		case u.Name == "tile":
			tiles = append(tiles, u.Extras["currency"].(string))
		case strings.HasSuffix(u.Name, "-leaf"):
			leaves = append(leaves, u.Name)
		}
	}
	if !reflect.DeepEqual(tiles, []string{"HOME"}) {
		t.Fatalf("#1794 F2 RED: the landing set holds %d tiles, want only HOME", len(tiles))
	}
	if !reflect.DeepEqual(leaves, []string{"home-leaf"}) {
		t.Fatalf("#1794 F2 RED: below the tile the landing set holds %v, want only home-leaf", leaves)
	}
	// Admission reserves for the largest page: the other one, with its tiles.
	if got := landingUpperBound(h.snapshot(), h.roots()); got < others {
		t.Fatalf("#1794 F2: the upper bound is %d, below the other page's %d tiles", got, others)
	}
	// A pruned value takes the edges it declared with it.
	pruneOwned(h, owner("pa", nil), map[string]struct{}{})
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.edges[key("tile", r1794Cur("v0"))]; ok {
		t.Fatal("#1794 F2 RED: the declared edges of a pruned value stay")
	}
	if _, ok := h.edges[key("tile", r1794Cur("HOME"))]; !ok {
		t.Fatal("#1794 F2 RED: the declared edges of a live value are gone")
	}
}

// The same through the real walk: each page's node lists its own values.
func TestBounds1794_F2_TheWalkRecordsEachPagesOwnVariants(t *testing.T) {
	const a, b = "f1794-a", "f1794-b"
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", a, nil), e1792Ref("b", b, nil)),
		e1792Panel(a, nil, e1792Ref("x", e1792Tile, r1794Cur("ONE")), e1792Ref("s", e1792Tile, r1794Cur("SHARED"))),
		e1792Panel(b, nil, e1792Ref("x", e1792Tile, r1794Cur("TWO")), e1792Ref("s", e1792Tile, r1794Cur("SHARED"))),
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	tree := newLandingTree(f.env.deps.navHarv.snapshot())
	for page, want := range map[string]string{a: "ONE,SHARED", b: "SHARED,TWO"} {
		units, _ := tree.subtree(navWidgetCoordKey(h643WidgetGVR, h643NS, page))
		var got []string
		for _, u := range units {
			if u.Name == e1792Tile {
				got = append(got, u.Extras["currency"].(string))
			}
		}
		sort.Strings(got)
		if strings.Join(got, ",") != want {
			t.Fatalf("#1794 F2 RED: page %s has the tiles %v, want %s", page, got, want)
		}
	}
}

// ── F5 ───────────────────────────────────────────────────────────────────────

func TestBounds1794_F5_AValueComputedFromTheViewersIdentityIsNotSeeded(t *testing.T) {
	const parent = "f1794-greeting"
	w := e1792Panel(parent, nil)
	w.Object["spec"].(map[string]any)["identityContext"] = []any{"username"}
	p1794TemplateRef(w, "mine", e1792Tile, map[string]any{"currency": "${ .username }"})
	p1794TemplateRef(w, "ours", e1792Tile, map[string]any{"region": `${ "e" + "u" }`})
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("p", parent, nil)),
		w,
		e1792Panel(e1792Tile, []any{"currency", "region"}),
	})
	if got := b2WalkObs(e1792Tile); got != 2 {
		t.Fatalf("PRECONDITION: the tile was walked %d times, want 2 (both values are walked, for discovery)", got)
	}
	var seeds []map[string]any
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == e1792Tile {
			seeds = append(seeds, e.Extras)
		}
	}
	if want := []map[string]any{{"region": "eu"}}; !reflect.DeepEqual(seeds, want) {
		t.Fatalf("#1794 F5 RED: the seed entries of the tile carry %v, want %v (the service account's name is no viewer's value)", seeds, want)
	}
}

// A value one parent computes from the identity and another writes in its spec is
// seeded, whichever the walk meets first.
func TestBounds1794_F5_TheSameValueFromASpecIsSeeded(t *testing.T) {
	const parent = "f1794-greeting"
	sa := "system:serviceaccount:" + h643AuthnNS + ":" + b2SAName
	w := e1792Panel(parent, nil)
	w.Object["spec"].(map[string]any)["identityContext"] = []any{"username"}
	p1794TemplateRef(w, "mine", e1792Tile, map[string]any{"currency": "${ .username }"})
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("p", parent, nil), e1792Ref("same", e1792Tile, r1794Cur(sa))),
		w,
		e1792Panel(e1792Tile, []any{"currency"}),
	})
	if got := n1794Seeds(f, e1792Tile); got != sa {
		t.Fatalf("#1794 F5 RED: seed entries %q, want the value the root's spec writes", got)
	}
}
