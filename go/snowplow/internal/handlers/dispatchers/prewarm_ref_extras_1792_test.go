package dispatchers

// prewarm_ref_extras_1792_test.go — #1792 work item 5: the prewarm walk reaches
// a child with the extras its ref carries.
//
// A page repeats one child widget per item (one tile per currency): N refs to
// ONE child, each with its own extras. The child declares `currency` in
// spec.keyExtras, so each value is its own cell. Before this change the walk
// resolved the child with nil extras and deduped it by APIVersion|Resource|
// Namespace|Name, so N refs collapsed into one walk that warmed the cell of NO
// value: every per-item cell was a cold first navigation.
//
// Real chain (the #966 walk harness): resolveNavigationRoot → phase1Walker.walk
// → widgets.Resolve, the real seedOneWidget, informer-served CRs.
//
//	W1  N refs to one child → N walks, N identity-free content cells, each
//	    keyed exactly as the dispatcher keys that child's /call?extras= and
//	    holding exactly the body a live request with those extras resolves;
//	W2  the same extras twice is one walk (the dedupe is on the extras, not off);
//	W3  the harvester holds one seed entry per extras, and seeding each warms
//	    the per-binding widgets cell the dispatcher reads for those extras;
//	W4  a child that does NOT declare the extras has no cell per value: it is
//	    walked once, as a plain child, and nothing is stored under a key the
//	    extras never entered (no cross-value contamination);
//	W5  controls: the root and a child reached with no extras are unchanged.
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	e1792Root       = "e1792-root"
	e1792Tile       = "e1792-tile"       // declares keyExtras: [currency]
	e1792Undeclared = "e1792-undeclared" // reads currency, declares no keyExtras
	e1792Plain      = "e1792-plain"      // reached with no extras
	e1792Echo       = "e1792-echo"       // RESTAction projecting its extras (the inline child)
)

// e1792TitleJQ shows the extra the child was resolved with.
const e1792TitleJQ = `${ "cur=" + (.currency // "none") + "|reg=" + (.region // "none") }`

func e1792Ref(id, child string, extras map[string]any) map[string]any {
	r := map[string]any{
		"id": id, "apiVersion": h643WidgetGVR.Group + "/" + h643WidgetGVR.Version,
		"resource": h643WidgetGVR.Resource, "name": child, "namespace": h643NS, "verb": "GET",
	}
	if extras != nil {
		r["extras"] = extras
	}
	return r
}

func e1792Panel(name string, keyExtras []any, refs ...map[string]any) *unstructured.Unstructured {
	items := []any{}
	for _, r := range refs {
		items = append(items, r)
	}
	spec := map[string]any{
		"widgetData":         map[string]any{"title": name},
		"widgetDataTemplate": []any{map[string]any{"forPath": "title", "expression": e1792TitleJQ}},
		"resourcesRefs":      map[string]any{"items": items},
	}
	if keyExtras != nil {
		spec["keyExtras"] = keyExtras
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h643WidgetGVR.Group + "/" + h643WidgetGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": name, "namespace": h643NS, "uid": "uid-" + name, "resourceVersion": "1"},
		"spec":       spec,
	}}
}

// e1792EchoRA is a RESTAction whose filter projects the extras it was resolved
// with (the dict is seeded from them), after one internal stage so the resolve
// runs. The inline arm resolves it as an inline child (a RESTAction, the nested
// resolver's other arm).
func e1792EchoRA() *unstructured.Unstructured {
	ra := h643RA(e1792Echo, "", "/apis/"+h643ThingsGVR.Group+"/"+h643ThingsGVR.Version+"/namespaces/"+h643NS+"/"+h643ThingsGVR.Resource)
	ra.Object["spec"].(map[string]any)["filter"] = `{currency: .currency, region: .region}`
	return ra
}

type e1792Fixture struct{ env *h643Env }

func e1792Setup(t *testing.T) *e1792Fixture {
	t.Helper()
	cur := func(c string) map[string]any { return map[string]any{"currency": c} }
	return e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil,
			e1792Ref("tile-eur", e1792Tile, cur("EUR")),
			e1792Ref("tile-usd", e1792Tile, cur("USD")),
			e1792Ref("tile-gbp", e1792Tile, cur("GBP")),
			e1792Ref("tile-eur-again", e1792Tile, cur("EUR")), // W2: the same extras twice
			e1792Ref("und-eur", e1792Undeclared, cur("EUR")),
			e1792Ref("und-usd", e1792Undeclared, cur("USD")),
			e1792Ref("plain", e1792Plain, nil),
		),
		e1792Panel(e1792Tile, []any{"currency"}),
		e1792Panel(e1792Undeclared, nil),
		e1792Panel(e1792Plain, nil),
		e1792EchoRA(),
	})
}

// e1792SetupObjs builds the harness over objs (rooted at e1792Root) and runs the
// real root walk once.
func e1792SetupObjs(t *testing.T, objs []*unstructured.Unstructured) *e1792Fixture {
	t.Helper()
	b2StubSeeds(t) // the walk arms observe the walk own cells; W3 calls seedOneWidget directly
	env := b2Setup(t, 1, e1792Root, &b2Tree{objs: objs})
	prevW := widgetsResolveFn
	widgetsResolveFn = widgets.Resolve
	t.Cleanup(func() { widgetsResolveFn = prevW })

	roots, err := env.deps.lister(context.Background())
	if err != nil || len(roots) != 1 {
		t.Fatalf("lister: %v (%d roots)", err, len(roots))
	}
	if err := resolveNavigationRoot(context.Background(), roots[0].Root, roots[0].GVR, env.deps.saEP, env.deps.saRC,
		env.deps.authnNS, env.deps.harvester, env.deps.navHarv, nil); err != nil {
		t.Fatalf("phase1 root walk: %v", err)
	}
	return &e1792Fixture{env: env}
}

func (f *e1792Fixture) cr(t *testing.T, name string) *unstructured.Unstructured {
	t.Helper()
	u, err := f.env.dyn.Resource(h643WidgetGVR).Namespace(h643NS).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	return u
}

// contentCell is the identity-free cell the DISPATCHER reads for a /call of
// `name` carrying `extras` (no pagination): its key is built with the same
// functions widgets.go uses, from the request's extras.
func (f *e1792Fixture) contentCell(t *testing.T, name string, extras map[string]any) (*cache.ResolvedEntry, bool) {
	t.Helper()
	ctx := s966SACtx(f.env)
	key, _, _ := dispatchWidgetContentKey(ctx, h643WidgetGVR.Group, h643WidgetGVR.Version, h643WidgetGVR.Resource,
		h643NS, name, -1, -1, effectiveKeyExtras(ctx, f.cr(t, name).Object, extras))
	if key == "" {
		t.Fatal("PRECONDITION: the widget content layer is off (empty key)")
	}
	e, ok := cache.ResolvedCache().GetNoTouch(key)
	return e, ok && e != nil
}

func (f *e1792Fixture) live(t *testing.T, ctx context.Context, name string, extras map[string]any) []byte {
	t.Helper()
	res, err := widgets.Resolve(ctx, widgets.ResolveOptions{
		In: f.cr(t, name), RC: f.env.deps.saRC, AuthnNS: f.env.deps.authnNS,
		PerPage: -1, Page: -1, Extras: extras,
	})
	if err != nil {
		t.Fatalf("live resolve of %s: %v", name, err)
	}
	b, err := encodeResolvedJSON(res)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPrewarm1792_W1_NRefsToOneChildGiveNWarmCells(t *testing.T) {
	f := e1792Setup(t)
	saCtx := s966SACtx(f.env)
	seen := map[string]string{}
	for _, cur := range []string{"EUR", "USD", "GBP"} {
		extras := map[string]any{"currency": cur}
		e, ok := f.contentCell(t, e1792Tile, extras)
		if !ok {
			t.Fatalf("#1792 RED: no content cell for %s with extras %v — the walk did not warm this value's cell", e1792Tile, extras)
		}
		if title := s966Title(t, e.RawJSON); title != "cur="+cur+"|reg=none" {
			t.Fatalf("#1792 RED: the cell for currency=%s was resolved as %q — the walk resolved it with other extras than its key encodes", cur, title)
		}
		if want := f.live(t, saCtx, e1792Tile, extras); !bytes.Equal(e.RawJSON, want) {
			t.Fatalf("#1792 RED: the cell for currency=%s differs from a live request's resolve\n stored: %s\n live:   %s",
				cur, psTrunc(string(e.RawJSON), 500), psTrunc(string(want), 500))
		}
		seen[cur] = string(e.RawJSON)
	}
	if seen["EUR"] == seen["USD"] || seen["USD"] == seen["GBP"] || seen["EUR"] == seen["GBP"] {
		t.Fatal("PRECONDITION: the three cells hold the same body, so they would not tell the values apart")
	}
	// W2: the same extras twice is one walk: 3 distinct values, 3 walks.
	if got := b2WalkObs(e1792Tile); got != 3 {
		t.Fatalf("#1792: %s was walked %d times, want 3 (one per distinct extras; EUR listed twice)", e1792Tile, got)
	}
	// W5 control: the extras-free cell of the same child was not made by any of them.
	if _, ok := f.contentCell(t, e1792Tile, nil); ok {
		t.Fatalf("#1792: a cell exists for %s with NO extras; the walk stored a value's body under the plain key", e1792Tile)
	}
}

func TestPrewarm1792_W3_TheSeedWarmsEachValuesPerBindingCell(t *testing.T) {
	f := e1792Setup(t)
	cohort := h643CohortCtx(f.env)
	var tiles []navWidgetEntry
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == e1792Tile {
			tiles = append(tiles, e)
		}
	}
	if len(tiles) != 3 {
		t.Fatalf("#1792 RED: the harvester holds %d seed entries for %s, want 3 (one per distinct extras)", len(tiles), e1792Tile)
	}
	var got []string
	for _, e := range tiles {
		got = append(got, e.Extras["currency"].(string))
	}
	sort.Strings(got)
	if strings.Join(got, ",") != "EUR,GBP,USD" {
		t.Fatalf("harvested extras = %v, want one entry per value", got)
	}
	for _, e := range tiles {
		cur := e.Extras["currency"].(string)
		if err := seedOneWidget(cohort, e, f.env.deps.authnNS, seedModeBoot); err != nil {
			t.Fatalf("seedOneWidget(%s): %v", cur, err)
		}
		// The key the dispatcher reads for /call?extras={"currency":cur}.
		key, _, _ := dispatchCacheLookupKey(cohort, "widgets", h643WidgetGVR.Group, h643WidgetGVR.Version, h643WidgetGVR.Resource,
			h643NS, e1792Tile, -1, -1, effectiveKeyExtras(cohort, f.cr(t, e1792Tile).Object, map[string]any{"currency": cur}))
		cell, ok := cache.ResolvedCache().GetNoTouch(key)
		if !ok || cell == nil {
			t.Fatalf("#1792 RED: no per-binding widgets cell for currency=%s after its seed entry ran", cur)
		}
		if title := s966Title(t, cell.RawJSON); title != "cur="+cur+"|reg=none" {
			t.Fatalf("#1792 RED: the seeded cell for currency=%s holds %q", cur, title)
		}
		if want := f.live(t, cohort, e1792Tile, map[string]any{"currency": cur}); !bytes.Equal(cell.RawJSON, want) {
			t.Fatalf("#1792 RED: the seeded cell for currency=%s differs from a live request's resolve", cur)
		}
	}
}

func TestPrewarm1792_W4_AChildThatDoesNotDeclareTheExtrasHasNoCellPerValue(t *testing.T) {
	f := e1792Setup(t)
	// Reached by two refs with different extras, but declaring none: walked once,
	// as a plain child.
	if got := b2WalkObs(e1792Undeclared); got != 1 {
		t.Fatalf("#1792: %s (declares no keyExtras) was walked %d times, want 1", e1792Undeclared, got)
	}
	for _, cur := range []string{"EUR", "USD"} {
		e, ok := f.contentCell(t, e1792Undeclared, map[string]any{"currency": cur})
		plain, okPlain := f.contentCell(t, e1792Undeclared, nil)
		if ok != okPlain || (ok && !bytes.Equal(e.RawJSON, plain.RawJSON)) {
			t.Fatalf("#1792: the undeclared extra %s must not select a cell of its own", cur)
		}
		if ok && s966Title(t, e.RawJSON) != "cur=none|reg=none" {
			t.Fatalf("#1792 RED: the cell every undeclared-extras request reads holds a value's body: %q", s966Title(t, e.RawJSON))
		}
	}
	for _, e := range f.env.deps.navHarv.snapshot() {
		if e.Name == e1792Undeclared && len(e.Extras) != 0 {
			t.Fatalf("#1792: a child that declares none is harvested with extras %v", e.Extras)
		}
	}
}

// W6 (work item 6): a cell warmed for one value carries that value in its own
// inputs, and the refresher re-resolves from their request part
// (resolveWidgetForRefresh passes inputs.RequestExtras, #1793): the re-resolve of
// each cell is byte-equal to the cell, so a refresh keeps the value's body. The
// seed, drain and lane cells: prewarm_ref_extras_paths_1794_test.go.
func TestPrewarm1792_W6_ARefreshReResolvesAKeyedCellWithItsOwnExtras(t *testing.T) {
	f := e1792Setup(t)
	saCtx := s966SACtx(f.env)
	bodies := map[string]string{}
	for _, cur := range []string{"EUR", "USD", "GBP"} {
		cell, ok := f.contentCell(t, e1792Tile, map[string]any{"currency": cur})
		if !ok || cell.Inputs == nil {
			t.Fatalf("PRECONDITION: no warm cell with key inputs for currency=%s", cur)
		}
		if got := cell.Inputs.Extras["currency"]; got != cur {
			t.Fatalf("#1792: the warm cell for currency=%s carries extras %v in its key inputs — the refresher re-resolves from these", cur, cell.Inputs.Extras)
		}
		got := objects.Result{GVR: h643WidgetGVR, Unstructured: f.cr(t, e1792Tile)}
		re, err := resolveWidgetForRefresh(saCtx, got, *cell.Inputs, f.env.deps.authnNS)
		if err != nil {
			t.Fatalf("refresh of currency=%s: %v", cur, err)
		}
		if !bytes.Equal(re, cell.RawJSON) {
			t.Fatalf("#1792 RED: the refresh of the currency=%s cell is not the cell\n refreshed: %s\n cell:      %s",
				cur, psTrunc(string(re), 400), psTrunc(string(cell.RawJSON), 400))
		}
		bodies[cur] = string(re)
	}
	if bodies["EUR"] == bodies["USD"] {
		t.Fatal("PRECONDITION: two values refreshed to the same body, so the check cannot tell them apart")
	}
}

func TestPrewarm1792_W5_ChildrenWithoutExtrasAreUnchanged(t *testing.T) {
	f := e1792Setup(t)
	for _, name := range []string{e1792Root, e1792Plain} {
		e, ok := f.contentCell(t, name, nil)
		if !ok {
			t.Fatalf("control: no content cell for %s", name)
		}
		if want := f.live(t, s966SACtx(f.env), name, nil); !bytes.Equal(e.RawJSON, want) {
			t.Fatalf("control: %s's cell differs from a live resolve", name)
		}
	}
	if got := b2WalkObs(e1792Plain); got != 1 {
		t.Fatalf("control: %s walked %d times, want 1", e1792Plain, got)
	}
}
