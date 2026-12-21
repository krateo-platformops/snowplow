package dispatchers

// prewarm_ref_extras_lane_1794_test.go — #1794 on top of #1646 and #1718: the
// first-login lane and a landing unit whose ref carries extras.
//
//	P5  the lane keeps one landing unit, one claim and one cell per value, under
//	    the key the reader's /call?extras= mints;
//	P6  the lane's direct nav resolve gets the unit's extras;
//	P7  a unit whose widget no longer declares its extras is neither claimed nor
//	    built.
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
)

// p1794LaneUnits makes the lane fixture's pb1 declare currency, and returns it as
// the two units a page listing it twice harvests.
func p1794LaneUnits(t *testing.T, env *l1646Env) (eur, usd navWidgetEntry) {
	t.Helper()
	base := l1718Unit(t, env, "pb1")
	w := l1646Widget("pb1")
	w.Object["spec"] = map[string]any{"keyExtras": []any{"currency"}}
	putLive(h1WidgetGVR, w)
	eur, usd = base, base
	eur.Extras, usd.Extras = r1794Cur("EUR"), r1794Cur("USD")
	return eur, usd
}

func p1794CustomerKey(e navWidgetEntry, extras map[string]any) (string, cacheHandle) {
	ctx := l1718Ctx()
	key, handle, _ := dispatchCacheLookupKey(ctx, "widgets", e.GVR.Group, e.GVR.Version, e.GVR.Resource,
		e.Namespace, e.Name, -1, -1, effectiveKeyExtras(ctx, liveObj(e).Object, extras))
	return key, handle
}

func p1794Claims(t *testing.T, env *l1646Env, units ...navWidgetEntry) (cache.LearnedIdentity, *laneClaims) {
	t.Helper()
	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	claims := newLaneClaims(time.Now())
	t.Cleanup(claims.releaseAll)
	if err := claims.claim(context.Background(), env.deps, id, units); err != nil {
		t.Fatal(err)
	}
	return id, claims
}

// P5.
func TestPaths1794_P5_TheLaneClaimsAndBuildsOneCellPerValue(t *testing.T) {
	env, _ := l1718Setup(t)
	eur, usd := p1794LaneUnits(t, env)
	units := dedupeUnits([]navWidgetEntry{eur, usd, eur})
	if len(units) != 2 {
		t.Fatalf("#1794 RED: the landing set keeps %d units for two values, want 2", len(units))
	}
	id, claims := p1794Claims(t, env, units...)
	eurKey, handle := p1794CustomerKey(eur, r1794Cur("EUR"))
	usdKey, _ := p1794CustomerKey(usd, r1794Cur("USD"))
	plainKey, _ := p1794CustomerKey(eur, nil)
	if eurKey == usdKey || !buildInFlight(eurKey) || !buildInFlight(usdKey) {
		t.Fatal("#1794 RED: each value's /call?extras= key must be claimed")
	}
	if buildInFlight(plainKey) {
		t.Fatal("#1794 RED: the lane claimed the extras-free key for a unit that carries extras")
	}

	var mu sync.Mutex
	var resolvedWith []map[string]any
	t.Cleanup(setWidgetsResolveForTest(func(_ context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		mu.Lock()
		resolvedWith = append(resolvedWith, o.Extras)
		mu.Unlock()
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	ctx := withLaneClaims(context.Background(), claims)
	if err := laneBuildUnit(ctx, env.deps, reseedRequest{identity: mustTarget(t, id, eur), isWidget: true, widget: eur}); err != nil {
		t.Fatal(err)
	}
	if want := []map[string]any{r1794Cur("EUR")}; !reflect.DeepEqual(resolvedWith, want) {
		t.Fatalf("#1794 RED: the lane resolved the EUR unit with %v, want %v", resolvedWith, want)
	}
	cell, ok := handle.GetNoTouch(eurKey)
	if !ok {
		t.Fatal("#1794 RED: the EUR unit stored its cell under a key other than the one it claimed")
	}
	if !reflect.DeepEqual(cell.Inputs.RequestExtras, r1794Cur("EUR")) {
		t.Fatalf("#1794 RED: a refresh of the lane's cell would resolve with %v", cell.Inputs.RequestExtras)
	}
	if buildInFlight(eurKey) || !buildInFlight(usdKey) {
		t.Fatal("#1794 RED: building the EUR unit must end its own claim and leave the USD one")
	}
}

// P6.
func TestPaths1794_P6_TheLanesDirectNavResolveGetsTheUnitsExtras(t *testing.T) {
	prod := laneResolveMenuFn // l1646Setup stubs it
	env, _ := l1718Setup(t)
	eur, _ := p1794LaneUnits(t, env)
	id, _ := p1794Claims(t, env)
	var got map[string]any
	t.Cleanup(setWidgetsResolveForTest(func(_ context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		got = o.Extras
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	if _, err := prod(context.Background(), env.deps, id, eur); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, r1794Cur("EUR")) {
		t.Fatalf("#1794 RED: the nav widget of a unit with extras was resolved with %v", got)
	}
}

// P7.
func TestPaths1794_P7_AUnitWhoseWidgetNoLongerDeclaresItsExtrasIsNotClaimedNorBuilt(t *testing.T) {
	env, _ := l1718Setup(t)
	eur, _ := p1794LaneUnits(t, env)
	putLive(h1WidgetGVR, l1646Widget("pb1")) // edited since the walk: declares nothing
	id, claims := p1794Claims(t, env, eur)
	plainKey, handle := p1794CustomerKey(eur, nil)
	if len(claims.byUnit) != 0 || buildInFlight(plainKey) {
		t.Fatal("#1794 RED: the lane claimed a key for a unit it will not build")
	}
	before := env.resolvesOf("pb1")
	if err := laneBuildUnit(withLaneClaims(context.Background(), claims), env.deps,
		reseedRequest{identity: mustTarget(t, id, eur), isWidget: true, widget: eur}); err != nil {
		t.Fatal(err)
	}
	if env.resolvesOf("pb1") != before {
		t.Fatal("#1794 RED: the unit was resolved though its widget no longer declares its extras")
	}
	if _, ok := handle.GetNoTouch(plainKey); ok {
		t.Fatal("#1794 RED: the unit stored a cell")
	}
}
