package dispatchers

// prewarm_ref_extras_handoffs_1794_test.go — #1794: the places that hand a ref's
// extras on and that no other test reads: the #1477 predicate on the walk and the
// seed, the declined-external replay and the page-1 re-collection. (The drain
// job's own extras and its key: TestBounds1794_TheDrainPagesEachValue...)
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"context"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// A widget whose RESTAction selects its endpoint from `name` and that declares it.
func spokeWidget1794() *unstructured.Unstructured {
	w := widget1477(nil)
	w.Object["spec"].(map[string]any)["keyExtras"] = []any{"name"}
	return w
}

func TestHandoff1794_TheWalkResolvesAWidgetWhoseRefSuppliesTheExtraItNeeds(t *testing.T) {
	serveRA1477(t, templatedEndpoint1477)
	resolved := 0
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		resolved++
		return map[string]any{}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	walk := func(extras map[string]any) {
		if err := newPhase1Walker(nil, h1NS).walk(context.Background(), spokeWidget1794(), h1WidgetGVR, 1, unpaginatedPrewarm, extras, walkOwner{}); err != nil {
			t.Fatal(err)
		}
	}
	walk(nil)
	if resolved != 0 {
		t.Fatal("control: without the extra the walk must skip the widget (#1477)")
	}
	walk(map[string]any{"name": "spoke-a"})
	if resolved != 1 {
		t.Fatal("#1794 RED: the walk skipped a widget whose ref supplies the extra its RESTAction needs")
	}
}

func TestHandoff1794_TheSeedResolvesAWidgetWhoseRefSuppliesTheExtraItNeeds(t *testing.T) {
	a1BuildTwoTenantWatcher(t)
	serveRA1477(t, templatedEndpoint1477)
	if seed1477(t, spokeWidget1794()) {
		t.Fatal("control: without the extra the seed must skip the widget (#1477)")
	}
	if !seed1477With(t, spokeWidget1794(), map[string]any{"name": "spoke-a"}) {
		t.Fatal("#1794 RED: the seed skipped a widget whose ref supplies the extra its RESTAction needs")
	}
}

// A walk that replays an external parent's recorded children reaches each with
// the extras its ref carried.
func TestHandoff1794_AReplayReachesTheChildrenWithTheirExtras(t *testing.T) {
	b2StubSeeds(t)
	const ext = "h1794-ext"
	tree := (&b2Tree{}).panel("b2-root", "b2-root-ra", false, []string{ext}, "").panel(ext, ext+"-ra", true, nil, "")
	parent := tree.objs[len(tree.objs)-1]
	parent.Object["spec"].(map[string]any)["resourcesRefs"] = map[string]any{"items": []any{
		e1792Ref("eur", e1792Tile, r1794Cur("EUR")), e1792Ref("usd", e1792Tile, r1794Cur("USD"))}}
	tree.objs = append(tree.objs, e1792Panel(e1792Tile, []any{"currency"}))
	env := b2Setup(t, 1, "b2-root", tree)
	f := &e1792Fixture{env: env}

	if d := env.pass(prewarmScope{kind: scopeKindBoot}); d == 0 {
		t.Fatal("PRECONDITION: the first walk dials the external endpoint")
	}
	if d := env.pass(prewarmScope{kind: scopeKindGVRDiscovered}); d != 0 {
		t.Fatalf("PRECONDITION: the second walk replays (dialled %d)", d)
	}
	if got := b2WalkObs(e1792Tile); got != 4 {
		t.Fatalf("#1794 RED: two walks reached the tile %d times, want 4 (each value in each walk)", got)
	}
	if _, ok := f.contentCell(t, e1792Tile, nil); ok {
		t.Fatal("#1794 RED: the replay reached the tile without its ref's extras")
	}
}

// The page-1 retry of a widget reached with extras resolves with them, and hands
// the drain a job that still carries them.
func TestHandoff1794_TheRecollectionResolvesAndCollectsWithTheExtras(t *testing.T) {
	const ns, name = "krateo-system", "compositions-page-datagrid"
	paginationTestMu.Lock()
	t.Cleanup(paginationTestMu.Unlock)
	t.Cleanup(recollectDelayForTest(0))
	c := newApiRefPaginationCollector()
	job := fakeApiRefPaginationJob(ns, name)
	job.Extras = r1794Cur("EUR")
	job.Page1Res.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)["slice"].(map[string]any)["continue"] = false
	c.collect(job)

	prevFetch, prevResolve := paginationFetchPageFn, paginationResolvePageFn
	t.Cleanup(func() { paginationFetchPageFn, paginationResolvePageFn = prevFetch, prevResolve })
	paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result { return fetchOKResult(ns, name) }
	var got map[string]any
	paginationResolvePageFn = func(_ context.Context, o widgets.ResolveOptions) (*unstructured.Unstructured, error) {
		got = o.Extras
		return fakeContinuingPage1(), nil
	}
	recollectPendingApiRefPaginationJobs(context.Background(), c, nil)
	if got["currency"] != "EUR" {
		t.Fatalf("#1794 RED: the retry resolved page 1 with %v, want currency=EUR", got)
	}
	jobs := c.drain()
	if len(jobs) != 1 || jobs[0].Extras["currency"] != "EUR" {
		t.Fatalf("#1794 RED: the re-collected jobs are %+v, want one with currency=EUR", jobs)
	}
}
