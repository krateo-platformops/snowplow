package apiref

// ra_full_list_pinned_records_1884_test.go — #1884: storing a pinned full list drops the
// records its resolve did not make. The record of the RESTAction itself is one it made.

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestRAFullList1884_ThePinnedListKeepsTheRecordOfItsRESTAction(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_RAFULLLIST_PIN_BYTES", "0") // every full list is pinned
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	newF6Watcher(t, f6BuildFixture()...)
	const raName = "compositions-panels-1884"
	raKey := raKey375(raName)
	cache.Deps().Record(context.Background(), raKey, g375Dep, "ns", "of-an-earlier-answer")

	var calls atomic.Int64
	base := stubResolveRA(t, panelDict(40), &calls)
	resolve := func(rctx context.Context, perPage, page int) (map[string]any, error) {
		if perPage == 0 {
			cache.Deps().Record(rctx, cache.L1KeyFromContext(rctx), g375Dep, "ns", "thing")
		}
		return base(rctx, perPage, page)
	}
	if _, _, err := raFullListServe(ctxWithUser(t), gvr(), "krateo-system", raName, ra(raSliceJQ), 10, 1, nil, resolve); err != nil {
		t.Fatal(err)
	}
	if e, ok := cache.ResolvedCache().GetNoTouch(raKey); !ok || !e.Pinned {
		t.Fatal("PRECONDITION: the full list is not stored and pinned")
	}
	got := map[string]bool{}
	for _, dk := range cache.Deps().EdgesUnder(raKey) {
		got[dk.Name] = true
	}
	if len(got) != 2 || !got[raName] || !got["thing"] {
		t.Fatalf("RED: the list was read from its RESTAction and one object, the register has %v", got)
	}
}
