// marks_count_memo_test.go — pages that share one cut of a stored full list: the first one
// computes it and every other one takes it over, and what holds for the first holds for all of
// them. If the full list was not refreshed yet, none of them looked at the change
// (cache/marks_check.go).
package apiref

import (
	"context"
	"reflect"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// Through the real Resolve, with both memories that pass an answer on: the one of the
// refresher and the one of a sign-in.
func TestMarksCheck_EveryPageOfOneCutOfAnOlderFullListIsUndecided(t *testing.T) {
	const raName = "ra-marks-memo"
	pages := []string{"L1_marks_memo_a", "L1_marks_memo_b", "L1_marks_memo_c"}
	n := uint64(len(pages))
	for _, c := range []struct {
		name      string
		signIn    bool
		pageFirst bool
		want      map[string]uint64
	}{
		{"the refresher, the pages first", false, true, map[string]uint64{"refreshes_total": n, "undecided_older_copy": n}},
		{"the refresher, the full list first", false, false, map[string]uint64{"refreshes_total": n, "same": n}},
		{"a sign-in, the pages first", true, true, map[string]uint64{"refreshes_total": n, "undecided_older_copy": n}},
		{"a sign-in, the full list first", true, false, map[string]uint64{"refreshes_total": n, "same": n}},
	} {
		t.Run(c.name, func(t *testing.T) {
			newI912Harness(t, edge3RAUnstructured(edge3BackingNS, raName))
			t.Cleanup(cache.ResetDepsForTest)
			store, d := cache.ResolvedCache(), cache.Deps()
			d.SetStore(store)
			marker := "OLD"
			resolve := edge3StubResolveRA(t, &marker, edge3BackingGVR())
			base := f6CtxWithUser(t, "admin", []string{"system:masters"})
			raIn := f6KeyInputs(gvr().Group, gvr().Version, gvr().Resource, edge3BackingNS, raName, "C:crb-a-f6-uid", nil)
			raKey := cache.ComputeKey(raIn)
			fullList := func() {
				t.Helper()
				ctx := cache.WithL1KeyContext(base, raKey)
				gen := store.CaptureGen(raKey)
				full, err := resolve(ctx, 0, 0)
				if err != nil {
					t.Fatalf("SETUP: the full list: %v", err)
				}
				in := raIn
				if !store.PutResolvedIfGen(ctx, fixtureStoreVerdict, raKey, &cache.ResolvedEntry{RawJSON: edge3MustJSON(t, full), Inputs: &in}, gen) {
					t.Fatal("SETUP: the store refused the full list")
				}
			}
			page := func(ctx context.Context, key string) {
				t.Helper()
				ctx = cache.WithL1KeyContext(ctx, key)
				ctx, _ = cache.WithExternalTouchedSink(ctx)
				ctx, _ = cache.WithStageErrorSink(ctx)
				ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
				gen := store.CaptureGen(key)
				body, err := Resolve(ctx, ResolveOptions{PerPage: 5, Page: 1, ApiRef: templatesv1.ObjectReference{
					Reference: templatesv1.Reference{Name: raName, Namespace: edge3BackingNS}, Resource: "restactions", APIVersion: "templates.krateo.io/v1"}})
				if err != nil {
					t.Fatalf("SETUP: %s: %v", key, err)
				}
				if !store.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: edge3MustJSON(t, body), Inputs: edge3WidgetInputs(key)}, gen) {
					t.Fatalf("SETUP: the store refused %s", key)
				}
			}

			fullList()
			cache.RecordSliceability(raKey, seedFullListShape(gvr(), edge3BackingNS, raName, ra(raSliceJQ)), true)
			d.Record(context.Background(), raKey, gvr(), edge3BackingNS, raName)
			for _, key := range pages {
				page(base, key)
			}
			if marked := d.OnUpdate(edge3BackingGVR(), edge3BackingNS, "x"); marked != len(pages)+1 {
				t.Fatalf("SETUP: the change marked %d parts, want the pages and their full list (%d)", marked, len(pages)+1)
			}
			for _, key := range pages {
				cache.MarkLeftOutForTest(key, edge3BackingGVR())
			}
			if !c.pageFirst {
				fullList()
			}

			memo := cache.NewSeedResolveMemo()
			refresher := cache.WithSeedResolveMemo(base, memo)
			if c.signIn {
				t.Cleanup(cache.ResetLearnedIdentitiesForTest)
				cache.ObserveLiveIdentity("admin", []string{"system:masters"}, time.Now().Add(time.Hour))
				cache.SetFirstLoginLaneOwned(cache.LearnedClassKey("admin", []string{"system:masters"}), true)
				share := cache.OpenFirstLoginShare("admin", []string{"system:masters"})
				t.Cleanup(share.Close)
				refresher = cache.WithFirstLoginShare(base, share)
			}
			cuts, taken := cache.RAFullListServeSnapshot().Hit, cache.FirstLoginLaneStatsSnapshot().SharedTakenOver
			for _, key := range pages {
				ctx, end := cache.BeginMarksCheckForTest(refresher, key)
				page(ctx, key)
				end()
			}
			if got := cache.RAFullListServeSnapshot().Hit - cuts; got != 1 {
				t.Fatalf("SETUP: the full list was cut %d times, want once for all the pages", got)
			}
			hits, _ := memo.Stats()
			if c.signIn {
				hits = cache.FirstLoginLaneStatsSnapshot().SharedTakenOver - taken
			}
			if hits != n-1 {
				t.Fatalf("SETUP: %d pages took the cut over, want %d", hits, n-1)
			}
			if got := cache.MarksCheckForTest(); !reflect.DeepEqual(got, c.want) {
				t.Errorf("RED: %v, want %v", got, c.want)
			}
		})
	}
}
