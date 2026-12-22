package dispatchers

// first_login_lane_crowded_1887_test.go — #1887 and #1907 together: a sign-in on a store
// in which every cell is watched.

import (
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// The lane is background work, so it takes no watched cell: its builds are not stored.
// The person's own requests then take their places from who watches the most, who is
// told. KNOWN COST, only where as many cells are watched as the store holds: the lane
// builds the page for nothing, each cell twice, because a refused seed is tried once
// more (#394: it takes the refusal for a cell removed meanwhile); a second refusal is no
// error there, so the sign-in counts as completed.
func TestLane1887_ASignInOnAnAllWatchedStoreIsServedByItsOwnRequests(t *testing.T) {
	const bound = 60
	env := f1884Setup(t, bound, "newbie")
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)
	f1884Fill(t, env, bound, "newbie")
	all := map[string]struct{}{}
	for i := 0; i < bound; i++ {
		all[f1884Old(i)] = struct{}{}
	}
	heavy := cache.SubscribeRefreshStreamAs(cache.StaleSubject("heavy"), all)
	defer heavy.Unsub()

	l1646Login(t, env, "newbie")
	f1884LaneDone(t, 1)
	if laneHandedBack.Load() != 0 || laneCompleted.Load() != 1 || laneRejected.Load() != 0 {
		t.Fatalf("handed_back=%d completed=%d rejected=%d, want 0 1 0", laneHandedBack.Load(), laneCompleted.Load(), laneRejected.Load())
	}
	ctx := l262CustomerCtx("newbie", []string{l262Group})
	if w := l1646Warm(t, ctx, env.landing); w != 0 {
		t.Fatalf("RED: the lane stored %d cells in place of watched ones", w)
	}
	for k := range all {
		if !cache.ResolvedCache().Has(k) {
			t.Fatalf("RED: the lane displaced %s, which an open page watches", k)
		}
	}
	for _, e := range env.landing {
		if n := env.resolvesOf(l1646Name(e)); n < 1 || n > 2 {
			t.Errorf("RED: the lane built %s %d times, want 1 or 2", e.Name, n)
		}
	}

	for _, e := range env.landing {
		if rec := l1646Serve(env, ctx, e); rec.Code != 200 {
			t.Fatalf("%s: %d %s", e.Name, rec.Code, rec.Body.String())
		}
	}
	if w := l1646Warm(t, ctx, env.landing); w != len(env.landing) {
		t.Errorf("RED: %d/%d cells of the person's own requests were stored", w, len(env.landing))
	}
	if n := cache.ResolvedCache().Len(); n != bound {
		t.Errorf("%d cells in a store of %d", n, bound)
	}
	select {
	case <-heavy.Keys:
	case <-time.After(5 * time.Second):
		t.Error("RED: a page lost a cell and was not told")
	}
}
