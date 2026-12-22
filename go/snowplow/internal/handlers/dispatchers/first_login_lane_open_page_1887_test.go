package dispatchers

// first_login_lane_open_page_1887_test.go — #1887 and #1907 together, the ORDINARY
// case: a full store in which somebody has a quiet page open. The sign-in's first
// page is prepared AND the open page keeps its cells. On #1907 alone it must fail.

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestLane1887_ASignInOnAFullStoreSparesAnOpenPage(t *testing.T) {
	const bound, open = 200, 3
	env := f1884Setup(t, bound, "newbie")
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)
	f1884Fill(t, env, bound, "newbie")
	page := map[string]struct{}{}
	for i := 0; i < open; i++ { // the oldest cells of the store
		page[f1884Old(i)] = struct{}{}
	}
	tab := cache.SubscribeRefreshStreamAs(cache.StaleSubject("reader"), page)
	defer tab.Unsub()

	l1646Login(t, env, "newbie")
	f1884LaneDone(t, 1)
	if laneRejected.Load() != 0 || laneCompleted.Load() != 1 {
		t.Fatalf("rejected=%d completed=%d handed_back=%d", laneRejected.Load(), laneCompleted.Load(), laneHandedBack.Load())
	}
	ctx := l262CustomerCtx("newbie", []string{l262Group})
	for _, e := range env.landing {
		if rec := l1646Serve(env, ctx, e); rec.Code != 200 || rec.Header().Get(ServeOutcomeHeader) == serveOutcomeNames[serveOutcomeCold] {
			t.Errorf("RED: %s: %d, outcome %q", e.Name, rec.Code, rec.Header().Get(ServeOutcomeHeader))
		}
	}
	for k := range page {
		if !cache.ResolvedCache().Has(k) {
			t.Errorf("RED: %s, which an open page watches, was displaced", k)
		}
	}
	if cache.ResolvedCache().Has(f1884Old(open)) {
		t.Error("PRECONDITION: nothing was displaced, so nothing was tested")
	}
}
