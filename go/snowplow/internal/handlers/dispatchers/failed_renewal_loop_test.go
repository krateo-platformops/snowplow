// failed_renewal_loop_test.go: the question to an open page (cache/failed_renewal.go) brings the
// read that renews the answer. It must not bring the next question as well.
package dispatchers

import (
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// The refresher is refused and the person is not. The page reads whenever it is asked, and each
// time the person's request takes so long that the refresher's next retry runs when it writes, and
// fails after it. Nothing changes. So one question renews the answer, and none follows.
//
// Fault: a window that a write has covered stays open when the refresh in flight fails.
func TestFailedRenewal_APersonWhoRenewsItEndsTheQuestions(t *testing.T) {
	h, clock, key, page := rrFailed(t, k547DenyBackground, true)
	notes := cache.NewWatchSignNotes(map[string]struct{}{key: {}}, map[string]struct{}{}).With(page)
	asked := func() bool { // as the handler of /refreshes looks
		select {
		case <-page.Renewals:
		default:
		}
		return len(notes.Due()) != 0
	}
	if asked() {
		t.Fatal("SETUP: the page is asked before any retry has failed")
	}
	// round is one question with all that it brings about. false: none comes.
	round := func() bool {
		t.Helper()
		if !k547WaitFor(t, 2*time.Second, "a retry of the refresher's", func() bool {
			return len(clock.Pending()) == 1 && cache.RefreshesInFlightForTest() == 0
		}) {
			return false
		}
		clock.FireNext()
		if !asked() {
			return false
		}
		person := k740ParkHealing(h, false, 1)
		writes := sync.OnceFunc(func() { close(person.release[0]) })
		t.Cleanup(writes)
		h.get(0, k547Changed)
		person.await(t, 0)
		release, fired := frHangs(t, h, clock, true)
		writes()
		frRepaired(t, h, key, "v1")
		release()
		rrThrough(t, fired)
		return true
	}
	if !round() {
		t.Fatal("SETUP: the refresher's retry has failed, and the page is not asked")
	}
	requests, more := h.custCalls.Load(), 0
	for more < 3 && round() {
		more++
	}
	if more != 0 {
		t.Fatalf("RED: a person has renewed the answer and nothing has changed, and the page was asked %d times more (the test stops at 3)", more)
	}
	if _, _, stale := cache.KnownStale(key); stale || asked() {
		t.Fatalf("RED: the answer is renewed, and it counts as old again (%v) or the page is asked", stale)
	}
	if open, _ := cache.StaleRetryChainOpenForTest(key); open || len(clock.Pending()) != 0 {
		t.Fatalf("RED: the answer is renewed, and its retries go on (%v wait)", clock.Pending())
	}
	if n := rrEvents(page, key, time.Second); n != 1 {
		t.Fatalf("RED: the page heard %d events of a new answer, want one", n)
	}
	frRead(t, "after all that", "v1", false)
	if n := h.custCalls.Load() - requests; n != 0 {
		t.Fatalf("RED: %d more requests of the person for an answer that is up to date", n)
	}
}
