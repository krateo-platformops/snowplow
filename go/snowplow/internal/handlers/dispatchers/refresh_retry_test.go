// refresh_retry_test.go: a page is open, its cell's refresh fails for good, the source comes
// back, and nobody reads and nothing changes any more. The page must hear of the new content
// once (cache/refresh_retry.go). On the #547 harness: real informers, handler, refresher and
// stream; the chain's clock is moved by hand.
package dispatchers

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// rrFailed stores alice's cell, opens her page on it (watched) and changes the composition
// while the refresher cannot read it. bob's cell fails too; its chain is ended.
func rrFailed(t *testing.T, mode k547Mode, watched bool) (*k547Harness, *cache.StaleRetryManualClock, string, cache.RefreshStream) {
	t.Helper()
	h := newK547Harness(t, mode)
	clock := k740Clock(t)
	h.warm()
	key := h.key(0, k547Changed)
	var page cache.RefreshStream
	if watched {
		page = k740ViewStream(t, key)
	}
	h.update(k547Changed, "v1")
	for k := range k547Cohorts {
		ck := h.key(k, k547Changed)
		if !k547WaitFor(t, 30*time.Second, "the failed refresh has a chain", func() bool {
			open, _ := cache.StaleRetryChainOpenForTest(ck)
			return open && k547Stat("queue_depth") == 0
		}) {
			t.Fatal("RED: the refresh failed for good and nothing will try again")
		}
	}
	cache.StaleRetryEnd(h.key(1, k547Changed))
	if r, _ := h.residentReason(key); r != "v0" {
		t.Fatalf("PRECONDITION: the cell holds the old answer, has %q", r)
	}
	k740AwaitWake(t, clock, "one chain is left")
	// The dequeue that opened the chain lets the key go a moment later.
	if !k547WaitFor(t, 5*time.Second, "the refresher rests", func() bool { return cache.RefreshesInFlightForTest() == 0 }) {
		t.Fatal("PRECONDITION: the refresher rests")
	}
	return h, clock, key, page
}

func rrEvents(page cache.RefreshStream, key string, within time.Duration) (n int) {
	end := time.After(within)
	for {
		select {
		case k := <-page.Keys:
			if k == key {
				n++
			}
		case <-end:
			return n
		}
	}
}

func TestRefreshRetry_AnOpenPageHearsOnceWhenTheSourceIsBack(t *testing.T) {
	for name, mode := range map[string]k547Mode{"refused at once (403)": k547DenyBackground, "the source fails (500)": k547FailBackground, "a stage failed": k547StageErrorBackground} {
		t.Run(name, func(t *testing.T) {
			h, clock, key, page := rrFailed(t, mode, true)
			reads, tries := h.custCalls.Load(), h.bgCalls.Load()
			for i, want := range []time.Duration{1, 2, 4, 8, 16, 32} {
				if d := k740AwaitWake(t, clock, "the next attempt"); d != want*time.Second {
					t.Fatalf("attempt %d waits %v, want %v s", i+1, d, int(want))
				}
				n := h.bgCalls.Load()
				clock.FireNext()
				if got := h.bgCalls.Load() - n; got != 1 {
					t.Fatalf("RED: attempt %d resolved the cell %d times, want once", i+1, got)
				}
			}
			if n := rrEvents(page, key, 300*time.Millisecond); n != 0 {
				t.Fatalf("the page heard %d events while nothing new was stored", n)
			}
			if got := h.bgCalls.Load() - tries; got != 6 {
				t.Fatalf("RED: six attempts resolved the cell %d times", got)
			}
			if _, _, ks := cache.KnownStale(key); !ks {
				t.Fatal("while the attempts fail the cell stays known-stale")
			}

			h.allowBackground.Store(true) // the source is back
			clock.FireNext()
			if r, _ := h.residentReason(key); r != "v1" {
				t.Fatalf("RED: the cell holds %q after the source came back", r)
			}
			if n := rrEvents(page, key, time.Second); n != 1 {
				t.Fatalf("RED: the page heard %d events, want exactly one", n)
			}
			if open, _ := cache.StaleRetryChainOpenForTest(key); open || len(clock.Pending()) != 0 {
				t.Fatal("the chain did not end with the new content")
			}
			if _, _, ks := cache.KnownStale(key); ks || h.custCalls.Load() != reads {
				t.Fatalf("known-stale %v, %d reads of a person: want neither", ks, h.custCalls.Load()-reads)
			}
		})
	}
}

func TestRefreshRetry_NobodyWatchesNoAttempt_AnOpeningPageGetsOneAtOnce(t *testing.T) {
	h, clock, key, _ := rrFailed(t, k547DenyBackground, false)
	n := h.bgCalls.Load()
	clock.FireNext()
	if h.bgCalls.Load() != n || len(clock.Pending()) != 0 {
		t.Fatalf("RED: %d attempts for nobody, pending %v", h.bgCalls.Load()-n, clock.Pending())
	}
	h.allowBackground.Store(true)
	page := k740ViewStream(t, key) // a page that comes back without a read (its stream was cut)
	if d := k740AwaitWake(t, clock, "the attempt for the page"); d != 0 {
		t.Fatalf("the attempt waits %v, want none", d)
	}
	clock.FireNext()
	if r, _ := h.residentReason(key); r != "v1" || rrEvents(page, key, time.Second) != 1 {
		t.Fatalf("RED: the cell holds %q, or the page did not hear exactly once", r)
	}
}

func TestRefreshRetry_TheChainStopsWithThePage(t *testing.T) {
	h, clock, _, page := rrFailed(t, k547DenyBackground, true)
	clock.FireNext()
	k740AwaitWake(t, clock, "the second attempt")
	n := h.bgCalls.Load()
	page.Unsub()
	if p := clock.Pending(); len(p) != 0 || h.bgCalls.Load() != n {
		t.Fatalf("RED: the page is closed and an attempt still waits (%v)", p)
	}
}

// A change while an attempt runs is not lost. The attempt takes neither a worker nor a core from a refresh.
func TestRefreshRetry_AChangeDuringAnAttemptIsRefreshedAfterIt(t *testing.T) {
	h, clock, key, page := rrFailed(t, k547DenyBackground, true)
	InstallRefresherCustomerSignal() // without it nothing asks for a core
	t.Cleanup(func() { cache.SetCustomerDemandHook(nil); cache.SetCustomerInflightHook(nil) })
	park := k740ParkDoomed(h, true, 1)
	fired := make(chan struct{})
	go func() { defer close(fired); clock.FireNext() }()
	park.await(t, 0)
	if n, _ := cache.RefreshAdmissionForTest(); n != 0 || cache.RetryAttemptsRunningForTest() != 1 {
		t.Errorf("RED: %d cores count as a refresh's and %d as an attempt's, want 0 and 1", n, cache.RetryAttemptsRunningForTest())
	}
	h.allowBackground.Store(true)
	h.update(k547Changed, "v2")
	if !k547WaitFor(t, 10*time.Second, "bob's cell, by the refresher", func() bool {
		r, _ := h.residentReason(h.key(1, k547Changed))
		return r == "v2"
	}) {
		t.Fatal("RED: an attempt that hangs keeps other cells waiting")
	}
	close(park.release[0]) // this attempt fails: it read before the change
	<-fired
	if !k547WaitFor(t, 10*time.Second, "the change", func() bool { r, _ := h.residentReason(key); return r == "v2" }) {
		t.Fatal("RED: the change that came during the attempt was lost")
	}
	if n := rrEvents(page, key, time.Second); n != 1 {
		t.Fatalf("the page heard %d events, want one", n)
	}
	if !k547WaitFor(t, 5*time.Second, "the chain's end", func() bool {
		open, _ := cache.StaleRetryChainOpenForTest(key)
		return !open && len(clock.Pending()) == 0
	}) {
		t.Fatal("the chain did not end with the new content")
	}
}

// People use every core, the attempt waits for one, and the page closes: nothing is tried.
func TestRefreshRetry_ThePageClosesWhileTheAttemptWaits(t *testing.T) {
	h, clock, _, page := rrFailed(t, k547DenyBackground, true)
	var people atomic.Int64
	people.Store(int64(runtime.GOMAXPROCS(0)))
	cache.SetCustomerDemandHook(func() int { return int(people.Load()) })
	t.Cleanup(func() { cache.SetCustomerDemandHook(nil) })
	n := h.bgCalls.Load()
	fired := make(chan struct{})
	go func() { defer close(fired); clock.FireNext() }()
	if !k547WaitFor(t, 3*time.Second, "the attempt waits for a core", func() bool { _, waiting := cache.RefreshAdmissionForTest(); return waiting == 1 }) {
		t.Fatal("RED: the attempt does not wait for a core")
	}
	page.Unsub()
	people.Store(0)
	cache.NoteCustomerDemandChanged()
	<-fired
	if got := h.bgCalls.Load() - n; got != 0 {
		t.Fatalf("RED: %d attempts for a page that has closed", got)
	}
}

// The chain takes a person's own request when a read brings one, a later failure of the
// refresher leaves that request in it, and the request goes when the cell is repaired.
func TestRefreshRetry_ItLivesWithAPersonsOwnRequest(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the person's read fails first: %v", fails), func(t *testing.T) {
			h, clock, key, _ := rrFailed(t, k547DenyBackground, true)
			h.failCustomer.Store(fails)
			h.get(0, k547Changed) // served the old answer; starts a revalidation as this person
			if !k547WaitFor(t, 10*time.Second, "the person's revalidation", func() bool { return cache.DemandRevalidationsInFlight() == 0 }) {
				t.Fatal("the revalidation did not settle")
			}
			want := "v1"
			if fails {
				if !k547WaitFor(t, 5*time.Second, "the person's chain", func() bool { return cache.StaleRetryHolds(key, cache.StaleRetryDemand) }) {
					t.Fatal("the failed revalidation did not join the chain")
				}
				want = "v2"
				drops := k547Stat("dirty_ended_unfresh_dropped")
				h.update(k547Changed, want) // the refresher fails once more
				if !k547WaitFor(t, 10*time.Second, "both refreshes fail", func() bool {
					return k547Stat("dirty_ended_unfresh_dropped")-drops >= int64(len(k547Cohorts)) && k547Stat("queue_depth") == 0
				}) {
					t.Fatal("PRECONDITION: the refresher failed again")
				}
				h.endRefresherRetry(h.key(1, k547Changed))
				if !cache.StaleRetryHolds(key, cache.StaleRetryDemand) {
					t.Fatal("RED: the refresher's failure put out the person's request")
				}
				h.failCustomer.Store(false)
				clock.FireNext()
			}
			if !k547WaitFor(t, 5*time.Second, "the repair", func() bool {
				r, _ := h.residentReason(key)
				open, _ := cache.StaleRetryChainOpenForTest(key)
				return r == want && !open && loadDemandTemplate(key) == nil
			}) {
				r, _ := h.residentReason(key)
				open, _ := cache.StaleRetryChainOpenForTest(key)
				t.Fatalf("RED: the cell holds %q, a chain is open: %v, the person's request is still kept: %v", r, open, loadDemandTemplate(key) != nil)
			}
		})
	}
}
