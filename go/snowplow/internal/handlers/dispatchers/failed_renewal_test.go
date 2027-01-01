// failed_renewal_test.go: an answer says that it may be old when both the refresher and a
// person have tried in vain to renew it, and not before (cache/failed_renewal.go). On the #547
// harness, like refresh_retry_test.go: real informers, handler and refresher.
package dispatchers

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// frRefusePeople has every person's request fail, and not the refresher's (failCustomer fails
// that too, once the refresher is allowed).
func frRefusePeople(h *k547Harness) {
	gate := func(context.Context) error { return apierrors.NewUnauthorized("refused by the test") }
	h.custGate.Store(&gate)
}

func frCall() *httptest.ResponseRecorder {
	extras, _ := json.Marshal(k547Extras(k547Changed))
	u := "/call?apiVersion=" + url.QueryEscape(k547WidgetGVR.Group+"/"+k547WidgetGVR.Version) +
		"&resource=" + k547WidgetGVR.Resource + "&name=" + k547WName + "&namespace=" + k547WNS +
		"&extras=" + url.QueryEscape(string(extras))
	rec := httptest.NewRecorder()
	Widgets().ServeHTTP(rec, httptest.NewRequest("GET", u, nil).WithContext(k547ReqCtx(0)))
	return rec
}

// frRead is one read of alice's, whose digest must say old or not.
func frRead(t *testing.T, what, reason string, old bool) {
	t.Helper()
	rec := frCall()
	if got := k547Reason(rec.Body.Bytes()); rec.Code != 200 || got != reason {
		t.Fatalf("%s: code %d, %q; want %q", what, rec.Code, got, reason)
	}
	signsDigest(t, "RED: "+what, rec, old)
}

func frRests(t *testing.T) {
	t.Helper()
	if !k547WaitFor(t, 10*time.Second, "the person's revalidation", func() bool { return cache.DemandRevalidationsInFlight() == 0 }) {
		t.Fatal("SETUP: a revalidation still runs")
	}
}

// frPersonFailed waits until the request that a read has started has failed and is retried.
func frPersonFailed(t *testing.T, key string) {
	t.Helper()
	frRests(t)
	if !k547WaitFor(t, 5*time.Second, "the person's request", func() bool { return cache.StaleRetryHolds(key, cache.StaleRetryDemand) }) {
		t.Fatal("SETUP: the person's request did not join the retries")
	}
}

// frFireAll fires each retry that waits once, the oldest first. An answer can have two: the
// refresher's own, and that of a person's request.
func frFireAll(clock *cache.StaleRetryManualClock) {
	for range len(clock.Pending()) {
		clock.FireNext()
	}
}

// frHangs fires the oldest retry, which stays in its attempt until release. After that, fired
// is closed when it is through.
func frHangs(t *testing.T, h *k547Harness, clock *cache.StaleRetryManualClock, refreshers bool) (release func(), fired chan struct{}) {
	t.Helper()
	park := k740ParkDoomed(h, refreshers, 1)
	release, fired = sync.OnceFunc(func() { close(park.release[0]) }), make(chan struct{})
	t.Cleanup(func() { release(); rrThrough(t, fired) })
	go func() { defer close(fired); clock.FireNext() }()
	park.await(t, 0)
	return release, fired
}

func frRepaired(t *testing.T, h *k547Harness, key, reason string) {
	t.Helper()
	if !k547WaitFor(t, 10*time.Second, "the repair", func() bool { r, _ := h.residentReason(key); return r == reason }) {
		t.Fatal("SETUP: the person's request did not repair the answer")
	}
	frRests(t)
}

// Faults: a person's failure marks nothing; the digest is not marked; the mark outlives the
// repair; the refresher's failure alone counts, or a person's alone.
func TestFailedRenewal_TheAnswerSaysItWhenBothHaveFailed(t *testing.T) {
	for _, reads := range []bool{false, true} {
		name := "the refresher's retry fails first"
		if reads {
			name = "a person's request fails first"
		}
		t.Run(name, func(t *testing.T) {
			h, clock, key, _ := rrFailed(t, k547DenyBackground, true)
			h.failCustomer.Store(true)
			if reads {
				frRead(t, "the refresh has failed, and no retry yet", "v0", false)
				frPersonFailed(t, key)
				clock.FireNext()
			} else {
				clock.FireNext()
				frRead(t, "only the refresher's retry has failed", "v0", false)
				frPersonFailed(t, key)
			}
			frRead(t, "both have failed", "v0", true)
			frRests(t)
			frRead(t, "and it is read once more", "v0", true)
			frRests(t)

			h.failCustomer.Store(false)
			frRead(t, "the source is back, before the repair", "v0", true)
			frRepaired(t, h, key, "v1")
			frRead(t, "after the repair", "v1", false)
		})
	}
}

// The refresher may not read what the person may. Each change then takes one read of the page
// that it is asked for (refreshes_failed_renewal_test.go) and one of the new answer, and none of
// them says that it may be old.
//
// Fault: the refresher's failure alone counts.
func TestFailedRenewal_WhereOnlyAPersonCanRenewNoChangeSaysIt(t *testing.T) {
	h, clock, key, page := rrFailed(t, k547DenyBackground, true)
	old := "v0"
	for _, now := range []string{"v1", "v2", "v3"} {
		if now != "v1" { // rrFailed has made the first change
			h.update(k547Changed, now)
			if !k547WaitFor(t, 20*time.Second, "the failed refresh has a chain", func() bool {
				open, _ := cache.StaleRetryChainOpenForTest(key)
				_, _, stale := cache.KnownStale(key)
				return open && stale && k547Stat("queue_depth") == 0
			}) {
				t.Fatal("SETUP: the refresh of the next change did not fail")
			}
			h.endRefresherRetry(h.key(1, k547Changed)) // bob's
			k740AwaitWake(t, clock, "one chain is left")
			if !k547WaitFor(t, 5*time.Second, "the refresher rests", func() bool { return cache.RefreshesInFlightForTest() == 0 }) {
				t.Fatal("SETUP: the refresher does not rest")
			}
		}
		tries := h.custCalls.Load()
		clock.FireNext()
		frRead(t, "only the refresher's retry has failed", old, false)
		frRepaired(t, h, key, now)
		if n := h.custCalls.Load() - tries; n != 1 {
			t.Fatalf("RED: the change to %s took %d requests of the person, want one", now, n)
		}
		if n := rrEvents(page, key, time.Second); n != 1 {
			t.Fatalf("RED: the change to %s: the page heard %d events of a new answer, want one", now, n)
		}
		if len(clock.Pending()) != 0 {
			t.Fatalf("SETUP: a retry is still due after the change to %s", now)
		}
		old = now
	}
	frRead(t, "after the changes", old, false)
}

// Alice's request fails for a reason of hers, and is retried. The refresher could renew the
// answer: its own retries go on beside hers, and nothing is said before one of them has failed.
//
// Faults: her request takes the place of the refresher's retries; a person's failure alone counts.
func TestFailedRenewal_OnePersonsFailureDoesNotStandForTheRefresher(t *testing.T) {
	h, clock, key, _ := rrFailed(t, k547FailBackground, true)
	frRefusePeople(h)
	frRead(t, "the refresh has failed, and no retry yet", "v0", false)
	frPersonFailed(t, key)
	frRead(t, "only a person's request has failed", "v0", false)
	frPersonFailed(t, key)
	h.allowBackground.Store(true)
	frFireAll(clock)
	if r, _ := h.residentReason(key); r != "v1" {
		t.Fatalf("RED: the refresher could renew the answer, and it still holds %q after the first retry", r)
	}
	if loadDemandTemplate(key) != nil {
		t.Fatal("RED: the person's request is still kept")
	}
	frRead(t, "the first retry has renewed it", "v1", false)
}

// No request of a person's renews the shared shell of a widget: the refresher's own retry is
// enough.
//
// Fault: a person's failure is awaited for it.
func TestFailedRenewal_TheSharedShellNeedsNoPerson(t *testing.T) {
	h := newK547Harness(t, k547DenyBackground)
	clock := k740Clock(t)
	shell, _ := k740Shell(t, h)
	k740View(t, shell)
	read := func(what string, old bool) {
		t.Helper()
		rec := frCall()
		digest := rec.Header().Get(RefreshDigestHeader)
		if r := k547Reason(rec.Body.Bytes()); rec.Code != 200 || r != "v0" || digest == "" {
			t.Fatalf("SETUP: %s: code %d, %q, digest %q", what, rec.Code, r, digest)
		}
		if strings.HasSuffix(digest, readAsOldSuffix) != old {
			t.Fatalf("RED: %s: the digest is %q, says old: want %v", what, digest, old)
		}
		k740WaitSlotReleased(t, "the shell")
	}
	read("the refresh has failed, and no retry yet", false)
	k740AwaitWake(t, clock, "the first retry")
	if !k547WaitFor(t, 5*time.Second, "the refresher rests", func() bool { return cache.RefreshesInFlightForTest() == 0 }) {
		t.Fatal("SETUP: the refresher does not rest")
	}
	clock.FireNext()
	read("the shell's first retry has failed", true)
}

// A known-stale answer is under the store's lifetime again. One that is older is removed by its
// first retry, and the person then sees what the source says, not the old answer with a note.
//
// Fault: such an answer is kept.
func TestFailedRenewal_AnAnswerOlderThanItsLifetimeGoesWithTheFirstRetry(t *testing.T) {
	h, clock, key, page := rrFailed(t, k547DenyBackground, true)
	h.failCustomer.Store(true)
	store := cache.ResolvedCache()
	t.Cleanup(store.SetClockForTest(func() time.Time { return time.Now().Add(2 * time.Hour) }))
	if !store.Has(key) {
		t.Fatal("SETUP: the answer is gone before the retry")
	}
	clock.FireNext()
	if store.Has(key) {
		t.Fatal("RED: an answer older than its lifetime is still stored after its first retry")
	}
	if n := rrEvents(page, key, time.Second); n != 1 {
		t.Fatalf("RED: the answer was removed, and the page heard %d events, want one", n)
	}
	rec := frCall()
	if r, d := k547Reason(rec.Body.Bytes()), rec.Header().Get(RefreshDigestHeader); r == "v0" || strings.HasSuffix(d, readAsOldSuffix) {
		t.Fatalf("RED: the read after it gives the old answer (code %d, %q, digest %q)", rec.Code, r, d)
	}
	h.failCustomer.Store(false)
	frRead(t, "the source is back", "v1", false)
}

// What the reads of a failing answer cost. Those that come while an attempt runs share one more;
// each one that comes later starts its own.
//
// Fault: a read that comes while an attempt runs is forgotten.
func TestFailedRenewal_WhatItsReadsCost(t *testing.T) {
	h, clock, key, _ := rrFailed(t, k547DenyBackground, true)
	h.failCustomer.Store(true)
	clock.FireNext()
	tries := h.custCalls.Load()
	park := k740ParkDoomed(h, false, 1)
	h.get(0, k547Changed)
	park.await(t, 0)
	for range 5 {
		h.get(0, k547Changed)
	}
	if n := h.custCalls.Load() - tries; n != 1 {
		t.Fatalf("RED: %d attempts run at once, want one", n)
	}
	close(park.release[0])
	frPersonFailed(t, key)
	if n := h.custCalls.Load() - tries; n != 2 {
		t.Fatalf("RED: six reads at once started %d attempts, want 2", n)
	}
	for range 3 {
		h.get(0, k547Changed)
		frRests(t)
	}
	if n := h.custCalls.Load() - tries; n != 5 {
		t.Fatalf("RED: three more reads, one after the other, brought the attempts to %d, want 5: the documents say one for each", n)
	}
}

// Fault: every known-stale answer says it.
func TestFailedRenewal_AFailureThatTheFirstRetryRepairsIsNotSaid(t *testing.T) {
	h, clock, _, _ := rrFailed(t, k547FailBackground, true)
	h.failCustomer.Store(true)
	frRead(t, "the refresh has failed", "v0", false)
	frRests(t)
	h.failCustomer.Store(false)
	h.allowBackground.Store(true)
	clock.FireNext()
	frRead(t, "the first retry has repaired it", "v1", false)
}

// The refresher's own retry hangs, or waits in its line. The person's comes at its own time.
//
// Fault: a person's retry waits for the refresher's.
func TestFailedRenewal_APersonsRetryDoesNotWaitForTheRefreshers(t *testing.T) {
	h, clock, key, _ := rrFailed(t, k547DenyBackground, true)
	h.failCustomer.Store(true)
	h.get(0, k547Changed)
	frPersonFailed(t, key)
	release, fired := frHangs(t, h, clock, true)
	if d := k740AwaitWake(t, clock, "the person's retry"); d != time.Second {
		t.Fatalf("RED: the person's first retry waits %v, want 1 s", d)
	}
	h.failCustomer.Store(false)
	clock.FireNext()
	if r, _ := h.residentReason(key); r != "v1" {
		t.Fatalf("RED: the refresher's retry hangs, and the person's, which could renew the answer, was not tried: it holds %q", r)
	}
	release()
	rrThrough(t, fired)
	frRead(t, "both are through", "v1", false)
}

// Faults: the request stays while the refresher's own retry runs; it stays after the attempt
// that ran it as the page closed.
func TestFailedRenewal_ThePersonsRequestGoesWithTheLastPage(t *testing.T) {
	setup := func(t *testing.T) (*k547Harness, *cache.StaleRetryManualClock, string, func()) {
		h, clock, key, first := rrFailed(t, k547DenyBackground, true)
		last := k740ViewStream(t, key)
		h.failCustomer.Store(true)
		h.get(0, k547Changed)
		frPersonFailed(t, key)
		return h, clock, key, func() {
			t.Helper()
			first.Unsub()
			if loadDemandTemplate(key) == nil {
				t.Fatal("SETUP: the request has gone, and a page is still open")
			}
			last.Unsub()
		}
	}
	t.Run("while the refresher's own retry runs", func(t *testing.T) {
		h, clock, key, closePages := setup(t)
		frHangs(t, h, clock, true)
		closePages()
		if loadDemandTemplate(key) != nil || len(clock.Pending()) != 0 {
			t.Fatalf("RED: the last page has closed, and while the refresher's retry runs the person's request is kept (%v wait)", clock.Pending())
		}
	})
	t.Run("while it runs itself", func(t *testing.T) {
		h, clock, key, closePages := setup(t)
		clock.FireNext() // the refresher's own, the older of the two
		release, fired := frHangs(t, h, clock, false)
		closePages()
		release()
		rrThrough(t, fired)
		if loadDemandTemplate(key) != nil || len(clock.Pending()) != 0 {
			t.Fatalf("RED: the last page has closed, and the person's request is kept after the attempt that ran it (%v wait)", clock.Pending())
		}
	})
}

// A page that opens its stream anew drops the person's request that is retried. The refresher
// goes on: without it the page would say that its answer may be old, and nobody would try.
//
// Fault: a person's request takes the place of the refresher's retries.
func TestFailedRenewal_TheRetriesGoOnWhenThePageOpensItsStreamAgain(t *testing.T) {
	h, clock, key, page := rrFailed(t, k547DenyBackground, true)
	frRefusePeople(h)
	h.get(0, k547Changed)
	frPersonFailed(t, key)
	frFireAll(clock)
	page.Unsub()
	if loadDemandTemplate(key) != nil {
		t.Fatal("RED: the person's request is kept while no page is open")
	}
	h.allowBackground.Store(true)
	again := k740ViewStream(t, key)
	if n := len(clock.Pending()); n != 1 {
		t.Fatalf("RED: %d retries are due for the page that has come back, want one", n)
	}
	clock.FireNext()
	if r, _ := h.residentReason(key); r != "v1" {
		t.Fatalf("RED: the answer holds %q after the retry", r)
	}
	if n := rrEvents(again, key, time.Second); n != 1 {
		t.Fatalf("the page was told %d times, want once", n)
	}
}
