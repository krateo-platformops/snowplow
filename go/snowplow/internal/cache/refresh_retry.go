// refresh_retry.go: a refresh that has failed is tried again while a page shows its cell.
//
// It is for a refresh that fails for good while a page is open (the budget is used up, a
// refusal, a stage that failed): the page then hears of the new content without a new read.
//
// The retries are a chain of the cell's (stale_retry.go): its steps, its rule that somebody
// must be viewing the cell, its end when the page closes. An attempt here is one refresh,
// under the cell's own identity, on the chain's goroutine. It takes no worker. It waits until
// a core is free after people, refreshes and the attempts that run already, but at most 5 s
// once it is at the head of the line (admitAttempt); then it starts all the same. No refresh of
// another answer waits for it, however long it hangs. A change to the SAME answer does: it is
// refreshed when the running attempt has ended, up to 5 minutes later by default
// (DemandRevalidationDeadline). The page is told by the write itself, and only if the answer
// has changed, or if it had been told that the retries fail. When an attempt has failed the page
// may be asked to read, so that a person's request tries as well (failed_renewal.go).
//
// A person's request is retried by the cell's other chain, which knows nothing of this line.
package cache

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// retryWhileWatched opens key's chain when the dequeue that has just settled its window,
// and took dur, left the cell known-stale. If that chain still retries the cell, it goes on.
//
// An apistage cell has none: no page can name it, and what is built from it is marked by the
// same change and has its own.
func (r *refresher) retryWhileWatched(key string, entry *ResolvedEntry, dur time.Duration) {
	if entry == nil || entry.Inputs == nil || entry.Inputs.CacheEntryClass == CacheEntryClassApistage {
		return
	}
	if stale, _ := knownStaleRetryState(key); !stale {
		return
	}
	by := refresherRenews
	if IsIdentityFreeClass(entry.Inputs.CacheEntryClass) {
		by = everybodyRenews // no request of a person's ever renews it
	}
	StaleRetryFailed(key, StaleRetryGenuine, dur, StaleRetrySpec{
		Source:     StaleRetryBackground,
		Attempt:    func(ctx context.Context) StaleRetryOutcome { return r.retryRefresh(ctx, key, by) },
		Dependents: func() []string { return []string{key} },
		StillStale: func() (bool, bool) { return knownStaleRetryState(key) },
	})
}

// attemptLine holds back every waiting attempt but one: thousands of chains can wake in the
// same second, and the admission wakes all that wait in it whenever a core changes hands.
var attemptLine sync.Mutex

// admitAttempt holds an attempt until a core is free, after people, refreshes and the attempts
// that run already, but at most refresherYieldMaxParked (5 s) once it is at the head of the
// line. The attempts wait in line, one of them in the admission.
func (r *refresher) admitAttempt(ctx context.Context) (release func()) {
	attemptLine.Lock()
	defer attemptLine.Unlock()
	return r.admit(ctx, false, true)
}

// retryRefresh is one attempt. It needs no trigger set: a content cell that is known-stale,
// or whose object has changed since it was read, is no input for anybody (KnownStaleReadThrough,
// AcceptContentCopy). by says for whom it counts when it fails (failed_renewal.go).
func (r *refresher) retryRefresh(ctx context.Context, key string, by renewers) StaleRetryOutcome {
	defer r.admitAttempt(ctx)() // before the key is claimed: a change must not wait for this line
	if !HasRefreshSubscriber(key) {
		return StaleRetryGenuine // the page closed while the attempt waited: the chain sees it
	}
	if !r.claimIdle(key) {
		return StaleRetryGenuine // a dequeue refreshes the cell now
	}
	defer r.releaseInFlight(key)
	if stale, _ := knownStaleRetryState(key); !stale {
		return StaleRetryGenuine // the chain looks itself, and ends
	}
	t0, open := r.beginWindow(key)
	if !open {
		return StaleRetryGenuine
	}
	// No request stands behind an attempt, so its log is the process's own. Without one in the
	// context each question about rights writes a DEBUG line to stderr, whatever the log level.
	ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(slog.Default()))
	ctx, cancel := context.WithTimeout(ctx, DemandRevalidationDeadline())
	defer cancel()
	ctx, o := withRefreshOutcome(ctx, key)
	err := RunRefreshNow(ctx, key)
	if o.accepted.Load() {
		knownStaleRevalidationFresh.Add(1)
		r.settleDequeue(key, t0, true, o)
		return StaleRetryFresh
	}
	knownStaleRevalidationFail.Add(1)
	r.windowContinue(key, t0) // counted as failed when the chain began
	if !o.refused.Load() {
		noteRenewalFailed(key, t0, by)
	}
	if err != nil {
		// Not a warning: the failure that began the chain was one.
		slog.DebugContext(ctx, "refresher.retry_failed",
			slog.String("subsystem", "cache"),
			slog.String("key_hash", key),
			redact.UpstreamErr(err),
		)
	}
	// The object itself is gone: the refresher's budget proves that, and evicts the cell. And
	// a cell that somebody else wrote meanwhile has an ordinary window again if it may have
	// changed after that write began to read, or if that was given a part known to be old. Such
	// a window always has its refresh pending. Else that write has closed the window
	// (dirtyStamp.covered), and nothing is left to do.
	if s, open := dirtyStampFor(key); open && s.stale == knownStaleNone || errors.Is(err, ErrSelfObjectGone) {
		r.enqueueRevalidation(key)
	}
	return StaleRetryGenuine
}

// claimIdle is claimInFlight for work that is in no queue: when a dequeue refreshes key now,
// it leaves nothing behind that would refresh key once more after it.
func (r *refresher) claimIdle(key string) bool {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	if _, busy := r.inFlightKeys[key]; busy {
		return false
	}
	r.inFlightKeys[key] = false
	return true
}

// RefreshesInFlightForTest is the number of keys being refreshed by a dequeue or an
// attempt. Production MUST NOT use it.
func RefreshesInFlightForTest() int {
	r := refresherPeek()
	if r == nil {
		return 0
	}
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	return len(r.inFlightKeys)
}
