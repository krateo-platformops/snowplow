package cache

// failed_renewal_test.go: which failures count, what an open page is owed when an answer may
// be old for two reasons, and that both ends of the state reach the stream.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
)

// failedCell is a stored answer whose refresh has failed, and a page open on it. The clock of
// its retries stands still.
func failedCell(t *testing.T) (c *ResolvedCacheStore, key string, page RefreshStream, t0 time.Time) {
	t.Helper()
	CompleteRBACSnapshotForTest(t) // #1233: without one the store takes nothing
	withRefreshLayer(t)
	resetStaleRetryForTest()
	SetStaleRetryClockForTest(NewStaleRetryManualClockForTest())
	t.Cleanup(func() { resetStaleRetryForTest(); SetStaleRetryClockForTest(nil) })
	c, key, _, _, _ = k734KnownStaleCell(t)
	waitFor(t, 5*time.Second, "the refresher rests", func() bool { return RefreshesInFlightForTest() == 0 })
	page = SubscribeRefreshStream(map[string]struct{}{key: {}})
	t.Cleanup(page.Unsub)
	t0, _, _ = KnownStale(key)
	return c, key, page, t0
}

func wakes(page RefreshStream) bool {
	select {
	case <-page.Renewals:
		return true
	default:
		return false
	}
}

// notesOf are the notes of a stream that opens on key.
func notesOf(page RefreshStream, key string, told map[string]struct{}) *WatchSignNotes {
	return NewWatchSignNotes(map[string]struct{}{key: {}}, told).With(page)
}

// nextChange marks key as changed once more. The mark counts only when the sequence of the
// changes has moved, as it does with every real one.
func nextChange(t *testing.T, key string) {
	t.Helper()
	before, _ := dirtyStampFor(key)
	seq := depEventSeq.Add(1)
	refresherSingleton().markDirty(key, windowNow())
	if s, ok := dirtyStampFor(key); before == nil || !ok || s == before || s.seq < seq {
		t.Fatal("SETUP: the next change has not marked the answer")
	}
}

func TestFailedRenewal_WhichFailuresCount(t *testing.T) {
	_, key, page, t0 := failedCell(t)
	r := refresherSingleton()
	notes := notesOf(page, key, map[string]struct{}{})
	asked := func() int { wakes(page); return len(notes.Due()) }
	if n := asked(); n != 0 {
		t.Fatalf("RED: the page is told %d times when it opens, and no retry has failed", n)
	}
	fails := errors.New("the source does not answer")
	attempt := func(fn func(ctx context.Context) error) {
		t.Helper()
		RegisterRefreshFunc("widgets", func(ctx context.Context, _ string, _ ResolvedKeyInputs) error { return fn(ctx) })
		if out := r.retryRefresh(context.Background(), key, refresherRenews); out != StaleRetryGenuine {
			t.Fatalf("SETUP: the attempt ended with %v", out)
		}
	}
	quiet := func(what string) {
		t.Helper()
		if renewalFails(key) || wakes(page) {
			t.Fatalf("RED: %s counts as a renewal that keeps failing", what)
		}
	}
	quiet("the failed refresh alone")
	attempt(func(ctx context.Context) error { NoteRefreshWrite(ctx, key, false); return nil })
	quiet("a write that was refused because something newer was stored")
	noteRenewalFailed(key, t0.Add(-time.Second), everybodyRenews)
	quiet("a retry for an earlier failure")
	NoteRefreshDecline(key, "uaf", true)
	noteRenewalFailed(key, t0, everybodyRenews)
	quiet("a failure of an answer that no refresh can replace")
	clearRefreshSuppression(key)

	attempt(func(context.Context) error { return fails })
	if renewalFails(key) {
		t.Fatal("RED: a retry of the refresher's that a person's request may still repair counts as a renewal that keeps failing")
	}
	if n := asked(); n != 1 {
		t.Fatalf("RED: the refresher's retry has failed, and the page was asked %d times to read, want once", n)
	}
	attempt(func(context.Context) error { return fails })
	nextChange(t, key)
	attempt(func(context.Context) error { return fails })
	if n := asked(); n != 0 {
		t.Fatalf("RED: the page was asked %d times more for the next failures and the next change", n)
	}
	NotePersonsRenewalFailed(key, t0)
	if !renewalFails(key) || !wakes(page) {
		t.Fatal("RED: a person's request has failed as well, and that is not said")
	}
	if got := page.TakeRenewals(); len(got) != 1 || got[key] {
		t.Fatalf("the stream has kept %v, want the key, and not that it ended", got)
	}
	if got := page.TakeRenewals(); len(got) != 0 {
		t.Fatalf("the stream gives %v a second time", got)
	}
	attempt(func(context.Context) error { return fails })
	NotePersonsRenewalFailed(key, t0)
	if wakes(page) {
		t.Fatal("RED: the page is woken once more for the next failure")
	}
	nextChange(t, key)
	if !renewalFails(key) {
		t.Fatal("RED: a new change alone ends it")
	}
}

// The most common course of a long failure: something changes again, and the refresh of that
// fails as well, before any retry.
//
// Fault: the refresh that fails next forgets who has tried.
func TestFailedRenewal_TheNextRefreshThatFailsTooChangesNothing(t *testing.T) {
	_, key, page, t0 := failedCell(t)
	noteRenewalFailed(key, t0, everybodyRenews)
	notes := notesOf(page, key, map[string]struct{}{})
	if got := notes.Due(); len(got) != 1 {
		t.Fatalf("SETUP: the page is told %v at its first look, want the key", got)
	}
	wakes(page)
	nextChange(t, key)
	r := refresherSingleton()
	if at, open := r.beginWindow(key); !open || !at.Equal(t0) {
		t.Fatal("SETUP: the refresh of the next change has no window")
	}
	r.windowUnfresh(key, t0, unfreshDropped, knownStaleNone)
	if !renewalFails(key) {
		t.Fatal("RED: the refresh of the next change has failed too, and the answer no longer says that it may be old")
	}
	if got := notes.Due(); wakes(page) || len(got) != 0 {
		t.Fatalf("RED: the page is told %v once more", got)
	}
}

// A write that proves nothing (it carries no record of when its reads began) leaves the state to
// the refresh that made it, which ends it when it settles.
//
// Fault: a refresh that ends the state does not say so.
func TestFailedRenewal_TheRefreshEndsWhatItsWriteDidNot(t *testing.T) {
	for name, keep := range map[string]windowKeep{"it ends": windowEnd, "it is followed by another": windowKeepAccepted} {
		t.Run(name, func(t *testing.T) {
			_, key, page, t0 := failedCell(t)
			noteRenewalFailed(key, t0, everybodyRenews)
			notes := notesOf(page, key, map[string]struct{}{})
			notes.Due()
			wakes(page)
			r := refresherSingleton()
			if _, open := r.beginWindow(key); !open {
				t.Fatal("SETUP: the refresh has no window")
			}
			if endKnownStaleOnPut(context.Background(), key, false).renewed || !renewalFails(key) {
				t.Fatal("SETUP: a write without a record of its reads has ended the state")
			}
			if r.settleWindow(key, t0, keep, knownStaleNone) != windowSettledHere {
				t.Fatal("SETUP: the window is gone")
			}
			if renewalFails(key) {
				t.Fatal("RED: the answer is renewed, and its renewal still counts as failing")
			}
			if !wakes(page) {
				t.Fatal("RED: the refresh has ended it, and the stream is not woken")
			}
			if got := notes.Due(); len(got) != 1 {
				t.Fatalf("RED: the refresh has ended it, and the page is told %v, want the key", got)
			}
		})
	}
}

// The refresher's retry has failed while no stream was open, or the question was lost with the
// stream that the page has just replaced.
//
// Faults: a stream that opens is not asked; the same question is asked twice; a page is asked
// while a person's request is under way, so that one which opens its stream anew with every
// frame is asked again and again.
func TestFailedRenewal_AStreamThatOpensLaterIsAskedOnce(t *testing.T) {
	_, key, page, t0 := failedCell(t)
	page.Unsub()
	noteRenewalFailed(key, t0, refresherRenews)
	const opens = 5
	// open opens a stream, looks as often as the handler may, and closes it.
	open := func(told map[string]struct{}) (asked int) {
		p := SubscribeRefreshStream(map[string]struct{}{key: {}})
		defer p.Unsub()
		notes := notesOf(p, key, told)
		asked = len(notes.Due())
		tellRenewal(key, false) // the wake of the same question comes after the first look
		asked += len(notes.Due())
		noteRenewalFailed(key, t0, refresherRenews) // the next retry fails
		return asked + len(notes.Due())
	}
	for i := range opens {
		if n := open(map[string]struct{}{}); n != 1 {
			t.Fatalf("RED: stream %d of a page that does not read was asked %d times, want once", i+1, n)
		}
	}
	again := func(what string, told map[string]struct{}) {
		t.Helper()
		sum := 0
		for range opens {
			sum += open(maps.Clone(told))
		}
		if sum != 0 {
			t.Fatalf("RED: %s, the page opened its stream %d times and was asked %d times, want 0", what, opens, sum)
		}
	}
	// The page reads, and that starts a request of its person's.
	if !ClaimDemandRevalidation(key, t0) {
		t.Fatal("SETUP: a request is under way already")
	}
	again("while a person's request hangs", map[string]struct{}{})
	_, settle := BeginDemandRevalidation(context.Background(), key, t0)
	settle()
	if DemandRevalidationsInFlight() != 0 {
		t.Fatal("SETUP: the request is still under way")
	}
	page = SubscribeRefreshStream(map[string]struct{}{key: {}}) // so that the request stays while the others close
	defer page.Unsub()
	StaleRetryFailed(key, StaleRetryTransient, 0, StaleRetrySpec{
		Source:     StaleRetryDemand,
		Attempt:    func(context.Context) StaleRetryOutcome { return StaleRetryTransient },
		Dependents: func() []string { return []string{key} },
		StillStale: func() (bool, bool) { return true, true },
	})
	again("while a person's request is retried", map[string]struct{}{})
	NotePersonsRenewalFailed(key, t0)
	again("after that has failed too and the page has read it", map[string]struct{}{key: {}})
	t.Logf("a page that never reads: one for each of %d streams; one that has read: 0 for %d more", opens, 3*opens)
}

// The two chains of an answer.
//
// Faults: a success ends the retries whatever has happened since; the request stays when the
// last page closes while it runs.
func TestFailedRenewal_WhatEndsTheRetries(t *testing.T) {
	const key = "failed-renewal-retries"
	setup := func(t *testing.T) (*StaleRetryManualClock, *retryProbe, RefreshStream) {
		clock := retryEngineSetup(t)
		page := SubscribeRefreshStream(map[string]struct{}{key: {}})
		t.Cleanup(page.Unsub)
		return clock, &retryProbe{out: StaleRetryGenuine, stale: true, resident: true}, page
	}
	t.Run("renewed, and stale again", func(t *testing.T) {
		clock, p, _ := setup(t)
		StaleRetryFailed(key, StaleRetryGenuine, 0, p.spec(clock, key, "a"))
		fireOne(t, clock)
		fireOne(t, clock)
		p.out = StaleRetryFresh // and the refresh of a change that came meanwhile has failed
		fireOne(t, clock)
		if got := clock.Pending(); len(got) != 1 || got[0] != time.Second {
			t.Fatalf("RED: the answer was renewed and is stale again: the retries wait %v, want to start over with 1 s", got)
		}
		p.stale = false
		fireOne(t, clock)
		if open, _ := StaleRetryChainOpenForTest(key); open || p.n() != 3 {
			t.Fatalf("the answer is renewed: a chain is open: %v, %d attempts, want none and 3", open, p.n())
		}
	})
	t.Run("the last page closes while a request runs", func(t *testing.T) {
		clock, p, page := setup(t)
		released := 0
		spec := p.spec(clock, key, "a")
		spec.Source, spec.Release = StaleRetryDemand, func() { released++ }
		attempt := spec.Attempt
		spec.Attempt = func(ctx context.Context) StaleRetryOutcome { page.Unsub(); return attempt(ctx) }
		StaleRetryFailed(key, StaleRetryGenuine, 0, spec)
		fireOne(t, clock)
		if released != 1 || len(clock.Pending()) != 0 {
			t.Fatalf("RED: the page has closed, and after the attempt the request was let go %d times, want once, and the retries wait %v", released, clock.Pending())
		}
	})
	t.Run("one leaves the other alone", func(t *testing.T) {
		clock, p, _ := setup(t)
		own, persons := p.spec(clock, key, "own"), p.spec(clock, key, "person")
		persons.Source = StaleRetryDemand
		for range 3 {
			StaleRetryFailed(key, StaleRetryGenuine, 0, own)
			StaleRetryFailed(key, StaleRetryGenuine, 0, persons)
		}
		if got := clock.Pending(); len(got) != 2 {
			t.Fatalf("RED: %v wait, want one retry of the refresher's and one of the person's", got)
		}
		clock.FireNext()
		clock.FireNext()
		if !slices.Equal(p.tags, []string{"own", "person"}) {
			t.Fatalf("RED: tried %v, want each once", p.tags)
		}
		p.stale = false
		staleRetryRecheck(key)
		if open, _ := StaleRetryChainOpenForTest(key); open || len(clock.Pending()) != 0 {
			t.Fatal("RED: the answer is renewed, and one of the two goes on")
		}
	})
}

func TestFailedRenewal_AnOrdinaryWindowIsNeverMarked(t *testing.T) {
	const key = "failed-renewal-ordinary"
	t.Cleanup(withCleanRefresher(t, 1, 0))
	r := refresherSingleton()
	t0 := windowNow()
	r.dirty.Store(key, &dirtyStamp{t0: t0})
	t.Cleanup(func() { r.dirty.Delete(key) })
	noteRenewalFailed(key, t0, everybodyRenews)
	if renewalFails(key) {
		t.Fatal("RED: an answer whose refresh is on its way says that it may be old")
	}
}

// A write that stores the same bytes has no frame, so it wakes the stream. One that changes
// them has its own. A change that came after the write's reads began leaves the answer to the
// refresher, but it ends the state all the same.
//
// Fault: a write that a change has overtaken does not say that it ended the state.
func TestFailedRenewal_TheWriteThatEndsIt(t *testing.T) {
	for _, c := range []struct {
		name, body      string
		overtaken, wake bool
	}{
		{"the same bytes", `{"body":"old"}`, false, true},
		{"other bytes", `{"body":"new"}`, false, false},
		{"the same bytes, overtaken by a change", `{"body":"old"}`, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, key, page, t0 := failedCell(t)
			noteRenewalFailed(key, t0, everybodyRenews)
			if !wakes(page) {
				t.Fatal("SETUP: the page is not woken at the beginning")
			}
			page.TakeRenewals()
			old, _ := store.GetNoTouch(key)
			gen := store.CaptureGen(key)
			ctx := WithL1KeyContext(context.Background(), key)
			if c.overtaken {
				nextChange(t, key)
			}
			if !store.replaceIfGenRefresh(ctx, key, &ResolvedEntry{RawJSON: []byte(c.body), Inputs: old.Inputs}, gen).Stored() {
				t.Fatal("SETUP: the write was refused")
			}
			if _, open := dirtySince(key); open != c.overtaken {
				t.Fatalf("SETUP: the answer still waits for a refresh: %v, want %v", open, c.overtaken)
			}
			if renewalFails(key) {
				t.Fatal("RED: the answer is renewed, and its renewal still counts as failing")
			}
			if got := wakes(page); got != c.wake || page.TakeRenewals()[key] != c.wake {
				t.Fatalf("RED: the stream is woken: %v, want %v", got, c.wake)
			}
		})
	}
}

// failing puts key in or out of the state, as a failed retry and an identical write do.
func failing(t *testing.T, key string, on bool) {
	t.Helper()
	r := refresherSingleton()
	if on {
		t0 := windowNow()
		r.dirty.Store(key, &dirtyStamp{t0: t0, stale: knownStaleDeclined})
		t.Cleanup(func() { r.dirty.Delete(key) })
		noteRenewalFailed(key, t0, everybodyRenews)
		return
	}
	r.dirty.Delete(key)
	tellRenewal(key, true)
}

// Faults: the end of one reason counts as the end; a reason that joins is told; what was
// written meanwhile is told twice.
func TestFailedRenewal_WhatThePageIsOwed(t *testing.T) {
	setup := func(t *testing.T) (*signFix, *WatchSignNotes, func(what string, want ...string)) {
		f := newSignFix(t)
		withRefreshLayer(t)
		keys := map[string]struct{}{signOwnKey: {}, signOtherKey: {}}
		page := SubscribeRefreshStream(keys)
		t.Cleanup(page.Unsub)
		n := NewWatchSignNotes(keys, map[string]struct{}{}).With(page)
		return f, n, func(what string, want ...string) {
			t.Helper()
			if got := n.Due(); !slices.Equal(got, want) {
				t.Fatalf("RED: %s: the page is told to read %v, want %v", what, got, want)
			}
		}
	}
	t.Run("both reasons, the type is heard first", func(t *testing.T) {
		f, _, due := setup(t)
		due("all is well")
		f.goQuiet()
		due("the type is quiet", signOwnKey)
		failing(t, signOwnKey, true)
		due("its renewal fails as well")
		f.sign("5002")
		f.ends("the sign to end it")
		due("the type is heard, the renewal still fails")
		failing(t, signOwnKey, false)
		due("both are over", signOwnKey)
		due("the next look")
	})
	t.Run("both reasons, the renewal succeeds first", func(t *testing.T) {
		f, _, due := setup(t)
		failing(t, signOwnKey, true)
		due("its renewal fails", signOwnKey)
		f.goQuiet()
		due("the type is quiet as well")
		failing(t, signOwnKey, false)
		due("the renewal has succeeded, the type is quiet")
		f.sign("5002")
		f.ends("the sign to end it")
		due("both are over", signOwnKey)
		due("the next look")
	})
	t.Run("begun and over between two looks", func(t *testing.T) {
		_, _, due := setup(t)
		due("all is well")
		failing(t, signOwnKey, true)
		failing(t, signOwnKey, false)
		due("the look after it", signOwnKey)
		due("the next look")
	})
	t.Run("a write that changes the bytes has ended it", func(t *testing.T) {
		_, n, due := setup(t)
		failing(t, signOwnKey, true)
		due("its renewal fails", signOwnKey)
		refresherSingleton().dirty.Delete(signOwnKey) // such a write does not wake the stream
		due("the frame of the write is still to come")
		n.Telling(signOwnKey)
		due("the page was told by that frame")
	})
	t.Run("a change is told while it lasts", func(t *testing.T) {
		_, n, due := setup(t)
		due("all is well")
		failing(t, signOwnKey, true)
		n.Telling(signOwnKey) // what the page reads then says it
		due("the page reads it as old already")
		failing(t, signOwnKey, false)
		due("it is over", signOwnKey)
	})
	t.Run("a part that moves to another key", func(t *testing.T) {
		_, n, due := setup(t)
		failing(t, signOwnKey, true)
		delete(n.keys, signOwnKey)
		due("nothing is shown under it")
		n.keys[signOwnKey] = struct{}{}
		n.Move([]string{signOwnKey}, nil)
		due("the page was told to read it when it moved")
		failing(t, signOwnKey, false)
		due("it is over", signOwnKey)
		failing(t, signOwnKey, true)
		due("its renewal fails again", signOwnKey)
		n.Move(nil, []string{signOwnKey})
		if len(n.told)+len(n.failing)+len(n.asked)+len(n.renewals) != 0 {
			t.Fatal("RED: the notes keep something of a key that the stream has left")
		}
	})
}

// A person's request that has failed first says nothing. When the refresher's retry has failed
// after it, everybody has tried, and the page isn't asked once more.
func TestFailedRenewal_APersonsFailureAloneSaysNothing(t *testing.T) {
	_, key, page, t0 := failedCell(t)
	notes := notesOf(page, key, map[string]struct{}{})
	notes.Due()
	NotePersonsRenewalFailed(key, t0)
	if renewalFails(key) || wakes(page) || len(notes.Due()) != 0 {
		t.Fatal("RED: only a person's request has failed, and the answer says that it may be old")
	}
	noteRenewalFailed(key, t0, refresherRenews)
	if !renewalFails(key) || !wakes(page) || len(notes.Due()) != 1 || len(notes.asked) != 0 {
		t.Fatal("RED: both have failed: that must be said once, and the page has nothing to be asked")
	}
}

// An answer made from an older one is retried by its replacement (StaleDerived). The refresher's
// own retries go on beside it, if the answer is known-stale as well.
func TestFailedRenewal_BehindAReplacementThatFails(t *testing.T) {
	var tries int
	replacement := func(key string) StaleRetrySpec {
		return StaleRetrySpec{
			Source:     StaleRetryDebt,
			Attempt:    func(context.Context) StaleRetryOutcome { tries++; return StaleRetryGenuine },
			Dependents: func() []string { return []string{key} },
			StillStale: func() (bool, bool) { return true, true },
		}
	}
	t.Run("its own refresh has failed too", func(t *testing.T) {
		_, key, page, t0 := failedCell(t)
		waitFor(t, 5*time.Second, "the refresher's own retry", func() bool { return StaleRetryHolds(key, StaleRetryBackground) })
		notes := notesOf(page, key, map[string]struct{}{})
		notes.Due()
		StaleRetryFailed(key, StaleRetryGenuine, 0, replacement(key))
		clock := (*staleRetryClock.Load()).(*StaleRetryManualClock)
		for range 4 { // each of the two at least once
			clock.FireNext()
		}
		if tries == 0 {
			t.Fatal("SETUP: the replacement was not tried")
		}
		if n := len(notes.Due()); n != 1 {
			t.Fatalf("RED: the replacement has failed, and the page was asked %d times to read, want once: the refresher's own retry", n)
		}
		wakes(page)
		NotePersonsRenewalFailed(key, t0)
		if !renewalFails(key) || !wakes(page) {
			t.Fatal("RED: everybody has tried, and that is not said")
		}
	})
	t.Run("only the replacement fails: a limit", func(t *testing.T) {
		failedCell(t)
		const key = "failed-renewal-replacement"
		page := SubscribeRefreshStream(map[string]struct{}{key: {}})
		t.Cleanup(page.Unsub)
		notes := notesOf(page, key, map[string]struct{}{})
		notes.Due()
		tries = 0
		StaleRetryFailed(key, StaleRetryGenuine, 0, replacement(key))
		clock := (*staleRetryClock.Load()).(*StaleRetryManualClock)
		for range 4 { // the other answer's retry is among them
			clock.FireNext()
		}
		if tries == 0 {
			t.Fatal("SETUP: the replacement was not tried")
		}
		if renewalFails(key) || wakes(page) || len(notes.Due()) != 0 {
			t.Fatal("RED: this answer is not known-stale, so nothing says that it may be old: the documents must say otherwise now")
		}
	})
}
