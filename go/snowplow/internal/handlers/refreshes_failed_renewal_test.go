package handlers

// refreshes_failed_renewal_test.go: an open page is asked once to read when a retry of the
// failed refresh of an answer has failed as well, is told once when a person's request has
// failed too, and once when that is over (cache/failed_renewal.go).
// At the real handler, with the real refresher; the clock of the retries is moved by hand.
//
// Faults that turn it red: a retry that fails asks nothing; the stream does not wake; each
// failed retry is told; an end with the same bytes is not told; an end that has a frame of its
// own is told twice, or is not taken for the end; the first failure is told already.

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

const frOld = `{"v":1}`

// frEnv is one stored answer and the source it is made from, which is refused at first.
type frEnv struct {
	key   string
	body  atomic.Pointer[string] // nil: the source refuses
	clock *cache.StaleRetryManualClock
	base  string
	name  string
}

func frSetup(t *testing.T, name string) *frEnv {
	t.Helper()
	setup819(t, name)
	cache.ResetRefresherForTest()
	t.Cleanup(cache.SetRefresherRateFloorForTest("0"))
	e := &frEnv{key: widgetsKey819(t, name), clock: cache.NewStaleRetryManualClockForTest(), name: name}
	cache.SetStaleRetryClockForTest(e.clock)
	cache.Deps().SetStore(cache.ResolvedCache())
	put1324(t, e.key, name, frOld)
	cache.Deps().Record(t.Context(), e.key, panelGVR, evictTestNS, name)
	cache.RegisterRefreshFunc("widgets", func(ctx context.Context, key string, in cache.ResolvedKeyInputs) error {
		body := e.body.Load()
		if body == nil {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "panels"}, name, errors.New("refused by the test"))
		}
		store := cache.ResolvedCache()
		gen := store.CaptureGen(key)
		rctx := cache.WithL1KeyContext(ctx, key)
		put := store.ReplaceResolvedIfGenRefresh(rctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(*body), Inputs: &in}, gen)
		cache.NoteRefreshWrite(rctx, key, put.Stored())
		cache.PublishRefreshed(rctx, key, put)
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cache.StartRefresher(ctx)
	t.Cleanup(func() {
		cache.ResetStaleRetryForTest()
		cache.SetStaleRetryClockForTest(nil)
		cancel()
		cache.ResetRefresherForTest()
		cache.ResolvedCache().DeleteForTest(e.key)
	})
	e.base = refreshServer(t)
	return e
}

// open opens the page's stream. It is closed at the end of the test at the latest: the server
// waits for its last stream when it stops, so one that a failing test left open would keep the
// test from ending, and what it has to say from being printed.
func (e *frEnv) open(t *testing.T, held string) (<-chan wireFrame, context.CancelFunc) {
	t.Helper()
	frames, cancel := openArmedStreamSub(t, e.base, sub1324([]string{e.name}, map[string]string{e.name: held}), []string{e.key})
	t.Cleanup(cancel)
	return frames, cancel
}

// refused makes the answer old. Its refresh is refused, and the first retry is due.
func (e *frEnv) refused(t *testing.T) {
	t.Helper()
	cache.DirtyMarkForTest(e.key)
	e.awaitRetry(t, "the first retry")
}

// allFail: the first retry fails and the page is asked to read; what it reads starts a
// person's request, which fails as well.
func (e *frEnv) allFail(t *testing.T, frames <-chan wireFrame) {
	t.Helper()
	e.clock.FireNext()
	e.want(t, frames, "the first retry has failed", 1)
	e.personFails(t)
	e.want(t, frames, "a person's request has failed too", 1)
}

func (e *frEnv) personFails(t *testing.T) {
	t.Helper()
	t0, _, stale := cache.KnownStale(e.key)
	if !stale {
		t.Fatal("SETUP: the answer does not count as old")
	}
	cache.NotePersonsRenewalFailed(e.key, t0)
}

func (e *frEnv) awaitRetry(t *testing.T, what string) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); len(e.clock.Pending()) != 1 || cache.RefreshesInFlightForTest() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("SETUP: %s is not due (waits %v)", what, e.clock.Pending())
		}
	}
}

func (e *frEnv) want(t *testing.T, frames <-chan wireFrame, what string, n int) {
	t.Helper()
	if got := drain1324(frames, 1500*time.Millisecond); !slices.Equal(got, slices.Repeat([]string{e.key}, n)) {
		t.Fatalf("RED: %s: the page was told %d times, want %d", what, len(got), n)
	}
}

func (e *frEnv) answers(body string) { e.body.Store(&body) }

func TestRefreshes_FailedRenewal_OneFrameAtEachSide(t *testing.T) {
	for _, c := range []struct {
		what string
		end  func(t *testing.T, e *frEnv)
	}{
		{"a retry stores the same bytes", func(t *testing.T, e *frEnv) {
			e.answers(frOld)
			e.clock.FireNext()
		}},
		{"a retry stores other bytes", func(t *testing.T, e *frEnv) {
			e.answers(`{"v":2}`)
			e.clock.FireNext()
		}},
		{"the refresh of a later change stores the same bytes", func(t *testing.T, e *frEnv) {
			e.answers(frOld)
			cache.DirtyMarkForTest(e.key)
		}},
		{"a person's own request stores the same bytes", func(t *testing.T, e *frEnv) { e.personStores(t, frOld) }},
		{"a person's own request stores other bytes", func(t *testing.T, e *frEnv) { e.personStores(t, `{"v":2}`) }},
		{"the answer is removed", func(t *testing.T, e *frEnv) {
			if n := cache.Deps().OnDelete(panelGVR, evictTestNS, e.name); n != 1 {
				t.Fatalf("SETUP: %d answers were removed, want 1", n)
			}
		}},
	} {
		t.Run(c.what, func(t *testing.T) {
			e := frSetup(t, "failedrenewal-sides")
			frames, cancel := e.open(t, cache.ContentDigest([]byte(frOld)))
			defer cancel()
			e.want(t, frames, "nothing has happened", 0)
			e.refused(t)
			e.want(t, frames, "the refresh has failed, and no retry yet", 0)
			e.allFail(t, frames)
			for range 2 {
				e.awaitRetry(t, "the next retry")
				e.clock.FireNext()
			}
			e.want(t, frames, "two more have failed", 0)
			e.awaitRetry(t, "the next retry")
			c.end(t, e)
			e.want(t, frames, "it is over", 1)
			if _, _, stale := cache.KnownStale(e.key); stale {
				t.Fatal("SETUP: it is not over")
			}
			if !cache.ResolvedCache().Has(e.key) {
				return // removed: the page reads it anew
			}
			// The next failure, and this time a person's request fails first: the page is not asked.
			e.body.Store(nil)
			e.refused(t)
			e.personFails(t)
			e.want(t, frames, "the refresh has failed again and then a person's request, and no retry yet", 0)
			e.clock.FireNext()
			e.want(t, frames, "the first retry has failed after a person's request", 1)
		})
	}
}

// A page that was only asked to read has not been told that its answer may be old: nothing is
// over for it.
//
// Fault that turns it red: the refresher's failure alone counts.
func TestRefreshes_FailedRenewal_ThePageWasOnlyAsked(t *testing.T) {
	e := frSetup(t, "failedrenewal-asked")
	frames, cancel := e.open(t, cache.ContentDigest([]byte(frOld)))
	defer cancel()
	e.refused(t)
	e.clock.FireNext()
	e.want(t, frames, "the first retry has failed", 1)
	e.awaitRetry(t, "the next retry")
	e.answers(frOld)
	e.clock.FireNext()
	if _, _, stale := cache.KnownStale(e.key); stale {
		t.Fatal("SETUP: the retry has not renewed the answer")
	}
	e.want(t, frames, "renewed with the same bytes", 0)
}

// The page opens its stream anew, and what the old one was told is lost with it. While nobody has
// read the answer, each stream is asked once; when a person's request has failed as well, the
// page is told that once, and never again however often it opens its stream.
//
// Fault that turns it red: a stream that opens is not asked.
func TestRefreshes_FailedRenewal_ThePageOpensItsStreamAgain(t *testing.T) {
	e := frSetup(t, "failedrenewal-again")
	digest := cache.ContentDigest([]byte(frOld))
	first, closeStream := e.open(t, digest)
	e.want(t, first, "nothing has happened", 0)
	e.refused(t)
	e.clock.FireNext() // it fails, and nobody has read what the stream says of it
	closeStream()
	awaitUnarmed1324(t, e.key)
	told := 0
	again := func(what, held string, n int) {
		t.Helper()
		for range 3 {
			frames, closeAgain := e.open(t, held)
			e.want(t, frames, what, n)
			closeAgain()
			awaitUnarmed1324(t, e.key)
			told += n
		}
	}
	again("the stream opens again, and nobody has tried but the refresher", digest, 1)
	frames, closeStream := e.open(t, digest)
	e.want(t, frames, "the stream opens again, and the page reads now", 1)
	e.personFails(t)
	e.want(t, frames, "a person's request has failed too", 1)
	closeStream()
	awaitUnarmed1324(t, e.key)
	told += 2
	again("the stream opens again, and the page has read that the answer may be old", digest+".old", 0)
	t.Logf("%d frames for 7 streams in one failure", told)
}

// personStores is the write of a request of somebody who reads the answer.
func (e *frEnv) personStores(t *testing.T, body string) {
	t.Helper()
	store := cache.ResolvedCache()
	old, ok := store.GetNoTouch(e.key)
	if !ok {
		t.Fatal("SETUP: the answer is gone")
	}
	gen := store.CaptureGen(e.key)
	put := store.PutResolvedIfGenOutcome(cache.WithL1KeyContext(context.Background(), e.key), fixtureStoreVerdict, e.key,
		&cache.ResolvedEntry{RawJSON: []byte(body), Inputs: old.Inputs}, gen)
	if !put.Stored() {
		t.Fatal("SETUP: the write was refused")
	}
	cache.PublishPutIfSubscribed(e.key, put)
}

// What the page read before it opened its stream is in the digest it sends.
//
// Faults that turn it red: the stream does not look when it opens; what the page has read is
// not asked.
func TestRefreshes_FailedRenewal_WhatThePageReadBefore(t *testing.T) {
	for _, c := range []struct {
		what     string
		old, now bool // the page read that the answer may be old; its renewal keeps failing now
		want     int
	}{
		{"read as old, and it still is", true, true, 0},
		{"read as current, and it is old now", false, true, 1},
		{"read as old, and it is over", true, false, 1},
		{"read as current, and it still is", false, false, 0},
	} {
		t.Run(c.what, func(t *testing.T) {
			e := frSetup(t, "failedrenewal-before")
			digest := cache.ContentDigest([]byte(frOld))
			first, closeFirst := e.open(t, digest)
			defer closeFirst()
			e.refused(t)
			e.allFail(t, first)
			e.awaitRetry(t, "the next retry")
			if !c.now {
				e.answers(frOld)
				e.clock.FireNext()
				e.want(t, first, "it is over", 1)
			}
			closeFirst()
			awaitUnarmed1324(t, e.key)
			if c.old {
				digest += ".old"
			}
			second, closeSecond := e.open(t, digest)
			defer closeSecond()
			e.want(t, second, "the stream opens", c.want)
		})
	}
}
