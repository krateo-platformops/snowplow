// too_old_told_test.go — a cell an open page watches leaves the store because it is too
// old (the TTL, the max age): its dependency records go with it, so the page has to be
// told then (tellTooOld, tellIfWatchedLocked; watched_cells.go). One arm per place that removes a
// cell for its age, and the case a person meets end to end.

package cache

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// tooOldQuiet is how long an arm listens before it says that nothing was told.
const tooOldQuiet = 200 * time.Millisecond

func tooOldStore(t *testing.T) (*ResolvedCacheStore, *t1724Clock) {
	t.Helper()
	withRefreshLayer(t)
	c, k := t1724Store(t, 100)
	resetRefresherForTest() // the reaper may queue a refresh
	t.Cleanup(resetRefresherForTest)
	Deps().SetStore(c)
	// The hub must run under no lock of the store: another goroutine that holds the
	// hub's lock may be waiting for the store's.
	orig := publishEvictionFn
	publishEvictionFn = func(key string) {
		if !c.mu.TryLock() {
			t.Errorf("RED: the store's lock is held while the page of %q is told", key)
		} else {
			c.mu.Unlock()
		}
		orig(key)
	}
	t.Cleanup(func() { publishEvictionFn = orig })
	return c, k
}

func tooOldFrames(ch <-chan string) (n int) {
	for {
		select {
		case <-ch:
			n++
		case <-time.After(tooOldQuiet):
			return n
		}
	}
}

// End to end, with the real dep tracker, refresher and hub: the cell's last
// refresh failed, two hours pass, and then something changes. The refresher finds the
// cell too old, drops it with its records and has nothing left to refresh.
func TestTooOld_AChangeThatFindsTheCellTooOldIsStillTold(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
		wait time.Duration
	}{
		{"failed refresh, two hours", true, 2 * time.Hour},
		{"failed refresh, at once", true, 0},
		{"no failure, two hours", false, 2 * time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			CompleteRBACSnapshotForTest(t)
			withRefreshLayer(t)
			defer withCleanRefresher(t, 2, 0)()
			c := ResolvedCache()
			Deps().SetStore(c)
			clk := &t1724Clock{}
			clk.now.Store(time.Now().UnixNano())
			t.Cleanup(c.SetClockForTest(clk.Now))

			gvr := coherenceProbeGVR()
			in := ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "team-a", Name: "page"}
			key := ComputeKey(in)
			c.put(key, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &in})
			Deps().Record(context.Background(), key, gvr, "team-a", "demo-1")
			var refused atomic.Bool
			RegisterRefreshFunc("widgets", func(ctx context.Context, k string, used ResolvedKeyInputs) error {
				if refused.Load() {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "things"}, "demo-1", nil)
				}
				if c.replaceIfGenRefresh(ctx, k, &ResolvedEntry{RawJSON: []byte(coherenceV2), Inputs: &used}, c.CaptureGen(k)) == PutChanged {
					PublishRefresh(k)
				}
				return nil
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			StartRefresher(ctx)
			page := w1887Watch(t, "alice", key)

			if tc.fail {
				refused.Store(true)
				Deps().OnUpdate(gvr, "team-a", "demo-1")
				waitFor(t, 10*time.Second, "the refresh to fail", func() bool { _, _, ok := KnownStale(key); return ok })
				refused.Store(false)
				if n := tooOldFrames(page.Keys); n != 0 {
					t.Fatalf("a failed refresh told the page %d times", n)
				}
			}
			clk.Advance(tc.wait)
			if n := Deps().OnUpdate(gvr, "team-a", "demo-1"); n != 1 {
				t.Fatalf("PRECONDITION: the change marked %d cells, want 1", n)
			}
			if got, ok := drainOne(t, page.Keys, 10*time.Second); !ok || got != key {
				t.Fatalf("RED: something changed and the open page was never told (got %q ok=%v, still there %v)", got, ok, c.Has(key))
			}
			if gone := !c.Has(key); gone != (tc.fail && tc.wait > 0) {
				t.Fatalf("PRECONDITION: the cell left the store: %v", gone)
			}
		})
	}
}

// Every place that removes a cell for its age tells the page of a watched cell exactly
// once, and nobody of an unwatched one.
func TestTooOld_EveryRemovalForAgeIsToldOnce(t *testing.T) {
	get := func(c *ResolvedCacheStore, k string) { c.Get(k) }
	noTouch := func(c *ResolvedCacheStore, k string) { c.GetNoTouch(k) }
	reap := func(c *ResolvedCacheStore, _ string) { c.ReapPastMaxEntryAgeForTest() }
	for _, tc := range []struct {
		name     string
		born     time.Duration // before now; 0: the cell ages after its Put instead
		wait     time.Duration
		suppress bool
		remove   func(*ResolvedCacheStore, string)
		ttl      uint64
		maxAge   uint64
	}{
		{"ttl, a customer's read", 0, 2 * time.Hour, false, get, 1, 0},
		{"ttl, snowplow's own read", 0, 2 * time.Hour, false, noTouch, 1, 0},
		{"max age, a customer's read", 25 * time.Hour, 0, false, get, 0, 1},
		{"max age, snowplow's own read", 25 * time.Hour, 0, false, noTouch, 0, 1},
		{"max age, the reaper, cold", 0, 25 * time.Hour, false, reap, 0, 1},
		{"max age, the reaper, never refreshed", 0, 25 * time.Hour, true, reap, 0, 1},
	} {
		for _, watched := range []bool{true, false} {
			t.Run(tc.name+map[bool]string{true: ", watched", false: ", not watched"}[watched], func(t *testing.T) {
				c, clk := tooOldStore(t)
				e := &ResolvedEntry{}
				if tc.born > 0 {
					e.BornAt = clk.Now().Add(-tc.born)
				}
				t1724Put(t, c, "k", e, true)
				if tc.suppress {
					NoteRefreshDecline("k", "test", true)
					t.Cleanup(func() { clearRefreshSuppression("k") })
				} else {
					markUntrackedForTest("k")
				}
				arm := "k"
				if !watched {
					arm = "another"
				}
				page := w1887Watch(t, "alice", arm)
				clk.Advance(tc.wait)

				tc.remove(c, "k")
				if c.Has("k") || c.evictTTLTotal.Load() != tc.ttl || c.evictMaxAgeTotal.Load() != tc.maxAge {
					t.Fatalf("PRECONDITION: there %v, ttl %d, max age %d", c.Has("k"), c.evictTTLTotal.Load(), c.evictMaxAgeTotal.Load())
				}
				if len(c.tell) != 0 {
					t.Fatalf("RED: %d keys wait to be told by whoever takes the lock next", len(c.tell))
				}
				tc.remove(c, "k") // nothing is there any more: nothing to tell
				c.Get("k")
				want := 0
				if watched {
					want = 1
				}
				if n := tooOldFrames(page.Keys); n != want {
					t.Fatalf("RED: told %d times, want %d", n, want)
				}
				if n := c.evictSubscribedTotal.Load(); n != 0 {
					t.Fatalf("RED: evict_subscribed_total=%d, it counts evictions for memory only", n)
				}
			})
		}
	}
}

// A cell that dependency tracking keeps up to date has no age, and says nothing.
func TestTooOld_ATrackedCellStaysAndIsNotTold(t *testing.T) {
	c, clk := tooOldStore(t)
	t1724Put(t, c, "k", nil, true)
	page := w1887Watch(t, "alice", "k")
	clk.Advance(48 * time.Hour)
	c.Get("k")
	c.GetNoTouch("k")
	c.ReapPastMaxEntryAgeForTest()
	if !c.Has("k") {
		t.Fatal("a tracked cell left the store")
	}
	if n := tooOldFrames(page.Keys); n != 0 {
		t.Fatalf("told %d times about a cell that is there", n)
	}
}

// No circle: every frame makes both pages read, the read fills the cell again (or
// cannot), and it ends there. A cell that is untracked again is told again only once it
// is too old again and something reads it.
func TestTooOld_TellingDoesNotGoInCircles(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored bool
		frames int // per page and hour
	}{
		{"the new answer is stored", true, 2}, // the cell left; the new answer is there
		{"the new answer cannot be stored", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, clk := tooOldStore(t)
			fill := func() {
				if !tc.stored {
					return
				}
				t1724Put(t, c, "k", nil, true)
				markUntrackedForTest("k")
				PublishPutIfSubscribed("k", PutChanged)
			}
			t1724Put(t, c, "k", nil, true)
			markUntrackedForTest("k")
			pages := []RefreshStream{w1887Watch(t, "alice", "k"), w1887Watch(t, "bob", "k")}
			for hour := 1; hour <= 3; hour++ {
				if !tc.stored {
					t1724Put(t, c, "k", nil, true) // somebody else's answer, storable once
					markUntrackedForTest("k")
				}
				clk.Advance(61 * time.Minute)
				c.GetNoTouch("k")
				told := make([]int, len(pages))
				for round, quiet := 0, false; !quiet; round++ {
					if round > 5 {
						t.Fatalf("RED: hour %d, still telling after %d rounds: %v", hour, round, told)
					}
					quiet = true
					for i, p := range pages {
						if n := tooOldFrames(p.Keys); n > 0 {
							told[i], quiet = told[i]+n, false
							if _, ok := c.Get("k"); !ok {
								fill()
							}
						}
					}
				}
				for i, n := range told {
					if n != tc.frames {
						t.Errorf("RED: hour %d, page %d was told %d times, want %d", hour, i, n, tc.frames)
					}
				}
			}
		})
	}
}

// Many at once: the page is told of all of them, ten at once and the others at the pace of
// evictions (5 per second), so it does not ask for all of them in one moment.
func TestTooOld_ManyAtOnceAreToldAtAPace(t *testing.T) {
	const answers = 30
	for name, remove := range map[string]func(*ResolvedCacheStore, []string){
		"reads": func(c *ResolvedCacheStore, keys []string) {
			for _, k := range keys {
				c.Get(k)
			}
		},
		"the reaper": func(c *ResolvedCacheStore, _ []string) { c.ReapPastMaxEntryAgeForTest() },
	} {
		t.Run(name, func(t *testing.T) {
			c, clk := tooOldStore(t)
			keys := make([]string, answers)
			for i := range keys {
				keys[i] = fmt.Sprintf("k%02d", i)
				t1724Put(t, c, keys[i], nil, true)
				markUntrackedForTest(keys[i])
			}
			page := w1887Watch(t, "alice", keys...)
			clk.Advance(25 * time.Hour)
			from := time.Now()
			remove(c, keys)
			if n := c.evictTTLTotal.Load() + c.evictMaxAgeTotal.Load(); n != answers {
				t.Fatalf("PRECONDITION: %d answers left, want %d", n, answers)
			}
			told := map[string]bool{}
			for len(told) < answers {
				k, ok := drainOne(t, page.Keys, 10*time.Second)
				if !ok || told[k] {
					t.Fatalf("RED: told of %d answers, then %q (%v)", len(told), k, ok)
				}
				told[k] = true
			}
			// 10 at once and 20 at 5 per second are 4 seconds.
			if d := time.Since(from); d < 3*time.Second {
				t.Fatalf("RED: told of all %d within %v, not at the pace of evictions", answers, d)
			}
			if n := tooOldFrames(page.Keys); n != 0 {
				t.Fatalf("RED: %d more", n)
			}
		})
	}
}

// Under -race: reads and the reaper drop too old cells while pages come and go, others
// write for memory, and deletions and refreshes are told. A circle of locks between the
// store and the hub shows as the test's own deadline.
func TestTooOld_ConcurrentUseEnds(t *testing.T) {
	withRefreshLayer(t)
	c, clk := t1724Store(t, 30)
	resetRefresherForTest() // the reaper may queue a refresh
	t.Cleanup(resetRefresherForTest)
	Deps().SetStore(c)
	ResetStaleRetryForTest()
	t.Cleanup(ResetStaleRetryForTest)
	key := func(r *rand.Rand) string { return "k" + string(rune('a'+r.Intn(26))) }
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			for range 3000 {
				switch k := key(r); r.Intn(9) {
				case 0:
					c.Get(k)
				case 1:
					c.GetNoTouch(k)
				case 2, 3:
					w1887Put(c, w1887As("bob"), k)
				case 4:
					clk.Advance(20 * time.Minute)
				case 5:
					s := SubscribeRefreshStreamAs(StaleSubject("alice"), map[string]struct{}{k: {}, key(r): {}})
					c.GetNoTouch(k)
					s.Unsub()
				case 6:
					c.ReapPastMaxEntryAgeForTest()
				case 7: // a chain of retries reads the store under its own lock
					StaleRetryFailed(k, StaleRetryGenuine, 0, StaleRetrySpec{
						Attempt:    func(context.Context) StaleRetryOutcome { return StaleRetryGenuine },
						Dependents: func() []string { return []string{k} },
						StillStale: func() (bool, bool) { _, ok := c.GetNoTouch(k); return ok, ok },
					})
					StaleRetryResume(k)
				default:
					PublishRefresh(k)
					PublishEviction(k)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		t.Fatal("RED: the store and the hub wait for each other")
	}
	if c.evictTTLTotal.Load() == 0 {
		t.Fatal("PRECONDITION: no cell was ever too old")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.tell) != 0 {
		t.Fatalf("RED: %d keys were never told", len(c.tell))
	}
}
