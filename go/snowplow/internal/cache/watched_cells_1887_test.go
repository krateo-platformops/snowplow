// watched_cells_1887_test.go — #1887: which cell a full store takes when open pages
// watch some of them (watched_cells.go). One arm per rule; the first drives the real
// dep tracker, refresher and /refreshes hub.

package cache

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
)

func w1887Store(t *testing.T, cells int, bytes int64) *ResolvedCacheStore {
	t.Helper()
	withRefreshLayer(t)
	t.Cleanup(withCleanDepWatch(t))
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(cells, bytes, time.Hour)
	Deps().SetStore(c)
	return c
}

// w1887As is a request of user; w1887Engine a background build for somebody who
// watches nothing.
func w1887As(user string) context.Context {
	return xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}))
}

var w1887Engine = WithBackgroundResolveOrigin(w1887As("newcomer"), BackgroundOriginCohortSeed)

func w1887Entry(body string) *ResolvedEntry {
	return &ResolvedEntry{RawJSON: []byte(body), Inputs: &ResolvedKeyInputs{CacheEntryClass: "widgets"}}
}

func w1887Put(c *ResolvedCacheStore, ctx context.Context, key string) bool {
	return c.putIfGen(ctx, key, w1887Entry(key), c.CaptureGen(key))
}

func w1887Watch(t *testing.T, user string, keys ...string) RefreshStream {
	t.Helper()
	arm := map[string]struct{}{}
	for _, k := range keys {
		arm[k] = struct{}{}
	}
	s := SubscribeRefreshStreamAs(StaleSubject(user), arm)
	t.Cleanup(s.Unsub)
	return s
}

func w1887Has(t *testing.T, c *ResolvedCacheStore, want bool, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if c.Has(k) != want {
			t.Errorf("RED: %q there=%v, want %v", k, !want, want)
		}
	}
}

func w1887Keys(who string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", who, i)
	}
	return out
}

// THE DEFECT, end to end: a quiet cell an open page watches, a store filled by
// others, then the object behind the cell changes: the page must be pushed the new
// content. Before #1887 the cell was evicted, its edges with it, and nothing ever
// reached the page.
func TestWatched1887_AQuietWatchedCellIsSparedAndStillPushed(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	withRefreshLayer(t)
	t.Setenv(envResolvedCacheMaxEntries, "4")
	defer withCleanRefresher(t, 2, 0)()
	t.Cleanup(SetRefresherRateFloorForTest("0"))
	resetRefresherForTest()
	c := ResolvedCache()
	Deps().SetStore(c)

	gvr := coherenceProbeGVR()
	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "team-a", Name: "quiet"}
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &in})
	Deps().Record(context.Background(), key, gvr, "team-a", "demo-1")
	RegisterRefreshFunc("widgets", func(ctx context.Context, k string, used ResolvedKeyInputs) error {
		if c.replaceIfGenRefresh(ctx, k, &ResolvedEntry{RawJSON: []byte(coherenceV2), Inputs: &used}, c.CaptureGen(k)) == PutChanged {
			PublishRefresh(k)
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)

	stream := w1887Watch(t, "alice", key)
	for i := 0; i < 20; i++ { // everybody else reads on
		if !w1887Put(c, w1887As("bob"), fmt.Sprintf("other-%d", i)) {
			t.Fatalf("RED: write %d was not stored although three cells are unwatched", i)
		}
	}
	if c.evictLRUTotal.Load() == 0 {
		t.Fatal("PRECONDITION: the store never evicted")
	}
	if !c.Has(key) {
		t.Fatal("RED: the cell an open page watches was evicted for memory")
	}
	if n := Deps().OnUpdate(gvr, "team-a", "demo-1"); n != 1 {
		t.Fatalf("RED: the change marked %d cells, want 1: the cell lost its edges", n)
	}
	if got, ok := drainOne(t, stream.Keys, 10*time.Second); !ok || got != key {
		t.Fatalf("RED: the open page was never told (got %q ok=%v)", got, ok)
	}
	if e, ok := c.Get(key); !ok || string(e.RawJSON) != coherenceV2 {
		t.Fatal("the refetch must read the new content")
	}
}

// The order is the store's own: the oldest unwatched cell goes, a watched one passed
// on the way is among the newest again, and once its page is closed it ages from
// there.
func TestWatched1887_TheOldestUnwatchedCellGoes(t *testing.T) {
	c := w1887Store(t, 5, 1<<30)
	for _, k := range []string{"w1", "w2", "a", "b", "d"} {
		w1887Put(c, w1887As("bob"), k)
	}
	page := w1887Watch(t, "alice", "w1", "w2")
	w1887Put(c, w1887Engine, "e") // a background write moves on the same way
	w1887Has(t, c, false, "a")
	w1887Has(t, c, true, "w1", "w2", "b", "d", "e")
	page.Unsub()
	for i, gone := range []string{"b", "d", "e", "w1", "w2"} {
		w1887Has(t, c, true, gone)
		w1887Put(c, w1887As("bob"), fmt.Sprintf("later-%d", i))
		w1887Has(t, c, false, gone)
	}
	if got := c.evictSubscribedTotal.Load(); got != 0 {
		t.Errorf("RED: %d evictions counted as watched", got)
	}
}

// Spared until the LAST page closes, whichever came first, the cell or the page.
func TestWatched1887_TheLastPageClosingEndsIt(t *testing.T) {
	for _, pageFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("page_first=%v", pageFirst), func(t *testing.T) {
			c := w1887Store(t, 3, 1<<30)
			var first RefreshStream
			if pageFirst {
				first = w1887Watch(t, "alice", "w")
			}
			w1887Put(c, w1887As("alice"), "w")
			if !pageFirst {
				first = w1887Watch(t, "alice", "w")
			}
			second := w1887Watch(t, "alice", "w") // another tab of theirs
			fill := func(tag string) {
				for i := 0; i < 6; i++ {
					w1887Put(c, w1887As("bob"), fmt.Sprint(tag, i))
				}
			}
			fill("x")
			first.Unsub()
			fill("y")
			w1887Has(t, c, true, "w")
			second.Unsub()
			fill("z")
			w1887Has(t, c, false, "w")
			if h := refreshHub(); len(h.armedBy) != 0 || len(h.keySubs) != 0 {
				t.Errorf("RED: every page closed, %d people still watch %d cells", len(h.armedBy), len(h.keySubs))
			}
		})
	}
}

// Only MEMORY spares a watched cell: an invalidation removes it as before.
func TestWatched1887_OtherEvictionsAreUntouched(t *testing.T) {
	c := w1887Store(t, 10, 1<<30)
	entry := func(k string) *ResolvedEntry { return c.index[k].Value.(*lruItem).entry }
	for name, remove := range map[string]func(k string) bool{
		"delete":        func(k string) bool { return c.deleteForDep(k) },
		"unrefreshable": func(k string) bool { return c.EvictUnrefreshable(k, entry(k)) },
		"sensitive": func(k string) bool {
			return c.EvictUnstorable(WithL1KeyContext(context.Background(), k), k, UnstorableSensitive)
		},
	} {
		w1887Put(c, w1887As("alice"), name)
		page := w1887Watch(t, "alice", name)
		if !remove(name) || c.Has(name) {
			t.Errorf("RED (%s): a watched cell survived an eviction that is not about memory", name)
		}
		page.Unsub()
	}
}

// Without the live-refresh layer nobody watches: a plain LRU.
func TestWatched1887_WithoutLiveRefreshTheOldestGoes(t *testing.T) {
	c := w1887Store(t, 2, 1<<30)
	t.Setenv(envRefreshSSEEnabled, "false")
	for _, k := range []string{"a", "b", "d"} {
		w1887Put(c, w1887As("bob"), k)
	}
	w1887Has(t, c, false, "a")
	w1887Has(t, c, true, "b", "d")
}

// w1887View holds what the store reads without the hub's lock against the hub.
func w1887View(t *testing.T) {
	t.Helper()
	h := refreshHub()
	if refreshHubCurrent.Load() != h {
		t.Fatal("RED: the store reads another hub")
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	h.watched.Range(func(k, _ any) bool {
		n++
		if len(h.keySubs[k.(string)]) == 0 {
			t.Errorf("RED: %v reads as watched, by nobody", k)
		}
		return true
	})
	if n != len(h.keySubs) || h.watchedKeys.Load() != int64(n) {
		t.Errorf("RED: %d keys read as watched, counted %d, the hub has %d", n, h.watchedKeys.Load(), len(h.keySubs))
	}
}

func TestWatched1887_TheStoreReadsWhatTheHubHas(t *testing.T) {
	w1887Store(t, 4, 1<<30)
	w1887View(t)
	a := w1887Watch(t, "alice", "x", "y")
	b := w1887Watch(t, "bob", "y", "z")
	w1887View(t)
	if n := refreshHubCurrent.Load().watchedKeys.Load(); n != 3 {
		t.Errorf("RED: %d watched keys, want 3", n)
	}
	a.Unsub()
	w1887View(t)
	if _, open := refreshHubCurrent.Load().watched.Load("y"); !open {
		t.Error("RED: y reads as unwatched although Bob's page is open")
	}
	b.Unsub()
	w1887View(t)
}

// The hub's lock is not needed below the threshold: a page that takes long to open, or
// a fan-out, holds up nobody who waits for the store.
func TestWatched1887_TheStoreDoesNotWaitForTheHub(t *testing.T) {
	c := w1887Store(t, 5, 1<<30)
	for _, k := range []string{"w", "a", "b", "d", "e"} {
		w1887Put(c, w1887As("bob"), k)
	}
	w1887Watch(t, "alice", "w")
	h := refreshHub()
	h.mu.Lock()
	refreshHubMu.Lock()
	wrote, read := make(chan struct{}), make(chan struct{})
	go func() { w1887Put(c, w1887Engine, "f"); close(wrote) }()
	go func() { // somebody else, who waits for the store's lock
		for !c.Has("f") {
			time.Sleep(time.Millisecond)
		}
		close(read)
	}()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Error("RED: the store waits for the hub")
	}
	refreshHubMu.Unlock()
	h.mu.Unlock()
	<-wrote
	<-read
	w1887Has(t, c, true, "w", "f")
	w1887Has(t, c, false, "a")
}

// Pages can open while a write walks, until every cell is watched: the walk still ends,
// after one round, and the rule for that case decides.
func TestWatched1887_TheWalkEndsWhenEveryCellComesToBeWatched(t *testing.T) {
	c := w1887Store(t, 3, 1<<30)
	hers := w1887Keys("alice", 3)
	for _, k := range hers {
		w1887Put(c, w1887As("alice"), k)
	}
	w1887Watch(t, "alice", hers...)
	h := refreshHub()
	h.watched.Store("engine", struct{}{}) // the cell being written too
	h.watchedKeys.Add(-3)                 // as the count was when the walk began
	done := make(chan bool)
	go func() { done <- w1887Put(c, w1887Engine, "engine") }()
	select {
	case stored := <-done:
		if stored {
			t.Error("RED: a background write took a watched cell")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RED: the walk does not end")
	}
	h.watched.Delete("engine")
	h.watchedKeys.Add(3)
	w1887Has(t, c, true, hers...)
}

// ── at least as many cells watched as the store holds ────────────────────────

// Alice keeps every cell open. Others get in nevertheless, she is told, and her
// refetches take nothing back.
func TestWatched1887_OnePersonCannotKeepTheStoreToThemselves(t *testing.T) {
	for _, accounts := range [][]string{{"alice"}, {"alice", "carol"}} { // a second account changes nothing
		t.Run(fmt.Sprint(len(accounts)), func(t *testing.T) {
			const n = 10
			c := w1887Store(t, n, 1<<30)
			hers := w1887Keys("alice", n)
			for _, k := range hers {
				w1887Put(c, w1887As("alice"), k)
			}
			var pages []RefreshStream
			for _, who := range accounts {
				pages = append(pages, w1887Watch(t, who, hers...))
			}

			if w1887Put(c, w1887Engine, "background") {
				t.Error("RED: a background write took a watched cell")
			}
			if w1887Put(c, w1887As("alice"), "alice-more") {
				t.Error("RED: who watches the most took a watched cell")
			}
			w1887Has(t, c, true, hers...)
			if got := c.roomRefusedTotal.Load(); got != 2 {
				t.Errorf("RED: room_refused_total=%d, want 2", got)
			}

			stored := 0
			for _, k := range w1887Keys("bob", n) {
				if w1887Put(c, w1887As("bob"), k) {
					stored++
					w1887Watch(t, "bob", k)
				}
				for _, ak := range hers { // every page of hers that lost its cell asks again
					if !c.Has(ak) && w1887Put(c, w1887As("alice"), ak) {
						t.Fatalf("RED: %q was taken back from somebody who watches less", ak)
					}
				}
			}
			if stored != n-1 { // with the tenth he would watch as many as she does
				t.Errorf("RED: Bob got %d places, want %d", stored, n-1)
			}
			if told := c.evictSubscribedTotal.Load(); told != uint64(stored) {
				t.Errorf("RED: %d watched cells evicted for %d stored", told, stored)
			}
			for i, p := range pages {
				if _, ok := drainOne(t, p.Keys, 5*time.Second); !ok {
					t.Errorf("RED: %s's page lost its cell and was not told", accounts[i])
				}
			}
			if c.Len() != n {
				t.Errorf("%d cells in a store of %d", c.Len(), n)
			}
		})
	}
}

// A cell goes only if EVERYBODY who watches it watches more than the writer: Dora,
// who has this one page open, does not pay for Alice.
func TestWatched1887_ACellSomebodyWithLittleWatchesIsNotTaken(t *testing.T) {
	c := w1887Store(t, 3, 1<<30)
	for _, k := range []string{"shared", "own-1", "own-2"} {
		w1887Put(c, w1887As("alice"), k)
	}
	w1887Watch(t, "alice", "shared", "own-1", "own-2")
	w1887Watch(t, "dora", "shared")
	if !w1887Put(c, w1887As("bob"), "bob") {
		t.Fatal("RED: Bob was refused although Alice alone watches two cells")
	}
	w1887Has(t, c, true, "shared", "own-2", "bob")
	w1887Has(t, c, false, "own-1")
}

// A page that asks again for a cell it watches counts that cell once: Bob watches two,
// Alice three.
func TestWatched1887_ARefetchCountsItsOwnCellOnce(t *testing.T) {
	c := w1887Store(t, 4, 1<<30)
	hers := w1887Keys("alice", 3)
	for _, k := range append(hers, "bob-there") {
		w1887Put(c, w1887As("alice"), k)
	}
	w1887Watch(t, "alice", hers...)
	w1887Watch(t, "bob", "bob-there", "bob-gone")
	if !w1887Put(c, w1887As("bob"), "bob-gone") {
		t.Error("RED: Bob's second cell was not stored although Alice watches three")
	}
	w1887Has(t, c, true, "bob-there", "bob-gone")
	w1887Has(t, c, false, hers[0])
}

// A page that loads takes its places from the others, never from itself.
func TestWatched1887_APageLoadsWholeIntoAnAllWatchedStore(t *testing.T) {
	const n, widgets = 40, 16
	c := w1887Store(t, n, 1<<30)
	hers, his := w1887Keys("alice", n), w1887Keys("bob", widgets)
	for _, k := range hers {
		w1887Put(c, w1887As("alice"), k)
	}
	w1887Watch(t, "alice", hers...)
	for _, k := range his {
		if !w1887Put(c, w1887As("bob"), k) {
			t.Fatalf("RED: %s was not stored", k)
		}
	}
	w1887Has(t, c, true, his...)
	if got := c.evictSubscribedTotal.Load(); got != widgets {
		t.Errorf("RED: %d watched cells taken for a page of %d", got, widgets)
	}
}

// ── known limits (watched_cells.go) ──────────────────────────────────────────

// Just below the threshold a page that loads pushes out its own cells, and nobody
// else's; it settles after one more round, at the expense of whoever watches more.
func TestWatched1887_JustBelowTheThresholdAPageSettlesAfterOneMoreRound(t *testing.T) {
	const n, watched, widgets = 40, 36, 16
	c := w1887Store(t, n, 1<<30)
	hers, his := w1887Keys("alice", watched), w1887Keys("bob", widgets)
	for _, k := range append(append([]string{}, hers...), w1887Keys("free", n-watched)...) {
		w1887Put(c, w1887As("alice"), k)
	}
	w1887Watch(t, "alice", hers...)
	builds := 0
	for _, k := range his {
		if builds++; !w1887Put(c, w1887As("bob"), k) {
			t.Fatalf("RED: %s was not stored", k)
		}
	}
	w1887Has(t, c, true, hers...)
	w1887Has(t, c, false, his[:widgets-(n-watched)]...)
	w1887Has(t, c, true, his[widgets-(n-watched):]...)

	w1887Watch(t, "bob", his...)
	for _, k := range his { // the catch-up's round
		if !c.Has(k) {
			builds++
			w1887Put(c, w1887As("bob"), k)
		}
	}
	w1887Has(t, c, true, his...)
	if want := 2*widgets - (n - watched); builds != want {
		t.Errorf("%d builds for %d widgets, want %d", builds, widgets, want)
	}
	if got := c.evictSubscribedTotal.Load(); got != widgets-(n-watched) {
		t.Errorf("RED: %d watched cells taken", got)
	}
}

// Subscribed keys without a cell count for the threshold: a watched cell can go to a
// customer's write although an unwatched one is there. Its page is told.
func TestWatched1887_KeysWithoutACellCountForTheThreshold(t *testing.T) {
	c := w1887Store(t, 3, 1<<30)
	for _, k := range []string{"w", "free-1", "free-2"} {
		w1887Put(c, w1887As("alice"), k)
	}
	page := w1887Watch(t, "alice", append(w1887Keys("gone", 5), "w")...)
	if !w1887Put(c, w1887As("bob"), "bob") {
		t.Fatal("RED: the customer's write was not stored")
	}
	w1887Has(t, c, false, "w")
	w1887Has(t, c, true, "free-1", "free-2", "bob")
	if got, ok := drainOne(t, page.Keys, 5*time.Second); !ok || got != "w" {
		t.Errorf("RED: told %q (%v), want w", got, ok)
	}
}

// One large write takes what it may, and goes itself when that is not enough. The
// pages that lost a cell are told, the bounds hold, and nothing of it stays.
func TestWatched1887_ALargeWriteThatStillDoesNotFitGoesItself(t *testing.T) {
	c := w1887Store(t, 10, 100_000)
	body := func(n int) *ResolvedEntry { return w1887Entry(string(make([]byte, n))) }
	for _, k := range []string{"alice-0", "alice-1", "dora"} {
		c.putIfGen(w1887As("alice"), k, body(30_000), c.CaptureGen(k))
	}
	page := w1887Watch(t, "alice", "alice-0", "alice-1")
	w1887Watch(t, "dora", "dora")
	if c.putIfGen(w1887As("bob"), "large", body(90_000), c.CaptureGen("large")) {
		t.Error("RED: reported stored")
	}
	w1887Has(t, c, false, "large", "alice-0", "alice-1")
	w1887Has(t, c, true, "dora")
	for i := 0; i < 2; i++ {
		if _, ok := drainOne(t, page.Keys, 5*time.Second); !ok {
			t.Errorf("RED: Alice's page was told of %d cells, want 2", i)
		}
	}
	if c.Bytes() != 30_000 || c.Len() != 1 {
		t.Errorf("%d cells, %d bytes; want 1 and 30000", c.Len(), c.Bytes())
	}
}

// Where as many cells are watched as the store holds, a write that may take nothing
// from anybody looks for nothing: not even an unwatched cell, which only a
// customer's write then takes.
func TestWatched1887_AWriteThatMayTakeNothingIsNotStored(t *testing.T) {
	c := w1887Store(t, 2, 1<<30)
	w1887Put(c, w1887As("bob"), "free")
	w1887Put(c, w1887As("alice"), "w")
	w1887Watch(t, "alice", "w", "not-there", "not-there-either")
	if w1887Put(c, w1887Engine, "background") {
		t.Error("RED: the background write was stored")
	}
	if w1887Put(c, w1887As("alice"), "alice-more") {
		t.Error("RED: the write of who watches the most was stored")
	}
	w1887Has(t, c, true, "free", "w")
	if !w1887Put(c, w1887As("bob"), "page") {
		t.Error("RED: the customer's write was not stored")
	}
	w1887Has(t, c, false, "free")
	w1887Has(t, c, true, "w", "page")
}

// A write that is not stored says so on every path, leaves no dep edge behind, and
// tells nobody: its own request has the answer.
func TestWatched1887_ANotStoredWriteSaysSoAndLeavesNothing(t *testing.T) {
	c := w1887Store(t, 1, 1<<30)
	w1887Put(c, w1887As("alice"), "w")
	page := w1887Watch(t, "alice", "w", "new")
	gvr := gvrFlexes()
	for name, write := range map[string]func() bool{
		"put":      func() bool { return c.put("new", w1887Entry("new")) },
		"putIfGen": func() bool { return w1887Put(c, w1887Engine, "new") },
		"outcome": func() bool {
			return c.putIfGenOutcome(w1887Engine, "new", w1887Entry("new"), c.CaptureGen("new")).Stored()
		},
		"putThenRemark": func() bool { return c.putThenRemark(w1887Engine, "new", w1887Entry("new")).Stored() },
	} {
		Deps().Record(context.Background(), "new", gvr, "ns", "obj")
		if write() || c.Has("new") {
			t.Errorf("RED (%s): reported stored, or is there", name)
		}
		if n := Deps().OnUpdate(gvr, "ns", "obj"); n != 0 {
			t.Errorf("RED (%s): %d dep edges left for a cell that is not there", name, n)
		}
	}
	w1887Has(t, c, true, "w")
	if got, ok := drainOne(t, page.Keys, 150*time.Millisecond); ok {
		t.Errorf("RED: %q was announced", got)
	}
}

// A watched cell whose refresh no longer fits goes itself, and its page is told.
func TestWatched1887_ARefreshThatNoLongerFitsTellsItsPage(t *testing.T) {
	c := w1887Store(t, 10, 100_000)
	body := func(n int) string { return string(make([]byte, n)) }
	for _, k := range []string{"grows", "other"} {
		c.putIfGen(w1887As("alice"), k, w1887Entry(body(40_000)), c.CaptureGen(k))
	}
	page := w1887Watch(t, "alice", "grows", "other")
	if c.replaceIfGen(context.Background(), "grows", w1887Entry(body(80_000)), c.CaptureGen("grows")) {
		t.Error("RED: reported stored")
	}
	w1887Has(t, c, false, "grows")
	w1887Has(t, c, true, "other")
	if got, ok := drainOne(t, page.Keys, 5*time.Second); !ok || got != "grows" {
		t.Errorf("RED: told %q (%v), want grows", got, ok)
	}
	if c.Bytes() != 40_000 {
		t.Errorf("%d bytes counted for 40000", c.Bytes())
	}
}

// ── all together ─────────────────────────────────────────────────────────────

// Under -race: readers, writers, refreshes, pages and invalidations at once end, keep
// the bounds, and leave nothing behind. A deadlock between the store's lock and the
// hub's shows as the test's timeout.
func TestWatched1887_ConcurrentUseEndsAndKeepsTheBounds(t *testing.T) {
	for _, cells := range []int{3, 50} { // mostly watched, mostly not
		t.Run(fmt.Sprint(cells), func(t *testing.T) {
			c := w1887Store(t, cells, 1<<30)
			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng, who := rand.New(rand.NewSource(int64(g))), fmt.Sprintf("u%d", g)
					for i := 0; i < 2000; i++ {
						k := fmt.Sprintf("k%d", rng.Intn(120))
						switch rng.Intn(6) {
						case 0:
							c.Get(k)
						case 1:
							w1887Put(c, w1887As(who), k)
						case 2:
							w1887Put(c, w1887Engine, k)
						case 3:
							c.replaceIfGen(context.Background(), k, w1887Entry(k), c.CaptureGen(k))
						case 4:
							arm := map[string]struct{}{k: {}, "k1": {}, "k2": {}}
							s := SubscribeRefreshStreamAs(StaleSubject(who), arm)
							w1887Put(c, w1887As(who), fmt.Sprintf("k%d", rng.Intn(120)))
							s.Unsub()
						default:
							c.deleteForDep(k)
						}
						if n := c.Len(); n > cells {
							t.Errorf("RED: %d cells in a store of %d", n, cells)
							return
						}
					}
				}()
			}
			wg.Wait()
			w1887View(t)
			h := refreshHub()
			h.mu.RLock()
			if len(h.armedBy) != 0 || len(h.keySubs) != 0 {
				t.Errorf("RED: every page closed, %d people still watch %d cells", len(h.armedBy), len(h.keySubs))
			}
			h.mu.RUnlock()
			for _, k := range c.KeysForTest() {
				c.deleteForDep(k)
			}
			if c.Bytes() != 0 || c.Len() != 0 {
				t.Errorf("an emptied store counts %d cells, %d bytes", c.Len(), c.Bytes())
			}
		})
	}
}
