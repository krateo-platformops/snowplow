package dispatchers

// first_login_lane_full_store_1884_test.go — #1884: a full store takes a sign-in's
// landing page in place of its oldest cells, through the lane's PRODUCTION
// admission, the real seed primitives and the real store.

import (
	"context"
	"fmt"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// f1884Setup is l1646Setup with a store of `bound` entries and the lane's production
// admission instead of the harness's.
func f1884Setup(t *testing.T, bound int, users ...string) *l1646Env {
	t.Helper()
	t.Setenv("RESOLVED_CACHE_MAX_ENTRIES", fmt.Sprint(bound))
	env := l1646Setup(t, users...)
	env.lane.mu.Lock()
	env.lane.admit = laneAdmissionInputsFn
	env.lane.mu.Unlock()
	if maxEntries := cache.ResolvedCache().Load().MaxEntries; maxEntries != int64(bound) {
		t.Fatalf("PRECONDITION: a store of %d entries, got %d", bound, maxEntries)
	}
	return env
}

func f1884Old(i int) string { return fmt.Sprintf("old-%03d", i) }

// f1884Fill fills the store to its bound, old-000 first.
func f1884Fill(t *testing.T, env *l1646Env, bound int, user string) cacheHandle {
	t.Helper()
	_, h := l1646Key(t, l262CustomerCtx(user, []string{l262Group}), env.landing[0])
	for i := 0; i < bound; i++ {
		putFixture(h, f1884Old(i), &cache.ResolvedEntry{RawJSON: []byte("{}")})
	}
	if n := cache.ResolvedCache().Len(); n != bound {
		t.Fatalf("PRECONDITION: a full store holds %d, got %d", bound, n)
	}
	return h
}

// f1884Reserve is what the lane reserves for one sign-in.
func f1884Reserve(env *l1646Env) int { return landingUpperBound(env.nav.snapshot(), env.nav.roots()) }

func f1884LaneDone(t *testing.T, n uint64) {
	t.Helper()
	l1646WaitFor(t, "the lane to be done with every sign-in", func() bool {
		return laneCompleted.Load()+laneHandedBack.Load()+laneRejected.Load() >= n
	})
}

func TestLane1884_AFullStorePreparesASignIn_InPlaceOfTheOldestCells(t *testing.T) {
	const bound = 200
	env := f1884Setup(t, bound, "newbie")
	h := f1884Fill(t, env, bound, "newbie")
	h.Get(f1884Old(0)) // a customer read the oldest again: it is the newest now

	l1646Login(t, env, "newbie")
	f1884LaneDone(t, 1)
	if laneRejected.Load() != 0 || laneCompleted.Load() != 1 {
		t.Fatalf("a full store refused the sign-in: rejected=%d completed=%d handed_back=%d", laneRejected.Load(), laneCompleted.Load(), laneHandedBack.Load())
	}
	ctx := l262CustomerCtx("newbie", []string{l262Group})
	if w := l1646Warm(t, ctx, env.landing); w != len(env.landing) {
		t.Fatalf("%d/%d landing cells there", w, len(env.landing))
	}
	before := env.resolve.Load()
	for _, e := range env.landing {
		if rec := l1646Serve(env, ctx, e); rec.Code != 200 || rec.Header().Get(ServeOutcomeHeader) == serveOutcomeNames[serveOutcomeCold] {
			t.Fatalf("%s: %d, outcome %q", e.Name, rec.Code, rec.Header().Get(ServeOutcomeHeader))
		}
	}
	if got := env.resolve.Load() - before; got != 0 {
		t.Fatalf("the first page resolved %d widgets", got)
	}

	// Gone are the oldest, in order.
	if n := cache.ResolvedCache().Len(); n != bound {
		t.Fatalf("the store holds %d entries, its bound is %d", n, bound)
	}
	if !cache.ResolvedCache().Has(f1884Old(0)) {
		t.Fatal("a cell read just before the sign-in was displaced")
	}
	gone := 0
	for i := 1; i < bound; i++ {
		if !cache.ResolvedCache().Has(f1884Old(i)) {
			gone++
			if gone != i {
				t.Fatalf("%s is gone although an older cell is there", f1884Old(i))
			}
		}
	}
	if gone < len(env.landing) {
		t.Fatalf("%d cells displaced for %d landing cells", gone, len(env.landing))
	}
}

// Sign-ins under way together never displace each other's pages: they are reserved,
// and fit the store together.
func TestLane1884_ManySignInsAtOnce_EachKeepsItsWholeLandingPage(t *testing.T) {
	const n = 6
	users := make([]string, n)
	for i := range users {
		users[i] = "crowd" + itoaLine(i)
	}
	probe := f1884Reserve(&l1646Env{nav: l1646Declared(l1646Id)})
	bound := n * probe // exactly what they reserve
	env := f1884Setup(t, bound, users...)
	if got := f1884Reserve(env); got != probe {
		t.Fatalf("PRECONDITION: a sign-in reserves %d, computed %d", got, probe)
	}
	f1884Fill(t, env, bound, users[0])
	for _, u := range users {
		l1646Login(t, env, u)
	}
	f1884LaneDone(t, n)
	if laneRejected.Load() != 0 || laneCompleted.Load() != n {
		t.Fatalf("rejected=%d completed=%d handed_back=%d", laneRejected.Load(), laneCompleted.Load(), laneHandedBack.Load())
	}
	for _, u := range users {
		if w := l1646Warm(t, l262CustomerCtx(u, []string{l262Group}), env.landing); w != len(env.landing) {
			t.Fatalf("%s: %d/%d landing cells there", u, w, len(env.landing))
		}
	}
}

// The reservation: sign-ins whose pages do not fit the store together would displace
// each other, so the later one is the engine's; once the first is done, the next one
// gets in.
func TestLane1884_ASignInThatDoesNotFitBesideTheOthersGoesToTheEngine(t *testing.T) {
	probe := f1884Reserve(&l1646Env{nav: l1646Declared(l1646Id)})
	bound := 2*probe - 1
	env := f1884Setup(t, bound, "first", "second", "third")
	f1884Fill(t, env, bound, "first")
	release := make(chan struct{})
	prevBuild := laneBuildFn
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, r reseedRequest) error {
		<-release
		return prevBuild(ctx, d, r)
	}
	t.Cleanup(func() { laneBuildFn = prevBuild })

	l1646Login(t, env, "first")
	l1646WaitFor(t, "the first sign-in to be taken", func() bool { return laneEnqueued.Load() == 1 })
	l1646Login(t, env, "second")
	l1646WaitFor(t, "the second sign-in to be decided", func() bool { return laneRejected.Load()+laneEnqueued.Load() == 2 })
	if laneRejected.Load() != 1 {
		t.Fatal("two landing pages that do not fit the store together were both taken")
	}
	l1646WaitFor(t, "the refused sign-in to be pending for the engine", func() bool {
		_, ok := cache.DrainPendingLearnedClasses()[cache.LearnedClassKey("second", []string{l262Group})]
		return ok
	})
	close(release)
	l1646WaitFor(t, "the lane to go idle", func() bool {
		env.lane.mu.Lock()
		defer env.lane.mu.Unlock()
		return env.lane.workers == 0 && env.lane.reserved == 0
	})
	l1646Login(t, env, "third")
	l1646WaitFor(t, "the third sign-in to complete", func() bool { return laneCompleted.Load() == 2 })
}

// The process's real memory still decides, on an empty store too.
func TestLane1884_NoMemoryLeft_TheSignInGoesToTheEngine(t *testing.T) {
	env := f1884Setup(t, 1000, "newbie")
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 30 }, func() int64 { return 1 << 30 })
	t.Cleanup(restore)
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "the sign-in to be decided", func() bool { return laneRejected.Load()+laneEnqueued.Load() == 1 })
	if laneRejected.Load() != 1 {
		t.Fatal("the lane took a sign-in without memory for it")
	}
}

// The lane's room is the store's size; the budget of what the engine prepares on its
// own account stays the free room.
func TestLane1884_OnlyTheLaneMayDisplace(t *testing.T) {
	const bound = 100
	env := f1884Setup(t, bound, "newbie")
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 60 }, func() int64 { return 0 })
	t.Cleanup(restore)
	f1884Fill(t, env, bound, "newbie")
	load := cache.ResolvedCache().Load()
	maxBytes := load.MaxBytes
	if mem, entries, avg := laneStoreRoom(); mem != maxBytes || entries != bound || avg < 1 {
		t.Fatalf("lane: mem=%d entries=%d avg=%d, want %d %d and at least 1", mem, entries, avg, maxBytes, bound)
	}
	if mem, entries, _ := learnedMemoryInputs(); mem != maxBytes-load.Used() || entries != 0 {
		t.Fatalf("engine: mem=%d entries=%d on a full store", mem, entries)
	}
}
