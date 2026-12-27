// stored_result_of_a_list_test.go — widgets whose page is cut from a stored full list, and
// the memo that keeps the cut for the next widget with the same page. A kept cut is reused
// only while the list it was cut from is unchanged:
//
//	S1 the widget is refreshed before the list (the refresher's memo);
//	S2 the list leaves the store and comes back, and nothing else changes;
//	S3 widgets are prepared while the list is being refreshed (the memo of the preparation);
//	S4 as much is reused as before, whatever the memo judges: per change one cut for 44
//	   widgets, and none while nothing changes. Its last line is what a paired comparison
//	   of two builds reads.
//
// Real: apiref.Resolve with its memo and the full-list serve, the store and the dep tracker.
// The queue is the test's own, so that the order is exact.

package apiref

import (
	"context"
	"fmt"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const storedListRA = "ra-stored-list"

type storedListRig struct {
	t       *testing.T
	base    context.Context
	content string // what the full list holds when it is next resolved
	resolve func(context.Context, int, int) (map[string]any, error)
	memo    *cache.SeedResolveMemo
	listKey string
	listIn  cache.ResolvedKeyInputs
	queue   []string
	queued  map[string]bool
	done    int // refreshes run
}

func newStoredListRig(t *testing.T) *storedListRig {
	t.Helper()
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	edge3NewWatcher(t, append(f6BuildFixture(), edge3RAUnstructured(edge3BackingNS, storedListRA))...)
	if added, synced := cache.Global().EnsureResourceType(gvr()); added {
		select {
		case <-synced:
		case <-time.After(5 * time.Second):
			t.Fatal("SETUP: the restactions informer did not sync")
		}
	}
	if !edge3WaitServable(t, gvr(), 3*time.Second) {
		t.Fatal("SETUP: restactions never became servable")
	}
	cache.Deps().SetStore(cache.ResolvedCache())
	r := &storedListRig{t: t, base: f6CtxWithUser(t, "admin", []string{"system:masters"}),
		content: "OLD", memo: cache.NewSeedResolveMemo(), queued: map[string]bool{}}
	t.Cleanup(cache.TrackDepMoves(r.memo)) // as both owners of a memo do
	r.resolve = edge3StubResolveRA(t, &r.content, edge3BackingGVR())
	r.listIn = f6KeyInputs(gvr().Group, gvr().Version, gvr().Resource, edge3BackingNS, storedListRA, "C:crb-a-f6-uid", nil)
	r.listKey = cache.ComputeKey(r.listIn)
	r.storeList()
	cache.Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		// Production asks for this at every mark. A verdict younger than 60 s stays, so in
		// that time the widget still takes the cut path: the case these tests are about.
		cache.InvalidateSliceabilityForKey(k)
		if !r.queued[k] {
			r.queued[k] = true
			r.queue = append(r.queue, k)
		}
	})
	return r
}

// storeList resolves and stores the full list as a first request does, with the verdict
// that a page may be cut from it.
func (r *storedListRig) storeList() {
	r.t.Helper()
	full, err := r.resolve(cache.WithL1KeyContext(r.base, r.listKey), 0, 0)
	if err != nil {
		r.t.Fatalf("the full list: %v", err)
	}
	cache.ResolvedCache().PutRAFullList(fixtureStoreVerdict, r.listKey, r.listIn, full)
	if !cache.ResolvedCache().Has(r.listKey) {
		r.t.Fatal("SETUP: the full list is not stored")
	}
	cache.Deps().Record(context.Background(), r.listKey, gvr(), edge3BackingNS, storedListRA)
	r.verdict()
}

func (r *storedListRig) verdict() {
	cache.RecordSliceability(r.listKey, seedFullListShape(gvr(), edge3BackingNS, storedListRA, ra(raSliceJQ)), true)
}

// page resolves the page of the widget whose key ctx carries, with the memo.
func (r *storedListRig) page(ctx context.Context) map[string]any {
	r.t.Helper()
	body, err := Resolve(cache.WithSeedResolveMemo(ctx, r.memo), ResolveOptions{
		ApiRef: templatesv1.ObjectReference{
			Reference:  templatesv1.Reference{Name: storedListRA, Namespace: edge3BackingNS},
			Resource:   "restactions",
			APIVersion: "templates.krateo.io/v1",
		},
		PerPage: 5, Page: 1,
	})
	if err != nil {
		r.t.Fatalf("Resolve: %v", err)
	}
	return body
}

// prepare stores widget w as the preparation at the start does.
func (r *storedListRig) prepare(w string) {
	r.t.Helper()
	ctx := cache.WithL1KeyContext(r.base, w)
	body := r.page(ctx)
	cache.ResolvedCache().PutResolvedThenRemark(ctx, fixtureStoreVerdict, w,
		&cache.ResolvedEntry{RawJSON: edge3MustJSON(r.t, body), Inputs: edge3WidgetInputs(w)})
}

// refresh takes key out of the queue and refreshes it in the refresher's own order.
func (r *storedListRig) refresh(key string) {
	r.t.Helper()
	at := -1
	for i, k := range r.queue {
		if k == key {
			at = i
		}
	}
	if at < 0 {
		r.t.Fatalf("PRECONDITION: %s is not waiting; waiting: %v", key, r.queue)
	}
	r.queue = append(r.queue[:at:at], r.queue[at+1:]...)
	delete(r.queued, key)
	r.done++
	gen := cache.ResolvedCache().CaptureGen(key)
	ctx := cache.WithL1KeyContext(r.base, key)
	e := &cache.ResolvedEntry{Inputs: edge3WidgetInputs(key)}
	if key == r.listKey {
		full, err := r.resolve(ctx, 0, 0)
		if err != nil {
			r.t.Fatalf("the full list: %v", err)
		}
		in := r.listIn
		e.Inputs, e.RawJSON = &in, edge3MustJSON(r.t, full)
	} else {
		e.RawJSON = edge3MustJSON(r.t, r.page(ctx))
	}
	if !cache.ResolvedCache().ReplaceResolvedIfGen(ctx, fixtureStoreVerdict, key, e, gen) {
		r.t.Fatalf("the refresh of %s is not stored", key)
	}
}

// drain refreshes what waits, in order, until nothing does. It gives up after limit more.
func (r *storedListRig) drain(limit int) {
	r.t.Helper()
	for n := 0; len(r.queue) > 0; n++ {
		if n == limit {
			r.t.Errorf("RED: %d refreshes with nothing changed, and still waiting: %v", n, r.queue)
			return
		}
		r.refresh(r.queue[0])
	}
}

func (r *storedListRig) change(content string) {
	r.content = content
	cache.Deps().OnUpdate(edge3BackingGVR(), edge3BackingNS, edge3BackingName)
}

// The shortest order: the object changes, the widget is refreshed from the list as it was,
// then the list is refreshed.
func TestStoredResultOfAList_S1_TheWidgetIsRefreshedBeforeTheList(t *testing.T) {
	r := newStoredListRig(t)
	const w = "L1_stored_list_a"
	r.prepare(w)
	r.change("NEW")
	if len(r.queue) != 2 {
		t.Fatalf("PRECONDITION: the change marks the widget and the list, waiting: %v", r.queue)
	}
	hits := cache.RAFullListServeSnapshot().Hit
	r.refresh(w)
	if !seed406Has(t, w, "OLD") {
		t.Fatal("PRECONDITION: this refresh is not cut from the list as it was")
	}
	r.refresh(r.listKey)
	r.drain(20)
	if !seed406Has(t, w, "NEW") {
		t.Error("RED: the widget keeps the old content")
	}
	if r.done != 3 {
		t.Errorf("RED: %d refreshes, want 3: the widget, the list, the widget", r.done)
	}
	if got := cache.RAFullListServeSnapshot().Hit - hits; got != 2 {
		t.Errorf("RED: the list was cut %d times, want 2", got)
	}
}

// The list leaves the store and comes back: the same content under another version. No
// object has changed, so nothing but the list itself says that the kept cut is not its.
func TestStoredResultOfAList_S2_TheListLeavesTheStoreAndComesBack(t *testing.T) {
	r := newStoredListRig(t)
	const w = "L1_stored_list_a"
	r.prepare(w)
	if len(r.queue) != 0 {
		t.Fatalf("PRECONDITION: waiting before anything happened: %v", r.queue)
	}
	cache.ResolvedCache().DeleteForTest(r.listKey)
	r.storeList()
	if len(r.queue) != 1 || r.queue[0] != w {
		t.Fatalf("PRECONDITION: the list that came back marks the widget and nothing else, waiting: %v", r.queue)
	}
	r.drain(20)
	if r.done != 1 {
		t.Errorf("RED: %d refreshes, want 1", r.done)
	}
	if !seed406Has(t, w, "OLD") {
		t.Error("RED: the widget lost its content")
	}
}

// The preparation has a memo of its own: a widget prepared after the list was refreshed
// gets the new list, and needs no refresh.
func TestStoredResultOfAList_S3_WidgetsPreparedWhileTheListIsRefreshed(t *testing.T) {
	r := newStoredListRig(t)
	const before, after = "L1_stored_list_a", "L1_stored_list_b"
	r.change("NEW") // no widget is stored yet: only the list is marked
	r.prepare(before)
	if !seed406Has(t, before, "OLD") {
		t.Fatal("PRECONDITION: the first widget is not cut from the list as it was")
	}
	r.refresh(r.listKey)
	r.prepare(after)
	if !seed406Has(t, after, "NEW") {
		t.Error("RED: a widget is prepared with a list that is no longer stored")
	}
	if r.queued[after] {
		t.Error("RED: the widget just prepared must be refreshed at once")
	}
	r.drain(20)
	for _, w := range []string{before, after} {
		if !seed406Has(t, w, "NEW") {
			t.Errorf("RED: %s keeps the old content", w)
		}
	}
}

func TestStoredResultOfAList_S4_AsMuchIsReusedAsBefore(t *testing.T) {
	r := newStoredListRig(t)
	const widgets, rounds = 44, 100
	names := make([]string, widgets)
	for i := range names {
		names[i] = "L1_stored_list_" + itoa2(i)
		r.prepare(names[i])
	}
	start := time.Now()
	for n := 1; n <= rounds; n++ {
		r.verdict() // keep it young, so that every round cuts
		hits0, misses0 := r.memo.Stats()
		r.change(fmt.Sprintf("R%03d", n))
		r.refresh(r.listKey)
		r.drain(2 * widgets)
		if hits, misses := r.memo.Stats(); misses-misses0 != 1 || hits-hits0 != widgets-1 {
			t.Fatalf("RED: round %d, a change: %d cuts and %d reused, want 1 and %d", n, misses-misses0, hits-hits0, widgets-1)
		}

		// The same widgets again, for another reason: the list has not changed.
		hits0, misses0 = r.memo.Stats()
		for _, w := range names {
			r.queued[w] = true
			r.queue = append(r.queue, w)
		}
		r.drain(2 * widgets)
		if hits, misses := r.memo.Stats(); misses != misses0 || hits-hits0 != widgets {
			t.Fatalf("RED: round %d, nothing changed: %d cuts and %d reused, want 0 and %d", n, misses-misses0, hits-hits0, widgets)
		}
	}
	took := time.Since(start)
	for _, w := range names {
		if !seed406Has(t, w, fmt.Sprintf("R%03d", rounds)) {
			t.Fatalf("RED: %s does not hold the last content", w)
		}
	}
	if want := rounds * (1 + 2*widgets); r.done != want {
		t.Fatalf("RED: %d refreshes, want %d", r.done, want)
	}
	hits, misses := r.memo.Stats()
	t.Logf("SPEED refreshes=%d hits=%d misses=%d per_second=%.0f", r.done, hits, misses, float64(r.done)/took.Seconds())
}
