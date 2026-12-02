// issue1714_same_rv_update_test.go — #1714: a relist or resync replays every
// object of a LIVE informer as an UPDATE whose old and new objects carry the
// same resourceVersion. The dep handler used to dirty-mark every dependent of
// every one of them (1.31M marks in 45 s during a control-plane resize).
//
// WHAT THIS DRIVES. A real ResourceWatcher over a fake dynamic client whose
// objects carry a resourceVersion. The fake tracker keeps the version the
// caller supplies on Update, so an Update with the same version produces
// exactly the informer UPDATE a relist replay does. The swap path is driven
// through the same handler's onSwapUpdate, the entry the handler adapter uses.
//
// Assertions are on side effects: events_submitted_total, dirty_mark_total on
// per-object exact dependents, and the counters by source.

package cache

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

const issue1714N = 6

func issue1714Obj(gvr schema.GroupVersionResource, name, rv, body string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.GroupVersion().String(),
		"kind":       "Paragraph",
		"metadata":   map[string]any{"namespace": issue688NS, "name": name, "resourceVersion": rv},
		"spec":       map[string]any{"body": body},
	}}
}

// issue1714Setup registers a watcher over the fake cluster, replaces its
// seeded objects with issue1714N objects at RV "100", and records one exact
// dependent per object (its own L1 key).
func issue1714Setup(t *testing.T) (*ResourceWatcher, *dynamicfake.FakeDynamicClient, schema.GroupVersionResource) {
	t.Helper()
	gvr := issue688GVR()
	rw, dyn, _ := issue688Watcher(t, gvr)
	for i := 0; i < issue688InitialCount; i++ {
		_ = dyn.Resource(gvr).Namespace(issue688NS).Delete(context.Background(), fmt.Sprintf("p-%d", i), metav1.DeleteOptions{})
	}
	for i := 0; i < issue1714N; i++ {
		n := fmt.Sprintf("q-%d", i)
		if _, err := dyn.Resource(gvr).Namespace(issue688NS).Create(context.Background(), issue1714Obj(gvr, n, "100", n), metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	issue688Register(t, rw, gvr)
	for i := 0; i < issue1714N; i++ {
		waitIndexer(t, rw, gvr, issue688NS, fmt.Sprintf("q-%d", i), true)
	}
	store := newResolvedCache(100, 1<<20, time.Hour)
	Deps().SetStore(store)
	for i := 0; i < issue1714N; i++ {
		key := fmt.Sprintf("L1_issue1714_%d", i)
		store.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: widgetInputs(gvr, issue688NS, fmt.Sprintf("q-%d", i))})
		Deps().Record(context.Background(), key, gvr, issue688NS, fmt.Sprintf("q-%d", i))
	}
	issue688Drain()
	return rw, dyn, gvr
}

func issue1714Update(t *testing.T, dyn *dynamicfake.FakeDynamicClient, gvr schema.GroupVersionResource, name, rv, body string) {
	t.Helper()
	if _, err := dyn.Resource(gvr).Namespace(issue688NS).Update(context.Background(), issue1714Obj(gvr, name, rv, body), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update %s: %v", name, err)
	}
}

func issue1714Marks() uint64 { return Deps().Stats().DirtyMarkTotal }

// issue1714WaitFor polls until f() holds or the harness bound passes.
func issue1714WaitFor(f func() bool) {
	deadline := time.Now().Add(harnessWaitBound)
	for !f() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	issue688Drain()
}

// TestIssue1714_InformerRelistReplayMarksNothing is the informer path. A
// replay of N unchanged objects marks 0 and counts N; a replay carrying one
// changed object (different version) marks exactly that object's dependent.
func TestIssue1714_InformerRelistReplayMarksNothing(t *testing.T) {
	defer withCleanDepWatch(t)()
	_, dyn, gvr := issue1714Setup(t)

	b := DepWatchStatsSnapshot()
	m0 := issue1714Marks()
	for i := 0; i < issue1714N; i++ {
		issue1714Update(t, dyn, gvr, fmt.Sprintf("q-%d", i), "100", fmt.Sprintf("q-%d", i))
	}
	issue1714WaitFor(func() bool { return DepWatchStatsSnapshot().UpdateSameRVWatch-b.UpdateSameRVWatch >= issue1714N })
	a := DepWatchStatsSnapshot()
	if got := a.UpdateSameRVWatch - b.UpdateSameRVWatch; got != issue1714N {
		t.Fatalf("update_same_rv_watch_total moved %d, want %d", got, issue1714N)
	}
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 0 {
		t.Errorf("%d dep events submitted for a replay of unchanged objects, want 0", got)
	}
	if got := issue1714Marks() - m0; got != 0 {
		t.Errorf("%d dirty marks for a replay of unchanged objects, want 0", got)
	}
	if got := a.UpdateSameRVSwap - b.UpdateSameRVSwap; got != 0 {
		t.Errorf("swap counter moved %d on the informer path", got)
	}

	// Replay with one changed object (a missed event): different version.
	b = DepWatchStatsSnapshot()
	m0 = issue1714Marks()
	for i := 0; i < issue1714N; i++ {
		if i == 3 {
			issue1714Update(t, dyn, gvr, "q-3", "101", "changed")
			continue
		}
		issue1714Update(t, dyn, gvr, fmt.Sprintf("q-%d", i), "100", fmt.Sprintf("q-%d", i))
	}
	issue1714WaitFor(func() bool {
		return DepWatchStatsSnapshot().UpdateSameRVWatch-b.UpdateSameRVWatch >= issue1714N-1 &&
			DepWatchStatsSnapshot().EventsSubmitted-b.EventsSubmitted >= 1
	})
	a = DepWatchStatsSnapshot()
	if got := a.UpdateSameRVWatch - b.UpdateSameRVWatch; got != issue1714N-1 {
		t.Errorf("update_same_rv_watch_total moved %d, want %d", got, issue1714N-1)
	}
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 1 {
		t.Errorf("%d dep events submitted, want exactly the changed object's 1", got)
	}
	if got := issue1714Marks() - m0; got != 1 {
		t.Errorf("%d dirty marks, want exactly the changed object's one dependent", got)
	}

	// Same version, DIFFERENT content (a shared-factory relist under a widened
	// schema): must mark once, counted as changed, never as a dropped replay.
	b = DepWatchStatsSnapshot()
	m0 = issue1714Marks()
	issue1714Update(t, dyn, gvr, "q-1", "100", "widened")
	issue1714WaitFor(func() bool { return DepWatchStatsSnapshot().EventsSubmitted-b.EventsSubmitted >= 1 })
	a = DepWatchStatsSnapshot()
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 1 {
		t.Errorf("same-version different-content watch UPDATE submitted %d events, want 1", got)
	}
	if got := issue1714Marks() - m0; got != 1 {
		t.Errorf("same-version different-content watch UPDATE marked %d, want 1", got)
	}
	if got := a.UpdateSameRVChangedWatch - b.UpdateSameRVChangedWatch; got != 1 {
		t.Errorf("update_same_rv_changed_watch_total moved %d, want 1", got)
	}
	if got := a.UpdateSameRVWatch - b.UpdateSameRVWatch; got != 0 {
		t.Errorf("a changed UPDATE was counted as a dropped replay (%d)", got)
	}
}

// TestIssue1714_SwapDeliveryKeepsSameVersionDifferentBytes is the swap path.
// A swap UPDATE with identical version AND bytes is a replay and is dropped;
// the same version with different bytes (a same-version schema widen) must
// still mark, and a missing version never drops.
func TestIssue1714_SwapDeliveryKeepsSameVersionDifferentBytes(t *testing.T) {
	defer withCleanDepWatch(t)()
	rw, _, gvr := issue1714Setup(t)
	h := rw.depEventHandler(gvr)
	mk := func(name, rv, body string) *bytesObject {
		bo, err := newBytesObject(issue1714Obj(gvr, name, rv, body))
		if err != nil {
			t.Fatalf("newBytesObject: %v", err)
		}
		return bo
	}

	// N identical replays: dropped, counted under the swap source.
	b := DepWatchStatsSnapshot()
	m0 := issue1714Marks()
	for i := 0; i < issue1714N; i++ {
		n := fmt.Sprintf("q-%d", i)
		h.onSwapUpdate(mk(n, "100", n), mk(n, "100", n))
	}
	issue688Drain()
	a := DepWatchStatsSnapshot()
	if got := a.UpdateSameRVSwap - b.UpdateSameRVSwap; got != issue1714N {
		t.Errorf("update_same_rv_store_swap_total moved %d, want %d", got, issue1714N)
	}
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 0 {
		t.Errorf("%d events submitted for identical swap replays, want 0", got)
	}
	if got := issue1714Marks() - m0; got != 0 {
		t.Errorf("%d dirty marks for identical swap replays, want 0", got)
	}

	// Same version, different bytes: must mark exactly that object.
	b = DepWatchStatsSnapshot()
	m0 = issue1714Marks()
	h.onSwapUpdate(mk("q-2", "100", "q-2"), mk("q-2", "100", "widened"))
	issue1714WaitFor(func() bool { return DepWatchStatsSnapshot().EventsSubmitted-b.EventsSubmitted >= 1 })
	a = DepWatchStatsSnapshot()
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 1 {
		t.Errorf("same-version different-bytes swap UPDATE submitted %d events, want 1", got)
	}
	if got := issue1714Marks() - m0; got != 1 {
		t.Errorf("same-version different-bytes swap UPDATE marked %d, want 1", got)
	}
	if got := a.UpdateSameRVSwap - b.UpdateSameRVSwap; got != 0 {
		t.Errorf("a changed swap UPDATE was counted as a dropped replay (%d)", got)
	}
	if got := a.UpdateSameRVChangedSwap - b.UpdateSameRVChangedSwap; got != 1 {
		t.Errorf("update_same_rv_changed_store_swap_total moved %d, want 1", got)
	}

	// A different version marks; a missing version on either side marks.
	b = DepWatchStatsSnapshot()
	h.onSwapUpdate(mk("q-4", "100", "q-4"), mk("q-4", "101", "q-4"))
	h.onSwapUpdate(mk("q-5", "", "q-5"), mk("q-5", "", "q-5"))
	issue1714WaitFor(func() bool { return DepWatchStatsSnapshot().EventsSubmitted-b.EventsSubmitted >= 2 })
	a = DepWatchStatsSnapshot()
	if got := a.EventsSubmitted - b.EventsSubmitted; got != 2 {
		t.Errorf("different-version and missing-version swap UPDATEs submitted %d events, want 2", got)
	}
}

// TestIssue1714_SameRVPredicate pins the decision table at the unit level.
func TestIssue1714_SameRVPredicate(t *testing.T) {
	gvr := issue688GVR()
	u := func(rv, body string) *unstructured.Unstructured { return issue1714Obj(gvr, "x", rv, body) }
	cases := []struct {
		name     string
		old, new any
		want     sameRVClass
	}{
		{"same rv same content", u("5", "b"), u("5", "b"), sameRVReplay},
		{"same rv different content", u("5", "b"), u("5", "c"), sameRVContentChanged},
		{"different rv", u("5", "b"), u("6", "b"), sameRVNone},
		{"old empty", u("", "b"), u("5", "b"), sameRVNone},
		{"new empty", u("5", "b"), u("", "b"), sameRVNone},
		{"both empty", u("", "b"), u("", "b"), sameRVNone},
		{"nil old", nil, u("5", "b"), sameRVNone},
		{"not an object", "x", "x", sameRVNone},
	}
	for _, c := range cases {
		if got := classifySameRV(c.old, c.new); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

// BenchmarkIssue1714_ClassifySameRV is the cost of the predicate per UPDATE on
// a composition-shaped bytesObject (a relist hands the handler two distinct
// allocations, so the pointer fast path never applies: identical content is
// the worst case, a full compare). Compare with BenchmarkScaleFanOut_OnObjectEvent,
// the dirty-mark each dropped UPDATE saves.
func BenchmarkIssue1714_ClassifySameRV(b *testing.B) {
	gvr := issue688GVR()
	for _, kb := range []int{4, 32, 256} {
		mk := func() *bytesObject {
			u := issue1714Obj(gvr, "comp", "100", "x")
			items := make([]any, 0, kb*8)
			for i := 0; i < kb*8; i++ { // ~128 B per entry
				items = append(items, map[string]any{"type": "Ready", "reason": "Available", "msg": fmt.Sprintf("condition-%05d", i)})
			}
			u.Object["status"] = map[string]any{"conditions": items}
			bo, err := newBytesObject(u)
			if err != nil {
				b.Fatal(err)
			}
			return bo
		}
		oldO, newO := mk(), mk()
		b.Run(fmt.Sprintf("identical_%dKB", len(newO.raw)/1024), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(newO.raw)))
			for i := 0; i < b.N; i++ {
				if classifySameRV(oldO, newO) != sameRVReplay {
					b.Fatal("not a replay")
				}
			}
		})
	}
}
