//go:build unit

package cache

// provisional_refresher_1787_test.go — #1787, the refresher's side of "refresh
// work is for served cells", on the real refresher (the #383 harness).

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// R (the refresher) — the same rule in the refresher itself. A dirty mark on a
// provisional cell that awaits a type is dropped at admission, before any of
// its trigger GVRs is merged: nothing queued, no trigger left behind. A refresh queued by another road (the store's
// proactive refresh, a mark taken before the cell became provisional) is
// skipped at the dequeue. Neither resolves. With the record gone, the
// transition's mark refreshes the cell.
func TestIssue1787_R_TheRefresherDoesNotResolveACellThatStillAwaitsAType(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c, _, reResolves := start383(t)
	servableRemarks.reset()
	t.Cleanup(servableRemarks.reset)
	k, in := key383("r1787")
	if !c.PutResolved(provisionalVerdict1787(t, gvr1787a), k, &ResolvedEntry{RawJSON: []byte(`"p"`), Inputs: &in}) {
		t.Fatal("setup: the provisional store")
	}
	r := refresherSingleton()
	skipped0, enq0 := refreshSkippedUnservedTotal.Load(), r.enqueueTotal.Load()

	// Admission: a remark carrying two moved GVRs, as one call of the
	// refresher's dirty-mark hook (#383).
	Deps().enqueueRemark(k, []schema.GroupVersionResource{gvr1787b, g383Dep})
	if d := refreshSkippedUnservedTotal.Load() - skipped0; d != 1 {
		t.Fatalf("R RED: a dirty mark on a provisional cell that awaits a type was not dropped (skipped %d)", d)
	}
	if d := r.enqueueTotal.Load() - enq0; d != 0 {
		t.Fatalf("R RED: the dropped mark was queued %d time(s)", d)
	}
	if v, ok := r.triggerGVRByKey.Load(k); ok {
		t.Fatalf("R RED: the dropped mark left orphan triggers %+v (consumed only by a dequeue that does not come)", v)
	}

	// The dequeue: an enqueue that did not pass the admission.
	enqueueRefreshForTest(k)
	waitFor(t, 5*time.Second, "R RED: a queued refresh of a provisional cell that awaits a type was not skipped at the dequeue", func() bool {
		return refreshSkippedUnservedTotal.Load()-skipped0 == 2
	})
	time.Sleep(50 * time.Millisecond)
	if n := reResolves.Load(); n != 0 {
		t.Fatalf("R RED: the refresher resolved a cell nobody is served from %d time(s)", n)
	}
	if e, ok := c.GetNoTouch(k); !ok || !e.Provisional() {
		t.Fatal("R RED: the skipped refresh changed the cell")
	}

	// The transition drained the record: its mark is a refresh.
	if got := servableRemarks.drain(gvr1787a); len(got) != 1 {
		t.Fatalf("setup: drained %v", got)
	}
	Deps().enqueueRemark(k, []schema.GroupVersionResource{gvr1787a})
	waitFor(t, 5*time.Second, "R RED: with its record gone the cell is still not refreshed", func() bool {
		return reResolves.Load() == 1
	})
	if d := refreshSkippedUnservedTotal.Load() - skipped0; d != 2 {
		t.Fatalf("R RED: the transition's own mark was counted as skipped (%d)", d)
	}
}
