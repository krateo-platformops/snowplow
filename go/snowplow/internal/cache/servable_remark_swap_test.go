//go:build unit || integration

package cache

// servable_remark_swap_test.go — #1787: a store swap whose install heals a
// broken watch flips the GVR to servable with no sync completion and no confirm
// pass to observe it. The install is a servable-transition point too: the key
// recorded for the GVR is enqueued.

import (
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1787_Swap_InstallHealingTheWatchFiresTheRecord(t *testing.T) {
	// A clean store and record. The tracker is never reset here: the swap
	// fixture's dependency worker outlives the watcher's Stop, and a reset under
	// it is a race of the harness, not of the code under test.
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("CACHE_ENABLED", "true")
	resetResolvedCacheForTest()
	servableRemarks.reset()
	t.Cleanup(resetResolvedCacheForTest)
	t.Cleanup(servableRemarks.reset)
	gvr := swapGVR(t)
	f := newSwapFix(t, gvr, objs(gvr, 2))
	f.confirm()

	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "swap1787"}
	key := ComputeKey(in)
	// The first put of a process can be declined while the store is not admitting yet: retry.
	waitFor(t, 15*time.Second, "the cell is stored", func() bool {
		return ResolvedCache().put(key, &ResolvedEntry{RawJSON: []byte(`{"v":1}`), Inputs: &in})
	})
	if !ResolvedCache().Has(key) {
		t.Fatal("PRE: the recorded key must be resident")
	}

	var mu sync.Mutex
	marked := map[string]int{}
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		mu.Lock()
		marked[k]++
		mu.Unlock()
	})
	t.Cleanup(func() { Deps().SetRefreshHook(nil) })

	// The live copy's watch drops: the GVR is not servable, and a declined key is
	// recorded against it.
	f.rw.FireWatchError(gvr)
	if f.rw.IsServable(gvr) {
		t.Fatal("PRE: a broken watch must leave the GVR unservable")
	}
	servableRemarks.add(gvr, key)

	// A swap's healthy candidate is installed: its own watch state replaces the
	// broken one, with no confirm pass and no sync completion in between.
	f.clusterSet(swapObj(gvr, "o01", "2", "v2"))
	f.request(reasonDivergence, swapKey("o01"))
	f.awaitSwaps(1)
	if !f.rw.IsServable(gvr) {
		t.Fatal("PRE: the install must have healed the watch")
	}
	waitFor(t, 15*time.Second, "the install enqueues the recorded key (Swap RED: the heal flipped servability without firing)", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return marked[key] > 0
	})
	if ServableRemarkHeldForTest(gvr, key) {
		t.Fatal("the record outlived the enqueue")
	}
}
