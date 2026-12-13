// issue1815_cluster_list_tier_wake_test.go — #1815: a key added to the
// cluster_list tier must wake an idle refresher worker.
//
// THE DEFECT. nextDequeue (refresher_viewed.go) probes the cluster_list tier
// only BEFORE a worker blocks in the normal tier's Get. The viewed tier wakes
// such a worker on every insert (wakingQueue → wakeViewed); the cluster_list
// tier was built without one (refresher.go, base nil). So on an idle pool —
// every unviewed worker blocked in the normal Get, the reserved one parked — a
// cluster_list insert woke nobody. The key ran only when unrelated normal-tier
// work happened to arrive. On a quiet cluster that was never: #1815's consumer
// saw a cluster-wide cell frozen for 7+ minutes.
//
// WHY THE EXISTING TWO-TIER ARMS MISSED IT: they all enqueue BEFORE
// StartRefresher, so the first worker probes a non-empty tier. Every arm here
// enqueues AFTER the pool is started and idle.
package cache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// i1815IdleRefresher starts the real refresher pool (production parallelism)
// with one recording handler per class and waits until every worker is idle:
// the unviewed ones blocked in the normal Get, the reserved one parked.
func i1815IdleRefresher(t *testing.T, fn RefreshFunc) {
	t.Helper()
	RegisterRefreshFunc(CacheEntryClassApistage, fn)
	RegisterRefreshFunc("restactions", fn)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	StartRefresher(ctx)
	t.Cleanup(StopRefresher)
	r := refresherSingleton()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.priorityGetMu.Lock()
		idle := r.normalGetBlocked == max(r.parallelism-1, 1) &&
			(r.parallelism <= 1 || r.reserveWaiting == 1)
		r.priorityGetMu.Unlock()
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("refresher pool never went idle")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestIssue1815_ClusterListMarkOnIdlePoolIsRefreshed — a dirty mark of a
// registered cluster_list key, delivered through the production hook
// (onDirtyMark → routeDirty) AFTER the pool is idle, is refreshed without any
// other tier's traffic.
func TestIssue1815_ClusterListMarkOnIdlePoolIsRefreshed(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	resetRefresherForTwoTierTest(t)
	clKey := putAndKey(t, CacheEntryClassApistage, "i1815-cl-cell")
	RegisterClusterListKey(clKey)
	ran := make(chan string, 8)
	i1815IdleRefresher(t, func(_ context.Context, key string, _ ResolvedKeyInputs) error {
		ran <- key
		return nil
	})

	DirtyMarkForTest(clKey)
	select {
	case k := <-ran:
		if k != clKey {
			t.Fatalf("refreshed %q, want the cluster_list key", k)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("RED #1815: a cluster_list dirty mark on an idle pool was NOT refreshed within 2s — " +
			"no worker is woken by a cluster_list insert; it waits for unrelated normal-tier work")
	}
}

// TestIssue1815_ClusterListRetryOnIdlePoolRuns — the delayed re-add of a failed
// cluster_list refresh (AddRateLimited: the delaying queue inserts it later,
// with no caller in the loop) also wakes an idle worker. The retry is the
// refresh of a cell whose first attempt failed; without a wake it never runs.
func TestIssue1815_ClusterListRetryOnIdlePoolRuns(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	resetRefresherForTwoTierTest(t)
	clKey := putAndKey(t, CacheEntryClassApistage, "i1815-cl-retry")
	RegisterClusterListKey(clKey)
	var calls atomic.Int64
	done := make(chan struct{}, 1)
	i1815IdleRefresher(t, func(_ context.Context, _ string, _ ResolvedKeyInputs) error {
		if calls.Add(1) == 1 {
			return errors.New("i1815: transient")
		}
		done <- struct{}{}
		return nil
	})

	DirtyMarkForTest(clKey)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("RED #1815: the retry of a failed cluster_list refresh never ran on an idle pool "+
			"(handler calls %d, want 2) — the delayed re-add woke no worker", calls.Load())
	}
}
