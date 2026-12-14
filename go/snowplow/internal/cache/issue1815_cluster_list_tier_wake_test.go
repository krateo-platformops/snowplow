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

// TestIssue1815_N1_OneWakeForAViewedAndAClusterListKeyRunsBoth — the viewed
// tier and the cluster_list tier wake an idle worker through the SAME normal-
// queue key (viewedWakeKey), and the queue holds one copy of it: a viewed wake
// and a cluster_list wake added before a worker takes the key arrive as ONE.
// The worker that takes it must chain a wake on the keys waiting in BOTH
// tiers; a chain that tests each tier for more than one key sees 1 and 1 and
// wakes nobody, so the second key waits for unrelated work.
//
// White-box, deterministic: p=3. The reserved worker holds the viewed slot it
// took for v0 (blocked); the two unviewed workers are blocked in the normal
// Get. v1 (viewed) and c1 (cluster_list) are marked through the production
// hook with the wakes held off (no worker reads as blocked for the marks), then
// ONE wake key is added — the merged wake. v1 and c1 each block until the other
// has started: both must start, on two workers.
func TestIssue1815_N1_OneWakeForAViewedAndAClusterListKeyRunsBoth(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	terminalEnv(t)
	cleanup := withCleanRefresher(t, 3, 0)
	t.Cleanup(cleanup)
	_, keys := terminalFixtureNoReset(t, 3)
	v0, v1, c1 := keys[0], keys[1], keys[2]
	RegisterClusterListKey(c1)
	viewed765Arm(t, v0, v1)

	release := make(chan struct{})
	var startedV1, startedC1 atomic.Bool
	v0Started := make(chan struct{})
	both := make(chan struct{})
	var bothOnce atomic.Bool
	RegisterRefreshFunc("widgets", func(_ context.Context, k string, _ ResolvedKeyInputs) error {
		switch k {
		case v0:
			close(v0Started)
		case v1:
			startedV1.Store(true)
		case c1:
			startedC1.Store(true)
		}
		if startedV1.Load() && startedC1.Load() && bothOnce.CompareAndSwap(false, true) {
			close(both)
		}
		if k == v0 {
			<-release
			return nil
		}
		select {
		case <-both:
		case <-release:
		}
		return nil
	})
	t.Cleanup(func() { close(release) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	StartRefresher(ctx)
	r := refresherSingleton()
	state := func() (blocked, reserve, viewedActive int) {
		r.priorityGetMu.Lock()
		defer r.priorityGetMu.Unlock()
		return r.normalGetBlocked, r.reserveWaiting, r.viewedActive
	}
	waitFor(t, 5*time.Second, "two workers blocked in the normal Get, the reserved one parked", func() bool {
		b, rw, _ := state()
		return b == 2 && rw == 1
	})

	terminalMark([]string{v0})
	select {
	case <-v0Started:
	case <-time.After(5 * time.Second):
		t.Fatalf("PRECONDITION: v0 never started")
	}
	waitFor(t, 5*time.Second, "v0 holds the viewed slot; two workers blocked in the normal Get", func() bool {
		b, rw, va := state()
		return b == 2 && rw == 0 && va == 1
	})

	// The marks, with their wakes held off.
	r.priorityGetMu.Lock()
	saved := r.normalGetBlocked
	r.normalGetBlocked = 0
	r.priorityGetMu.Unlock()
	terminalMark([]string{v1, c1})
	r.priorityGetMu.Lock()
	r.normalGetBlocked = saved
	r.priorityGetMu.Unlock()
	if vl, cl, nl := r.viewedQueue.Len(), r.clusterListQueue.Len(), r.queue.Len(); vl != 1 || cl != 1 || nl != 0 {
		t.Fatalf("PRECONDITION: viewed %d, cluster_list %d, normal %d queued; want 1, 1, 0", vl, cl, nl)
	}

	r.queue.Add(viewedWakeKey) // the merged wake
	select {
	case <-both:
	case <-time.After(2 * time.Second):
		t.Fatalf("RED #1815 N1: one wake for a viewed key and a cluster_list key started v1=%v c1=%v within 2s — "+
			"the worker that took the wake chained none: each tier held one key", startedV1.Load(), startedC1.Load())
	}
}
