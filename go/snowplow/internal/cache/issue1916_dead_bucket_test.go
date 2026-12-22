//go:build unit || integration

package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// TestIssue1916_ARecordDoesNotWaitForWhoeverEndedTheBucket — the bucket is marked dead
// and the goroutine that did it has not removed it yet, perhaps not for a long time. The
// record removes it and goes on.
func TestIssue1916_ARecordDoesNotWaitForWhoeverEndedTheBucket(t *testing.T) {
	d := newTestDepTracker(t, 10)
	dk := DepKey{GVR: gvr1916, Namespace: "ns", Name: "a"}
	dead := new(keySet)
	dead.count.Store(bucketDead)
	d.forward.Store(dk, dead)
	d.coordinates.Add(1)
	done := make(chan struct{})
	go func() { defer close(done); d.Record(context.Background(), "answer", gvr1916, "ns", "a") }()
	select {
	case <-done:
	case <-time.After(20 * time.Second): // only ever reached when it fails
		dead.count.Store(0) // let the goroutine end
		t.Fatal("RED #1916: the record spins on a dead bucket")
	}
	d.dropDeadBucket(dk, dead) // the one that marked it comes back
	if got := reached1916(d, "ns", "a"); !got["answer"] {
		t.Fatalf("a change reaches %v, want the answer", got)
	}
	books1916(t, d, 1)
}

// TestIssue1916_TwoRecordsOfOneDependency — both looked before either was in. The edge
// takes one place in the bucket, so the bucket ends with the answer.
func TestIssue1916_TwoRecordsOfOneDependency(t *testing.T) {
	ctx := context.Background()
	d := newTestDepTracker(t, 10)
	passed := at1916(t, "loaded", "answer", func() { d.Record(ctx, "answer", gvr1916, "ns", "a") })
	d.Record(ctx, "answer", gvr1916, "ns", "a")
	if passed.Load() != 2 {
		t.Fatalf("HARNESS: %d records looked, want 2", passed.Load())
	}
	books1916(t, d, 1)
	d.RemoveL1Key("answer")
	books1916(t, d, 0)
}

// TestIssue1916_TheSweepAndAWriteTakeTurns — the sweep of drop marks takes a set away that
// a resolve has just picked up, and stops before it marks it gone. The resolve goes on and
// stores its answer. Had the sweep not held the store lock, the write would find the first
// dependency still in its bucket, and the sweep would then take it out.
func TestIssue1916_TheSweepAndAWriteTakeTurns(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, store, _ := setup890(t)
	const k = "answer"
	bg := context.Background()
	d.maxRecords = 1
	d.Record(bg, "filler", gvr1916, "ns", "other")
	d.Record(bg, k, gvr1916, "ns", "earlier") // refused: an empty set with the mark
	d.RemoveL1Key("filler")
	d.maxRecords = 10

	removed, goOn, swept := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var sets, removals atomic.Int64
	fn := func(stage, key string) {
		switch {
		case key != k:
		case stage == "set" && sets.Add(1) == 1:
			go func() { defer close(swept); store.ReapPastMaxEntryAgeForTest() }()
			<-removed
		case stage == "removed" && removals.Add(1) == 1:
			close(removed)
			<-goOn
		}
	}
	ctx := WithL1KeyContext(bg, k)
	gen := store.CaptureGen(k)
	depRecordHook.Store(&fn)
	t.Cleanup(func() { depRecordHook.Store(nil) })
	d.Record(ctx, k, gvr1916, "ns", "a") // into the set the sweep is taking away
	d.Record(ctx, k, gvr1916, "ns", "b") // into a new one

	write := func() {
		if !store.putIfGen(ctx, k, &ResolvedEntry{RawJSON: []byte(`{}`)}, gen) {
			t.Error("HARNESS: the answer was not stored")
		}
	}
	if store.mu.TryLock() { // the sweep works without the lock: the write can come first
		store.mu.Unlock()
		write()
		close(goOn)
		<-swept
	} else {
		close(goOn)
		<-swept
		write()
	}
	for _, name := range []string{"a", "b"} {
		if got := reached1916(d, "ns", name); !got[k] {
			t.Errorf("RED #1916: a change of %q does not reach the stored answer (it reaches %v)", name, got)
		}
	}
	books1916(t, d, 2)
	d.RemoveL1Key(k)
	books1916(t, d, 0)
}
