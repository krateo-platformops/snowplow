//go:build unit || integration

package cache

import (
	"context"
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
