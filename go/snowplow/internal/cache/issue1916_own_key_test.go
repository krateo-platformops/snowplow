//go:build unit || integration

// issue1916_own_key_test.go — an answer is evicted while the next resolve of the same
// answer records what it read. The write checks its own dependencies only when it knows
// that a strip came by (#890); in the two cases below it did not know (#1916).

package cache

import (
	"context"
	"testing"
)

// TestIssue1916_AStripHalfWayThrough — the old edge set is gone, its edges are still in
// the buckets. The resolve finds one of them, believes it is recorded, and the strip then
// takes it.
func TestIssue1916_AStripHalfWayThrough(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, store, _ := setup890(t)
	const k = "answer"
	d.Record(context.Background(), k, gvr1916, "ns", "a")

	ctx := WithL1KeyContext(context.Background(), k)
	gen := store.CaptureGen(k)
	passed := at1916(t, "stripped", k, func() {
		d.Record(ctx, k, gvr1916, "ns", "new") // a new edge set
		d.Record(ctx, k, gvr1916, "ns", "a")   // "already recorded"
	})
	d.RemoveL1Key(k)
	if passed.Load() != 1 {
		t.Fatalf("HARNESS: %d strips, want 1", passed.Load())
	}
	stored1916(t, d, store, ctx, k, gen, DepKey{GVR: gvr1916, Namespace: "ns", Name: "a"}, 2)
}

// TestIssue1916_AStripInTheMiddleOfARecord — the key is in the bucket and not yet in its
// own edge set. A second record of the same list writes it there, a strip takes both, and
// the first record goes on with a set the strip has never seen.
func TestIssue1916_AStripInTheMiddleOfARecord(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, store, _ := setup890(t)
	const k = "answer"
	ctx := WithL1KeyContext(context.Background(), k)
	gen := store.CaptureGen(k)
	passed := at1916(t, "entered", k, func() {
		d.RecordList(context.Background(), k, gvr1916, "ns")
		d.RemoveL1Key(k)
	})
	d.RecordList(ctx, k, gvr1916, "ns")
	if passed.Load() == 0 {
		t.Fatal("HARNESS: the record never got that far")
	}
	stored1916(t, d, store, ctx, k, gen, DepKey{GVR: gvr1916, Namespace: "ns", Name: listWildcard}, 1)
}

func stored1916(t *testing.T, d *DepTracker, store *ResolvedCacheStore, ctx context.Context, k string, gen uint64, dk DepKey, records int64) {
	t.Helper()
	if !store.putIfGen(ctx, k, &ResolvedEntry{RawJSON: []byte(`{}`)}, gen) {
		t.Fatal("HARNESS: the answer was not stored")
	}
	if !d.hasExactEdge(k, dk) {
		t.Errorf("RED #1916: the answer is stored without its dependency on %s/%s", dk.Namespace, dk.Name)
	}
	if got := reached1916(d, "ns", "a"); !got[k] {
		t.Errorf("RED #1916: a change does not reach the stored answer (it reaches %v)", got)
	}
	books1916(t, d, records)
}
