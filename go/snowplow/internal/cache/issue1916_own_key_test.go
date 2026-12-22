//go:build unit || integration

// issue1916_own_key_test.go — an answer is evicted while the next resolve of the same
// answer records what it read. The write checks its own dependencies only when it knows
// that a strip came by (#890); in the two cases below it did not know (#1916).

package cache

import (
	"context"
	"sync/atomic"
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

// TestIssue1916_AnEvictedAnswerLeavesNothingBehind — a record has picked up the answer's
// edge set, the set is taken away and emptied, and only then does the record write into it.
// The next eviction must still find the edge.
func TestIssue1916_AnEvictedAnswerLeavesNothingBehind(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	const k = "answer"
	for _, name := range []string{"a", listWildcard} {
		t.Run("evicted/"+map[bool]string{true: "list", false: "object"}[name == listWildcard], func(t *testing.T) {
			d, store, _ := setup890(t)
			dk := DepKey{GVR: gvr1916, Namespace: "ns", Name: name}
			record := func(ctx context.Context) { d.recordInternal(ctx, k, dk) }
			ctx := WithL1KeyContext(context.Background(), k)
			gen := store.CaptureGen(k)
			passed := at1916(t, "set", k, func() { d.RemoveL1Key(k) })
			record(ctx)
			if passed.Load() == 0 {
				t.Fatal("HARNESS: the record never picked up an edge set")
			}
			stored1916(t, d, store, ctx, k, gen, dk, 1)

			checked := d.reassertCheckedTotal.Load() // the next refresh finds everything in order
			ctx = WithL1KeyContext(context.Background(), k)
			gen = store.CaptureGen(k)
			record(ctx)
			stored1916(t, d, store, ctx, k, gen, dk, 1)
			if n := d.reassertCheckedTotal.Load() - checked; n != 0 {
				t.Errorf("RED #1916: a later write of the answer still checks all its dependencies (%d times)", n)
			}
			d.RemoveL1Key(k)
			books1916(t, d, 0)
		})
	}
	t.Run("marker swept", func(t *testing.T) { // the set of a key whose only record the cap refused
		d, store, _ := setup890(t)
		d.maxRecords = 1
		ctx := context.Background()
		d.Record(ctx, "filler", gvr1916, "ns", "other")
		d.Record(ctx, k, gvr1916, "ns", "a")
		d.RemoveL1Key("filler")
		swept := false
		at1916(t, "set", k, func() {
			store.ReapPastMaxEntryAgeForTest()
			swept = !d.hasEdges(k)
		})
		d.Record(ctx, k, gvr1916, "ns", "a")
		if !swept {
			t.Fatal("HARNESS: the reaper left the marker in place")
		}
		books1916(t, d, 1)
		d.RemoveL1Key(k)
		books1916(t, d, 0)
	})
}

// TestIssue1916_AStripThatStillWalks — the record finds its set gone and writes into the
// next one, and only then does the strip reach the edge and take the key out of the bucket.
func TestIssue1916_AStripThatStillWalks(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, store, _ := setup890(t)
	const k = "answer"
	ctx := WithL1KeyContext(context.Background(), k)
	gen := store.CaptureGen(k)
	taken, goOn, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var sets, strips atomic.Int64
	fn := func(stage, key string) {
		switch {
		case stage == "set" && sets.Add(1) == 1:
			go func() { defer close(done); d.RemoveL1Key(k) }()
			<-taken
		case stage == "stripped" && strips.Add(1) == 1:
			close(taken)
			<-goOn
		}
	}
	depRecordHook.Store(&fn)
	t.Cleanup(func() { depRecordHook.Store(nil) })
	d.Record(ctx, k, gvr1916, "ns", "a")
	close(goOn)
	<-done
	stored1916(t, d, store, ctx, k, gen, DepKey{GVR: gvr1916, Namespace: "ns", Name: "a"}, 1)
	d.RemoveL1Key(k)
	books1916(t, d, 0)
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
