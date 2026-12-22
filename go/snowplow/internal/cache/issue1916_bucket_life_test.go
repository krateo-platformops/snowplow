//go:build unit || integration

// issue1916_bucket_life_test.go — a dependency was lost when the last other holder
// of its bucket was evicted while the record was under way: the record finished in a
// bucket the index no longer had, and no later change reached that answer (#1916).
//
// The first four tests stop a record at one point (depRecordHook) and let the other
// goroutine's work happen there. The last two let many goroutines loose.

package cache

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var gvr1916 = schema.GroupVersionResource{Group: "issue1916.example.io", Version: "v1", Resource: "gadgets"}

// at1916 runs do once, the first time a record of key passes stage. passed says how
// often it passed it.
func at1916(t *testing.T, stage, key string, do func()) (passed *atomic.Int64) {
	t.Helper()
	passed = new(atomic.Int64)
	fn := func(s, k string) {
		if s == stage && k == key && passed.Add(1) == 1 {
			do()
		}
	}
	depRecordHook.Store(&fn)
	t.Cleanup(func() { depRecordHook.Store(nil) })
	return passed
}

// reached1916 is the set of answers a change of ns/name asks to refresh.
func reached1916(d *DepTracker, ns, name string) map[string]bool {
	var mu sync.Mutex
	got := map[string]bool{}
	d.SetRefreshHook(func(k string, _ schema.GroupVersionResource) { mu.Lock(); got[k] = true; mu.Unlock() })
	d.OnObjectEvent(gvr1916, ns, name, objExists)
	mu.Lock()
	defer mu.Unlock()
	return got
}

// books1916 checks the two gauges against the index itself.
func books1916(t *testing.T, d *DepTracker, records int64) {
	t.Helper()
	keys, buckets := int64(0), int64(0)
	d.forward.Range(func(k, v any) bool {
		buckets++
		n := int64(0)
		v.(*keySet).keys.Range(func(_, _ any) bool { n++; return true })
		if c := v.(*keySet).count.Load(); c != n || n == 0 {
			t.Errorf("bucket %v holds %d keys and counts %d", k, n, c)
		}
		keys += n
		return true
	})
	if st := d.Stats(); st.TotalRecords != records || keys != records || st.Coordinates != buckets {
		t.Errorf("records=%d (in the index %d, want %d), coordinates=%d (in the index %d)", st.TotalRecords, keys, records, st.Coordinates, buckets)
	}
}

func TestIssue1916_TheLastOtherHolderLeavesDuringARecord(t *testing.T) {
	ctx := context.Background()
	forms := map[string]func(d *DepTracker, key string){
		"object":     func(d *DepTracker, key string) { d.Record(ctx, key, gvr1916, "ns", "a") },
		"list":       func(d *DepTracker, key string) { d.RecordList(ctx, key, gvr1916, "ns") },
		"narrowable": func(d *DepTracker, key string) { d.RecordListNarrowable(ctx, key, gvr1916, "ns") },
		"replayed to a widget": func(d *DepTracker, key string) {
			d.ReplayEdges(ctx, key, []DepKey{{GVR: gvr1916, Namespace: "ns", Name: listWildcard}})
		},
	}
	for form, record := range forms {
		for _, stage := range []string{"loaded", "entered"} {
			t.Run(form+"/"+stage, func(t *testing.T) {
				d, _, _ := setup890(t)
				record(d, "first")
				passed := at1916(t, stage, "second", func() { d.RemoveL1Key("first") })
				record(d, "second")
				if passed.Load() == 0 {
					t.Fatalf("HARNESS: the record of the second answer never passed %q", stage)
				}
				if got := reached1916(d, "ns", "a"); !got["second"] || len(got) != 1 {
					t.Fatalf("RED #1916: the first answer was evicted while the second one recorded the same dependency (%s): a change reaches %v, want only the second", stage, got)
				}
				books1916(t, d, 1)
				d.RemoveL1Key("second")
				books1916(t, d, 0)
			})
		}
	}
}

// TestIssue1916_ARecordTheCapRefusesTakesNobodyWithIt — the cap makes a record take its
// key out again. The other record in the bucket is not finished yet and must keep it.
func TestIssue1916_ARecordTheCapRefusesTakesNobodyWithIt(t *testing.T) {
	ctx := context.Background()
	d := newTestDepTracker(t, 1)
	d.Record(ctx, "filler", gvr1916, "ns", "other")
	entered, refused, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fn := func(stage, key string) {
		switch {
		case stage == "capped" && key == "refused": // it made the bucket and has to leave it
			d.RemoveL1Key("filler") // now there is room for one
			go func() { defer close(done); d.Record(ctx, "accepted", gvr1916, "ns", "a") }()
			<-entered
		case stage == "entered" && key == "accepted":
			close(entered)
			<-refused
		}
	}
	depRecordHook.Store(&fn)
	t.Cleanup(func() { depRecordHook.Store(nil) })
	d.Record(ctx, "refused", gvr1916, "ns", "a")
	close(refused)
	<-done
	if n := d.Stats().RecordDroppedCap; n != 1 {
		t.Fatalf("HARNESS: %d records refused, want 1", n)
	}
	if got := reached1916(d, "ns", "a"); !got["accepted"] || len(got) != 1 {
		t.Fatalf("RED #1916: a record the cap refused removed the bucket another record was in: a change reaches %v, want only the accepted one", got)
	}
	books1916(t, d, 1)
	if d.keyDepsComplete("refused") || !d.keyDepsComplete("accepted") {
		t.Fatal("the refused answer must count as incomplete, the accepted one as complete")
	}
}

// TestIssue1916_TheKeyIsStrippedWhileTheCapRefusesIt — the strip took the key and gave
// its place back; the record must not give it back a second time.
func TestIssue1916_TheKeyIsStrippedWhileTheCapRefusesIt(t *testing.T) {
	ctx := context.Background()
	d := newTestDepTracker(t, 1)
	d.Record(ctx, "filler", gvr1916, "ns", "a") // the bucket's other holder
	at1916(t, "capped", "k", func() {
		d.RecordList(ctx, "k", gvr1916, "ns") // finds the key in place and notes the edge under it
		d.RemoveL1Key("k")
	})
	d.RecordList(ctx, "k", gvr1916, "ns")
	d.Record(ctx, "k", gvr1916, "ns", "a") // refused as well, in a bucket somebody holds
	books1916(t, d, 1)
	if got := reached1916(d, "ns", "a"); !got["filler"] || len(got) != 1 {
		t.Fatalf("a change reaches %v, want only the filler", got)
	}
}

// TestIssue1916_TheCapLeavesAFinishedRecordAlone — as above, and a second record of the
// same dependency has gone in and finished since. It is not the refused one's to remove.
func TestIssue1916_TheCapLeavesAFinishedRecordAlone(t *testing.T) {
	ctx := context.Background()
	d := newTestDepTracker(t, 1)
	d.RecordList(ctx, "filler", gvr1916, "ns") // keeps the bucket alive, so all of it is about one bucket
	passed := at1916(t, "capped", "k", func() {
		d.RecordList(ctx, "k", gvr1916, "ns")
		d.RemoveL1Key("k")
		d.RecordList(ctx, "k", gvr1916, "ns") // the strip has made room for this one
	})
	d.RecordList(ctx, "k", gvr1916, "ns")
	if passed.Load() != 1 {
		t.Fatalf("HARNESS: %d records refused, want 1", passed.Load())
	}
	if got := reached1916(d, "ns", "a"); !got["k"] || !got["filler"] {
		t.Errorf("RED #1916: a change reaches %v, want both", got)
	}
	books1916(t, d, 2)
}

// TestIssue1916_ANewBucketForgetsNoEvent — the event number of a bucket that died is
// known to the one that follows it, from the first moment the index has it.
func TestIssue1916_ANewBucketForgetsNoEvent(t *testing.T) {
	ctx := context.Background()
	d, _, _ := setup890(t)
	dk := DepKey{GVR: gvr1916, Namespace: "ns", Name: "a"}
	d.Record(ctx, "first", gvr1916, "ns", "a")
	before := depEventSeq.Load()
	d.OnObjectEvent(gvr1916, "ns", "a", objExists)
	d.RemoveL1Key("first")
	if !d.depMovedSince(dk, before) {
		t.Fatal("HARNESS: without a bucket the floor of the kind must show the event")
	}
	movedInBetween := false
	passed := at1916(t, "published", "second", func() { movedInBetween = d.depMovedSince(dk, before) })
	d.Record(ctx, "second", gvr1916, "ns", "a")
	if passed.Load() != 1 {
		t.Fatalf("HARNESS: %d buckets made, want 1", passed.Load())
	}
	if !movedInBetween {
		t.Error("RED #1916: a new bucket in the index hides an event its coordinate has seen, until its maker gives it the number")
	}
	if !d.depMovedSince(dk, before) {
		t.Error("RED #1916: the new bucket lost the event number of the old one")
	}
	if d.depMovedSince(dk, depEventSeq.Load()) {
		t.Error("the new bucket reports an event nobody had")
	}
	// It takes the number of the kind once. From then on it follows its own coordinate.
	before = depEventSeq.Load()
	d.OnObjectEvent(gvr1916, "elsewhere", "b", objExists)
	if d.depMovedSince(dk, before) {
		t.Error("RED #1916: the new bucket follows the events of every object of its kind")
	}
}

// TestIssue1916_Race_ARecordedDependencyIsFound — eight answers come and go on four
// coordinates. Whenever a record has returned and its answer is not evicted, a change
// finds it.
func TestIssue1916_Race_ARecordedDependencyIsFound(t *testing.T) {
	const workers, coords, rounds = 8, 4, 30_000
	ctx := context.Background()
	d, _, _ := setup890(t)
	name := func(i int) string { return fmt.Sprintf("n%d", i%coords) }
	record := func(key string, i int) {
		if i%2 == 0 {
			d.Record(ctx, key, gvr1916, "ns", name(i/2))
		} else {
			d.RecordListNarrowable(ctx, key, gvr1916, name(i/2)) // a namespace per list
		}
	}
	found := func(key string, i int) bool {
		ns, n := "ns", name(i/2)
		if i%2 == 1 {
			ns, n = n, "any"
		}
		_, ok := d.collectMatches(gvr1916, ns, n)[key]
		return ok
	}
	var lost atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				record(key, i)
				if !found(key, i) {
					lost.Add(1)
				}
				d.RemoveL1Key(key)
			}
		}(fmt.Sprintf("answer-%d", w))
	}
	wg.Wait()
	if n := lost.Load(); n != 0 {
		t.Errorf("RED #1916: %d of %d recorded dependencies were in no bucket a change looks at", n, workers*rounds)
	}
	books1916(t, d, 0)
	for w := 0; w < workers; w++ {
		record(fmt.Sprintf("answer-%d", w), 0)
	}
	if got := reached1916(d, "ns", name(0)); len(got) != workers {
		t.Errorf("a change reaches %d answers, want %d", len(got), workers)
	}
}

// TestIssue1916_Race_NoEventIsForgotten — buckets die and return while events come in.
// Once an event is stamped, every later question about its coordinate knows it.
func TestIssue1916_Race_NoEventIsForgotten(t *testing.T) {
	const workers, events = 6, 60_000
	ctx := context.Background()
	d, _, _ := setup890(t)
	dk := DepKey{GVR: gvr1916, Namespace: "ns", Name: "a"}
	var last atomic.Uint64
	stop := make(chan struct{})
	var forgotten, asked atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if s := last.Load(); s > 0 {
					asked.Add(1)
					if !d.depMovedSince(dk, s-1) {
						forgotten.Add(1)
					}
				}
				d.Record(ctx, key, gvr1916, "ns", "a")
				d.RemoveL1Key(key)
			}
		}(fmt.Sprintf("answer-%d", w))
	}
	for i := 0; i < events; i++ { // the only source of events, so the floor is this event's number
		d.bumpCoordinateGen(gvr1916, "ns", "a")
		last.Store(d.gvrLastBumpSeq(gvr1916))
	}
	close(stop)
	wg.Wait()
	if asked.Load() == 0 {
		t.Fatal("HARNESS: nobody asked")
	}
	if n := forgotten.Load(); n != 0 {
		t.Errorf("RED #1916: %d of %d questions got the answer that nothing had happened", n, asked.Load())
	}
	books1916(t, d, 0)
}
