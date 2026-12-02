package cache

// live_object_test.go — #859: LiveObject is the background paths' informer
// read. It answers present / absent / unknown from one indexer read, never
// reaches the apiserver, and costs about one object decode (the benchmark
// below is the per-unit cost the seed pays against the harvested copy's
// DeepCopy it replaces).

import (
	"os"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestLiveObject_PresentAbsentUnknown(t *testing.T) {
	gvr := compositionGVR
	rw, idx, stop := newIndexerBackedWatcher(t, gvr)
	defer stop()
	const ns = "live-ns"

	// a *bytesObject slot (the streaming default) and a plain Unstructured slot
	bo, err := newBytesObject(makeComposition(ns, "in-bytes", "Kind"))
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Add(bo); err != nil {
		t.Fatal(err)
	}
	if err := idx.Add(makeComposition(ns, "in-unstructured", "Kind")); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"in-bytes", "in-unstructured"} {
		got, st := rw.LiveObject(gvr, ns, name)
		if st != ObjectPresent || got == nil || got.GetName() != name {
			t.Fatalf("%s: want present, got state=%d obj=%v", name, st, got)
		}
	}
	if got, st := rw.LiveObject(gvr, ns, "never-existed"); st != ObjectAbsent || got != nil {
		t.Fatalf("a servable informer without the object must answer ABSENT, got state=%d", st)
	}
	// a GVR with no informer is not an absence: nothing is known
	other := schema.GroupVersionResource{Group: "nope.example.io", Version: "v1", Resource: "nopes"}
	if _, st := rw.LiveObject(other, ns, "x"); st != ObjectUnknown {
		t.Fatalf("an unregistered GVR must answer UNKNOWN, got %d", st)
	}
	var nilRW *ResourceWatcher
	if _, st := nilRW.LiveObject(gvr, ns, "x"); st != ObjectUnknown {
		t.Fatalf("a nil watcher must answer UNKNOWN, got %d", st)
	}
}

// TestLiveObjectReadCost measures one seed unit's read of a widget-sized
// object against the DeepCopy of a held copy it replaces (the previous
// per-unit cost). The "decode" arm is the bytesObject slot, the production
// default; the "unstructured" arm is a plain slot.
func TestLiveObjectReadCost(t *testing.T) {
	if os.Getenv("LIVE_OBJECT_BENCH") == "" {
		t.Skip("set LIVE_OBJECT_BENCH=1 to print the per-unit read cost (go test -v)")
	}
	gvr := compositionGVR
	rw, idx, stop := newIndexerBackedWatcher(t, gvr)
	defer stop()
	const ns = "live-ns"
	src := makeComposition(ns, "w-bytes", "Kind")
	bo, err := newBytesObject(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Add(bo); err != nil {
		t.Fatal(err)
	}
	if err := idx.Add(makeComposition(ns, "w-plain", "Kind")); err != nil {
		t.Fatal(err)
	}
	run := func(name string, f func(b *testing.B)) {
		r := testing.Benchmark(f)
		t.Logf("%-42s %s %s", name, r.String(), r.MemString())
	}
	held := src.DeepCopy()

	run("held-copy-DeepCopy(today)", func(b *testing.B) {
		b.ReportAllocs()
		var sink *unstructured.Unstructured
		for i := 0; i < b.N; i++ {
			sink = held.DeepCopy()
		}
		_ = sink
	})
	run("LiveObject+DeepCopy(bytesObject slot)", func(b *testing.B) {
		b.ReportAllocs()
		var sink *unstructured.Unstructured
		for i := 0; i < b.N; i++ {
			o, st := rw.LiveObject(gvr, ns, "w-bytes")
			if st != ObjectPresent {
				b.Fatal("not present")
			}
			sink = o.DeepCopy()
		}
		_ = sink
	})
	run("LiveObject+DeepCopy(unstructured slot)", func(b *testing.B) {
		b.ReportAllocs()
		var sink *unstructured.Unstructured
		for i := 0; i < b.N; i++ {
			o, st := rw.LiveObject(gvr, ns, "w-plain")
			if st != ObjectPresent {
				b.Fatal("not present")
			}
			sink = o.DeepCopy()
		}
		_ = sink
	})
}
