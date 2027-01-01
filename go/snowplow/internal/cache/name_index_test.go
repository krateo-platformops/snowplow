// name_index_test.go: a read that asks for one metadata.name looks it up in the
// informer's name index (indexer_order.go) and returns what the whole partition,
// filtered by that name, holds.
package cache

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/informers"
	clientcache "k8s.io/client-go/tools/cache"
)

var nameIndexGVR = schema.GroupVersionResource{Group: "names.krateo.io", Version: "v1", Resource: "panels"}

func nameIndexObj(ns, name string) *unstructured.Unstructured {
	md := map[string]any{"name": name, "labels": map[string]any{"of": ns + "." + name}}
	if ns != "" {
		md["namespace"] = ns
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "names.krateo.io/v1", "kind": "Panel", "metadata": md,
		"spec": map[string]any{"v": ns + "/" + name},
	}}
}

// nameIndexWatcher is a servable watcher over a hand-filled store, with the name
// index as wireInstanceLocked adds it, or without.
func nameIndexWatcher(t *testing.T, indexed bool, items ...any) (*ResourceWatcher, clientcache.Indexer) {
	t.Helper()
	idx := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc,
		clientcache.Indexers{clientcache.NamespaceIndex: clientcache.MetaNamespaceIndexFunc})
	if indexed {
		if err := idx.AddIndexers(clientcache.Indexers{nameIndex: nameIndexFunc}); err != nil {
			t.Fatal(err)
		}
	}
	for _, it := range items {
		if err := idx.Add(it); err != nil {
			t.Fatal(err)
		}
	}
	return &ResourceWatcher{
		mode:      modeInformer,
		informers: map[schema.GroupVersionResource]informers.GenericInformer{nameIndexGVR: &genericInformerSeam{inf: &heldInformerSeam{idx: idx}}},
	}, idx
}

// TestNameIndex_EveryInformerHasIt: whatever way an informer was made, and after
// its store was swapped, the store finds its objects by name.
func TestNameIndex_EveryInformerHasIt(t *testing.T) {
	check := func(t *testing.T, f *swapFix, name string) {
		t.Helper()
		got, err := f.live().gi.Informer().GetIndexer().ByIndex(nameIndex, name)
		if err != nil || len(got) != 1 {
			t.Fatalf("RED: the live store finds %d objects called %s by name (err %v), want 1", len(got), name, err)
		}
		f.rw.mu.RLock()
		defer f.rw.mu.RUnlock()
		for gvr, gi := range f.rw.informers {
			if gi.Informer().GetIndexer().GetIndexers()[nameIndex] == nil {
				t.Errorf("RED: the informer of %s has no name index", gvr)
			}
		}
		if len(f.rw.informers) < 2 {
			t.Errorf("only %d informers looked at: the RBAC ones are missing", len(f.rw.informers))
		}
	}
	t.Run("standalone, then swapped", func(t *testing.T) {
		gvr := swapGVR(t)
		f := newSwapFix(t, gvr, objs(gvr, 3))
		check(t, f, "o01")
		before := f.live()
		f.request(reasonSchema)
		f.awaitSwaps(1)
		if f.live() == before {
			t.Fatal("PRECONDITION: the store was not swapped")
		}
		check(t, f, "o01")
	})
	t.Run("shared factory", func(t *testing.T) {
		gvr := swapGVR(t)
		check(t, newSwapFix(t, gvr, objs(gvr, 3), withFactoryBuilt()), "o01")
	})
	t.Run("metadata only", func(t *testing.T) {
		check(t, newSwapFixMetadata(t, swapGVR(t), 3), "m1")
	})
}

// TestNameIndex_AReadByNameIsTheFilteredPartition: generated stores, every
// reader, with the index and without it, against the read of the whole partition.
func TestNameIndex_AReadByNameIsTheFilteredPartition(t *testing.T) {
	ctx := context.Background()
	for seed := int64(1); seed <= 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		var items []any
		for i := 0; i < 40; i++ {
			ns := []string{"", "a", "b", "c"}[rng.Intn(4)]
			u := nameIndexObj(ns, fmt.Sprintf("n%d", rng.Intn(8)))
			if rng.Intn(2) == 0 {
				items = append(items, u)
				continue
			}
			b, err := newBytesObject(u) // the shape the transform stores
			if err != nil {
				t.Fatal(err)
			}
			items = append(items, b)
		}
		for _, indexed := range []bool{true, false} {
			rw, _ := nameIndexWatcher(t, indexed, items...)
			found := 0
			for _, ns := range []string{"", "a", "b", "nowhere"} {
				whole, ok := rw.listRawKeyedServable(nameIndexGVR, ns)
				if !ok {
					t.Fatal("PRECONDITION: the store is not servable")
				}
				for n := 0; n < 9; n++ { // n8 is nobody's name
					name := fmt.Sprintf("n%d", n)
					at := fmt.Sprintf("seed %d, index %v, namespace %q, name %s", seed, indexed, ns, name)
					var want []keyedRaw
					for _, k := range whole {
						if k.key.name == name {
							want = append(want, k)
						}
					}
					found += len(want)
					keyed, ok1 := rw.listRawKeyedServable(nameIndexGVR, ns, name)
					raws, ok2 := rw.ListRawServable(ctx, nameIndexGVR, ns, name)
					decoded, ok3 := rw.ListObjectsServable(ctx, nameIndexGVR, ns, name)
					count, ok4 := rw.PartitionLen(nameIndexGVR, ns, name)
					if !ok1 || !ok2 || !ok3 || !ok4 {
						t.Fatalf("RED: %s: not served: %v %v %v %v", at, ok1, ok2, ok3, ok4)
					}
					if count != len(want) {
						t.Fatalf("RED: %s: PartitionLen says %d, want %d", at, count, len(want))
					}
					if len(keyed) != len(want) || len(raws) != len(want) || len(decoded) != len(want) {
						t.Fatalf("RED: %s: %d, %d and %d objects, want %d", at, len(keyed), len(raws), len(decoded), len(want))
					}
					for i, w := range want {
						if keyed[i].key != w.key || string(keyed[i].raw) != string(w.raw) || string(raws[i]) != string(w.raw) ||
							decoded[i].GetNamespace() != w.key.ns || decoded[i].GetName() != w.key.name {
							t.Fatalf("RED: %s: object %d is not the %s/%s of the whole partition", at, i, w.key.ns, w.key.name)
						}
					}
				}
			}
			if found == 0 {
				t.Fatalf("seed %d: nothing was found by name: the test says nothing", seed)
			}
		}
	}
}

// TestNameIndex_FollowsTheStore: an object that goes is no longer found, and
// neither is its name kept.
func TestNameIndex_FollowsTheStore(t *testing.T) {
	_, idx := nameIndexWatcher(t, true, nameIndexObj("a", "x"), nameIndexObj("b", "x"), nameIndexObj("a", "y"))
	_ = idx.Update(nameIndexObj("a", "x"))
	if got := slotsNamed(idx, "", "x"); len(got) != 2 {
		t.Fatalf("after an update %d objects are called x, want 2", len(got))
	}
	_ = idx.Delete(nameIndexObj("a", "x"))
	if got := slotsNamed(idx, "", "x"); len(got) != 1 {
		t.Fatalf("after a deletion %d objects are called x, want 1", len(got))
	}
	_ = idx.Replace([]any{nameIndexObj("c", "z")}, "2")
	if got := idx.ListIndexFuncValues(nameIndex); len(got) != 1 || got[0] != "z" {
		t.Fatalf("after a new list the index holds the names %v, want [z]", got)
	}
}

// TestNameIndex_AnObjectThatMovesIsNeverMissed: x is in namespace b before it
// leaves a, and back, so at every moment there is at least one x. A read by name
// over all namespaces is one look at the store and always finds it.
func TestNameIndex_AnObjectThatMovesIsNeverMissed(t *testing.T) {
	_, idx := nameIndexWatcher(t, true, nameIndexObj("a", "x"))
	for i := 0; i < 300; i++ {
		_ = idx.Add(nameIndexObj(fmt.Sprintf("m%03d", i), "other"))
	}
	xa, xb := nameIndexObj("a", "x"), nameIndexObj("b", "x")
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = idx.Add(xb)
			_ = idx.Delete(xa)
			runtime.Gosched()
			_ = idx.Add(xa)
			_ = idx.Delete(xb)
			runtime.Gosched()
		}
	}()
	missed := 0
	for i := 0; i < 5000; i++ {
		if len(slotsNamed(idx, "", "x")) == 0 {
			missed++
		}
	}
	close(stop)
	<-done
	if missed > 0 {
		t.Fatalf("RED: %d of 5000 reads found no x, though there was one all the time", missed)
	}
}

// TestNameIndex_WithoutItASlotWithoutAKeyIsKept: the whole-store way of
// slotsNamed cannot tell the name of such a slot, so the reader gets to see it
// and fails closed on it, as on every read of the whole partition.
func TestNameIndex_WithoutItASlotWithoutAKeyIsKept(t *testing.T) {
	idx := clientcache.NewIndexer(func(o any) (string, error) {
		if s, ok := o.(string); ok {
			return s, nil
		}
		return clientcache.MetaNamespaceKeyFunc(o)
	}, clientcache.Indexers{})
	for _, it := range []any{"no object", nameIndexObj("a", "x"), nameIndexObj("a", "y")} {
		if err := idx.Add(it); err != nil {
			t.Fatal(err)
		}
	}
	got := slotsNamed(idx, "", "x")
	kept := false
	for _, it := range got {
		if _, is := it.(string); is {
			kept = true
		}
	}
	if len(got) != 2 || !kept {
		t.Fatalf("RED: %d slots, the one without a key among them: %v; want 2, true", len(got), kept)
	}
}

// TestNameIndex_OnlyTheObjectsOfThatNameMustRender: an object that cannot be
// rendered is no part of a list that asks for another name, so that list is served.
// The list that asks for ITS name is not served, and the read is counted, as every
// read of a partition it is in.
func TestNameIndex_OnlyTheObjectsOfThatNameMustRender(t *testing.T) {
	ctx := context.Background()
	counted := func(site string) uint64 {
		for _, c := range UnrenderableStoreItemsSnapshot() {
			if c.Site == site && c.GVR == nameIndexGVR.String() {
				return c.Count
			}
		}
		return 0
	}
	for _, indexed := range []bool{true, false} {
		// The store renders no object of this type (#624).
		bad := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: "a", Name: "bad"}}
		rw, _ := nameIndexWatcher(t, indexed, nameIndexObj("a", "good"), bad, nameIndexObj("b", "bad"), nameIndexObj("b", "good"))
		for _, c := range []struct {
			ns, name string
			want     int // objects; -1 = not served
		}{
			{"", "good", 2}, {"a", "good", 1}, {"b", "good", 1},
			{"", "bad", -1}, {"a", "bad", -1},
			{"b", "bad", 1}, // another object of that name, in another namespace
			{"a", "nobody", 0},
			{"", "", -1}, {"a", "", -1}, {"b", "", 2}, // the whole partition, as before
		} {
			at := fmt.Sprintf("index %v, namespace %q, name %q", indexed, c.ns, c.name)
			var name []string
			if c.name != "" {
				name = []string{c.name}
			}
			raw0, decoded0 := counted(unrenderableSiteListRaw), counted(unrenderableSiteListDecoded)
			raws, ok1 := rw.ListRawServable(ctx, nameIndexGVR, c.ns, name...)
			decoded, ok2 := rw.ListObjectsServable(ctx, nameIndexGVR, c.ns, name...)
			raw1, decoded1 := counted(unrenderableSiteListRaw)-raw0, counted(unrenderableSiteListDecoded)-decoded0
			keyed, ok3 := rw.listRawKeyedServable(nameIndexGVR, c.ns, name...)
			if c.want < 0 {
				if ok1 || ok2 || ok3 || raws != nil || decoded != nil || keyed != nil {
					t.Errorf("RED: %s: served (%v %v %v), though an object of it cannot be rendered", at, ok1, ok2, ok3)
				}
				if raw1 != 1 || decoded1 != 1 {
					t.Errorf("RED: %s: counted %d and %d times, want once each", at, raw1, decoded1)
				}
				continue
			}
			if !ok1 || !ok2 || !ok3 {
				t.Errorf("RED: %s: not served (%v %v %v), though every object of it can be rendered", at, ok1, ok2, ok3)
			}
			if len(raws) != c.want || len(decoded) != c.want || len(keyed) != c.want {
				t.Errorf("RED: %s: %d, %d and %d objects, want %d", at, len(raws), len(decoded), len(keyed), c.want)
			}
			if raw1 != 0 || decoded1 != 0 {
				t.Errorf("RED: %s: counted %d and %d times as not renderable, want 0", at, raw1, decoded1)
			}
		}
	}
}

// TestNameIndex_ANameThatIsGoneAfterANewListIsNotFound: the running informer lists
// again (its watch ended too far back), and the object is not in the new list: no
// deletion event, client-go works it out. The name is not found any more, over all
// namespaces and in its own, and the index has let go of it.
func TestNameIndex_ANameThatIsGoneAfterANewListIsNotFound(t *testing.T) {
	gvr := swapGVR(t)
	f := newSwapFix(t, gvr, objs(gvr, 3))
	store := f.live().gi.Informer().GetIndexer()
	find := func(name string) [2]int {
		return [2]int{len(slotsNamed(store, "", name)), len(slotsNamed(store, swapNS, name))}
	}
	if got := find("o01"); got != [2]int{1, 1} {
		t.Fatalf("PRECONDITION: o01 is found %v times, want once each way", got)
	}
	f.clusterDelete("o01")
	f.clusterSet(swapObj(gvr, "o07", "9", "new"))
	nameIndexListAgain(f)
	f.waitFor("the new list", func() bool { _, ok := f.storeObj(swapKey("o07")); return ok })
	f.waitFor("o01 to leave the store", func() bool { _, ok := f.storeObj(swapKey("o01")); return !ok })
	if got := find("o01"); got != [2]int{0, 0} {
		t.Errorf("RED: after the new list o01 is found %v times, want 0", got)
	}
	if got := find("o07"); got != [2]int{1, 1} {
		t.Errorf("RED: after the new list o07 is found %v times, want once each way", got)
	}
	for _, n := range store.ListIndexFuncValues(nameIndex) {
		if n == "o01" {
			t.Error("RED: the index still holds the name o01")
		}
	}
	if f.live().gi.Informer().GetIndexer() != store {
		t.Fatal("PRECONDITION: the store was replaced: this is not the running informer's new list")
	}
}

// nameIndexListAgain ends the live copy's watch the way the API server does when the
// informer is too far behind: the informer lists again.
func nameIndexListAgain(f *swapFix) {
	f.watcher(f.watcherCount() - 1).Error(&apierrors.NewResourceExpired("too old resource version").ErrStatus)
}

// BenchmarkNameIndex_Store: what the index costs: bytes per object, and the time
// of an update (every event of an object that stays is one).
func BenchmarkNameIndex_Store(b *testing.B) {
	const n = 50000
	items := make([]any, n)
	for i := range items {
		items[i] = &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
			Namespace: fmt.Sprintf("ns-%03d", i%200), Name: fmt.Sprintf("composition-%05d", i)}}
	}
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("index=%v", indexed), func(b *testing.B) {
			heap := func() uint64 {
				runtime.GC()
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return m.HeapAlloc
			}
			before := heap()
			indexers := clientcache.Indexers{clientcache.NamespaceIndex: clientcache.MetaNamespaceIndexFunc}
			if indexed {
				indexers[nameIndex] = nameIndexFunc
			}
			idx := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc, indexers)
			for _, it := range items {
				if err := idx.Add(it); err != nil {
					b.Fatal(err)
				}
			}
			perObject := float64(int64(heap())-int64(before)) / n
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := idx.Update(items[i%n]); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(perObject, "store-B/object")
			runtime.KeepAlive(idx)
		})
	}
}
