// marks_by_rights_weight_test.go — what an entry keeps about the filters of its lists counts
// in the store's budget, with the records (register_weight.go).
package cache

import (
	"context"
	"fmt"
	"runtime"
	"testing"
)

// lists1884 records under key the lists of the namespaces, each read through a filter to
// its end, as a stored computation leaves them.
func lists1884(d *DepTracker, key string, namespaces []string) {
	rights := make(map[DepKey]RightsVerdict, len(namespaces))
	for _, ns := range namespaces {
		dk := DepKey{GVR: gvr1884, Namespace: ns, Name: listWildcard}
		d.recordInternalMode(context.Background(), key, dk, recordPlain)
		rights[dk] = RightsFiltered(mcFilter)
	}
	d.commitRights(0, key, rights, RightsPart{})
}

func namespaces1884(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("team-%d", i)
	}
	return out
}

// The weight is held against the heap, for a few lists of an entry and for so many that they
// are found through a map.
func TestRegisterWeight_TheListsMatchTheHeap(t *testing.T) {
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for _, s := range []struct{ entries, lists int }{{6000, edgesToSearch - 3}, {2000, 2*edgesToSearch + 4}} {
		t.Run(fmt.Sprintf("%dx%d", s.entries, s.lists), func(t *testing.T) {
			d, namespaces, keys := newDepTracker(0), namespaces1884(s.lists), make([]string, s.entries)
			for i := range keys {
				keys[i] = fmt.Sprintf("%064d", i)
			}
			before := heap()
			for _, key := range keys {
				d.noteStored(key, "", true)
				lists1884(d, key, namespaces)
			}
			used := heap() - before
			records, _, coordinates := d.storedRegister()
			if records != int64(s.entries*s.lists) {
				t.Fatalf("HARNESS: %d records, want %d", records, s.entries*s.lists)
			}
			rights := d.storedRights.Load()
			weighed := records*recordBytes + int64(s.entries)*recordSetBytes + coordinates*coordinateBytes + rights
			t.Logf("%d entries with %d lists each: heap %d bytes, weighed %d (%.2f), of that %d for the filters, %d for a list",
				s.entries, s.lists, used, weighed, float64(weighed)/float64(used), rights, rights/records)
			if r := float64(weighed) / float64(used); r < 0.8 || r > 1.25 {
				t.Errorf("RED: the store weighs %.2f of what the heap holds", r)
			}
			runtime.KeepAlive(d)
			runtime.KeepAlive(keys)
		})
	}
}

// It weighs while its entry does: also what is recorded after the write, not for a pinned
// entry, and not any more once the entry is gone.
func TestRegisterWeight_TheListsWeighWithTheirEntry(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	many := namespaces1884(3 * edgesToSearch)
	holds := func(what string, keys ...string) {
		t.Helper()
		want := int64(0)
		for _, key := range keys {
			of := d.rightsOf(key)
			if of < int64(len(d.EdgesUnder(key)))*edgeRightsBytes || of == 0 {
				t.Errorf("RED: %s: %s has %d lists, weighed as %d bytes", what, key, len(d.EdgesUnder(key)), of)
			}
			want += of
		}
		if got := d.storedRights.Load(); got != want {
			t.Errorf("RED: %s: %d bytes are weighed, the stored entries keep %d", what, got, want)
		}
		l := c.Load()
		_, _, coordinates := d.storedRegister()
		if got := l.RegisterBytes - l.Records*recordBytes - l.Entries*recordSetBytes - coordinates*coordinateBytes; got != want {
			t.Errorf("RED: %s: the budget holds %d bytes for them, want %d", what, got, want)
		}
	}
	put := func(key string, pinned bool) {
		t.Helper()
		if !c.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: pinned}) {
			t.Fatalf("SETUP: %s was not stored", key)
		}
	}
	lists1884(d, "a", many[:2])
	holds("before the write")
	put("a", false)
	holds("after it", "a")
	lists1884(d, "a", many)
	holds("more lists after the write", "a")
	put("a", false)
	holds("a refresh", "a")
	lists1884(d, "b", many[:5])
	put("b", true)
	holds("another one that is pinned", "a")
	put("b", false)
	holds("the pin is given up", "a", "b")
	c.DeleteForTest("a")
	holds("one is gone", "b")
	c.DeleteForTest("b")
	holds("both are gone")

	// An entry that is over the limit for what it keeps about its lists is not stored, and
	// evicts nobody.
	put("other", false)
	lists1884(d, "c", many)
	c.maxBytes = recordSetBytes + int64(len(many))*recordBytes + d.rightsOf("c")/2
	if stored := c.put("c", &ResolvedEntry{RawJSON: []byte(`{}`)}); stored || !c.Has("other") {
		t.Errorf("RED: an entry that is over the limit alone: stored %t, the other one is still there %t; want false, true", stored, c.Has("other"))
	}
	holds("the one that was refused")
}
