package cache

// stored_result_of_a_list_test.go — the memo's own rule for a result that was cut from a
// stored full list: it is reused only while that list is unchanged, and deleted otherwise.

import (
	"context"
	"testing"
	"time"
)

func (r *layerRig) remember(m *SeedResolveMemo, key string, stamp uint64) {
	r.t.Helper()
	ctx := WithL1KeyContext(context.Background(), "w-"+key)
	r.slice(ctx)
	m.StoreLayered(key, []byte(`{"v":1}`), nil, stamp, LayeredSourcesSince(ctx, 0))
}

func TestStoredResultOfAList_ReusedOnlyWhileTheListIsUnchanged(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	r := newLayerRig(t)
	r.commitRA(`{"items":["a"]}`)
	m := NewSeedResolveMemo()
	stamp := DepGenEpochNow() // the same for all: no event comes in this test
	want := func(what, key string, reused bool, entries int64) {
		t.Helper()
		if _, _, _, ok := m.Load(key); ok != reused || m.Entries() != entries {
			t.Fatalf("RED: %s: reused %v, entries %d; want %v and %d", what, ok, m.Entries(), reused, entries)
		}
	}
	m.Store("whole", []byte(`{"v":1}`), nil, stamp) // not cut from a list
	r.remember(m, "cut", stamp)
	want("nothing changed", "cut", true, 2)
	r.commitRA(`{"items":["a"]}`)
	want("the list was stored again with the same content", "cut", true, 2)
	r.commitRA(`{"items":["b"]}`)
	want("the list has changed", "cut", false, 1)
	want("the list has changed, and the result is not from it", "whole", true, 1)

	// The refused entry is gone, so a new result with the same stamp is kept.
	r.remember(m, "cut", stamp)
	want("a new result", "cut", true, 2)
	r.c.DeleteForTest(r.raKey)
	want("the list has left the store", "cut", false, 1)
	r.commitRA(`{"items":["b"]}`)
	want("it is back", "cut", false, 1)
	if hits, misses, stale := m.LookupStats(); hits != 4 || misses != 3 || stale != 2 {
		t.Fatalf("hits %d, misses %d, of them no longer usable %d; want 4, 3 and 2", hits, misses, stale)
	}
}

// The list changes while a result cut from it is on its way into the memo: it is not kept.
func TestStoredResultOfAList_NotKeptWhenTheListHasChangedMeanwhile(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	r := newLayerRig(t)
	r.commitRA(`{"items":["a"]}`)
	ctx := WithL1KeyContext(context.Background(), "w-late")
	r.slice(ctx)
	r.commitRA(`{"items":["b"]}`)
	m := NewSeedResolveMemo()
	m.StoreLayered("late", []byte(`{"v":1}`), nil, DepGenEpochNow(), LayeredSourcesSince(ctx, 0))
	if m.Entries() != 0 || m.BodyBytes() != 0 {
		t.Fatalf("RED: %d entries, %d bytes are kept that nobody can use", m.Entries(), m.BodyBytes())
	}
}

// A lookup that waits for the store does not hold up the others: the memo's lock is free
// meanwhile. And an entry that was replaced meanwhile is judged anew, not by the old one.
func TestStoredResultOfAList_TheMemoNeverWaitsForTheStore(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	r := newLayerRig(t)
	r.commitRA(`{"items":["a"]}`)
	m := NewSeedResolveMemo()
	stamp := DepGenEpochNow()
	r.remember(m, "cut", stamp)
	m.Store("whole", []byte(`{"v":1}`), nil, stamp)
	r.commitRA(`{"items":["b"]}`) // the kept result is no longer from the stored list

	r.c.mu.Lock()
	held := true
	defer func() {
		if held {
			r.c.mu.Unlock()
		}
	}()
	cut, whole := make(chan bool, 1), make(chan bool, 1)
	go func() { _, _, _, ok := m.Load("cut"); cut <- ok }()
	time.Sleep(50 * time.Millisecond) // the first lookup reaches the store's lock; too short only makes this pass
	go func() { _, _, _, ok := m.Load("whole"); whole <- ok }()
	select {
	case ok := <-whole:
		if !ok {
			t.Fatal("the other entry is not reused")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RED: a lookup waits for the memo while another one waits for the store")
	}
	select {
	case <-cut:
		t.Fatal("PRECONDITION: the first lookup did not ask the store")
	default:
	}
	// The entry is replaced while the first lookup waits.
	m.mu.Lock()
	old := m.m["cut"]
	fresh := *old
	fresh.Layers = nil
	m.unindexValueLocked("cut", old)
	m.insertLocked("cut", &fresh)
	m.mu.Unlock()
	r.c.mu.Unlock()
	held = false
	if !<-cut || m.Entries() != 2 {
		t.Fatalf("RED: the entry that came meanwhile is not reused; entries %d", m.Entries())
	}
}
