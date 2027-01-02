package cache

// unreadable_note_test.go: what removes the note that a type can't be read, and who is
// told when the type is watched at last.

import (
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func oneWaitAsked(t *testing.T) *atomic.Int64 {
	n := &atomic.Int64{}
	SetUnreadableTypeWatchedHook(func(schema.GroupVersionResource) { n.Add(1) })
	t.Cleanup(func() { onUnreadableTypeWatched.Store(nil) })
	return n
}

func TestOneWaitNote_WhatRemovesIt(t *testing.T) {
	f := newFix1787(t)
	f.hold(t, 1) // the informer does not sync in this test
	f.register(t)
	note := f.rw.UnreadableNoteFor(f.gvr)
	if note.Holds() {
		t.Fatal("RED: a new informer has a note")
	}
	for _, c := range []struct {
		failed, succeeded string
		holds             bool
	}{{"a", "b", true}, {"a", "a", false}, {"a", "", false}, {"", "a", true}, {"", "", false}} {
		note.Set(c.failed)
		if !note.Holds() {
			t.Fatalf("RED: no note after a failed LIST of %q", c.failed)
		}
		note.Clear(c.succeeded)
		if got := note.Holds(); got != c.holds {
			t.Errorf("RED: a LIST of %q failed and one of %q succeeded: the note holds = %v, want %v", c.failed, c.succeeded, got, c.holds)
		}
	}
}

func TestOneWaitNote_TheEngineIsToldOnce(t *testing.T) {
	defer withCleanDepWatch(t)()
	f := newFix1787(t)
	asked := oneWaitAsked(t)
	release := f.hold(t, 1)
	f.register(t)
	note := f.rw.UnreadableNoteFor(f.gvr)
	note.Set("")
	note.Clear("") // the live LIST succeeds a moment before the informer's
	if n := asked.Load(); n != 0 {
		t.Fatalf("RED: %d passes asked for before the type is watched, want 0", n)
	}
	release()
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	if n := asked.Load(); n != 1 {
		t.Fatalf("RED: the type is watched: %d passes asked for, want 1", n)
	}
	f.rw.FireWatchError(f.gvr)
	f.rw.MarkWatchRecovered(f.gvr)
	if n := asked.Load(); n != 1 {
		t.Fatalf("RED: the watch broke and came back: %d passes asked for in all, want 1", n)
	}
	f.rw.RemoveResourceType(f.gvr)
	f.register(t)
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	if n := asked.Load(); n != 1 {
		t.Fatalf("RED: a new registration without a note: %d passes asked for in all, want 1", n)
	}
}

// Nothing was prepared in vain: nobody is told.
func TestOneWaitNote_ATypeWithoutANoteAsksForNothing(t *testing.T) {
	defer withCleanDepWatch(t)()
	f := newFix1787(t)
	asked := oneWaitAsked(t)
	f.register(t)
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	if n := asked.Load(); n != 0 {
		t.Fatalf("RED: %d passes asked for by a type that could always be read, want 0", n)
	}
}

// The repair of a type is often a change of its CRD, which builds a new copy.
func TestOneWaitNote_ANewCopyKeepsThatThereWasOne(t *testing.T) {
	defer withCleanDepWatch(t)()
	gvr := swapGVR(t)
	f := newSwapFix(t, gvr, objs(gvr, 2))
	asked := oneWaitAsked(t)
	// The type was never servable: its watch is broken since before the first event.
	f.rw.mu.Lock()
	delete(f.rw.typeWatched, gvr)
	f.rw.mu.Unlock()
	f.rw.FireWatchError(gvr)
	f.rw.UnreadableNoteFor(gvr).Set("")
	f.clusterSet(swapObj(gvr, "o01", "2", "v2"))
	f.request(reasonDivergence, swapKey("o01"))
	f.awaitSwaps(1)
	f.rw.WaitTypesWatchedForTest(t, gvr)
	if n := asked.Load(); n != 1 {
		t.Fatalf("RED: the new copy made the type servable: %d passes asked for, want 1", n)
	}
}
