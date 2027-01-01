package cache

// window_covered_test.go: somebody else's write brings a known-stale answer up to date while a
// refresh of it is in flight, and that refresh then fails. The window closes, as it does when such a
// write finds the answer at rest (dirtyStamp.covered). And it stays open in every order of events
// in which the stored answer may lack the latest change.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var coveredGVR = schema.GroupVersionResource{Group: "composition.krateo.io", Version: "v1", Resource: "fullstackapps"}

// coveredCell is a known-stale answer with a refresh in flight. No worker runs, and the clock of
// the windows stands still between two steps.
type coveredCell struct {
	t   *testing.T
	c   *ResolvedCacheStore
	r   *refresher
	key string
	in  *ResolvedKeyInputs
	t0  time.Time    // of the window whose refresh is in flight
	ms  atomic.Int64 // the clock, from the first change
}

func newCoveredCell(t *testing.T) *coveredCell {
	t.Helper()
	CompleteRBACSnapshotForTest(t) // #1233: without one the store takes nothing
	c, r, key, t0 := k884Cell(t)
	w := &coveredCell{t: t, c: c, r: r, key: key, in: mustInputs(t, c, key), t0: t0}
	t.Cleanup(SetDirtyWindowClockForTest(func() time.Time { return t0.Add(time.Duration(w.ms.Load()) * time.Millisecond) }))
	// As StartRefresher does: a remark is a mark.
	Deps().SetRefreshHook(func(k string, g schema.GroupVersionResource) { r.onDirtyMark(k, g, nil) })
	w.begin()
	return w
}

// begin is the beginning of a refresh.
func (w *coveredCell) begin() {
	w.t.Helper()
	w.ms.Add(1000)
	if t0, open := w.r.beginWindow(w.key); !open || !t0.Equal(w.t0) {
		w.t.Fatalf("SETUP: the refresh found no window from %v", w.t0)
	}
}

// reads is the beginning of a resolve that will write the answer.
func (w *coveredCell) reads() context.Context { return WithL1KeyContext(context.Background(), w.key) }

func (w *coveredCell) entry() *ResolvedEntry {
	in := *w.in
	return &ResolvedEntry{RawJSON: []byte(`{"body":"new"}`), Inputs: &in}
}

func (w *coveredCell) write(ctx context.Context) {
	w.t.Helper()
	w.store(ctx, w.entry())
}

// writeFromOld is a write whose resolve was given a part that is known to be old.
func (w *coveredCell) writeFromOld(ctx context.Context) {
	w.t.Helper()
	e := w.entry()
	e.StaleDerived = true
	w.store(ctx, e)
}

func (w *coveredCell) store(ctx context.Context, e *ResolvedEntry) {
	w.t.Helper()
	w.ms.Add(1000)
	if !w.c.putIfGen(ctx, w.key, e, w.c.CaptureGen(w.key)) {
		w.t.Fatal("SETUP: the write was refused")
	}
	if _, _, stale := KnownStale(w.key); stale {
		w.t.Fatal("SETUP: the write did not end the known-stale state")
	}
}

// change is an event that marks the answer.
func (w *coveredCell) change() {
	w.ms.Add(1000)
	depEventSeq.Add(1)
	w.r.markDirty(w.key, windowNow())
}

// coveredFails are the ways in which a refresh fails.
var coveredFails = []struct {
	name string
	fail func(w *coveredCell)
}{
	{"an attempt that will be repeated", func(w *coveredCell) { w.r.windowContinue(w.key, w.t0) }},
	{"a refusal", func(w *coveredCell) { w.r.windowUnfresh(w.key, w.t0, unfreshDropped, knownStaleNone) }},
	{"a declined store", func(w *coveredCell) { w.r.settleDequeue(w.key, w.t0, true, nil) }},
}

// Faults: the window never closes while a refresh is in flight; the sample says when the refresh
// failed, not when the answer was renewed.
func TestCoveredWindow_ClosesWhenTheRefreshFails(t *testing.T) {
	for _, f := range coveredFails {
		for _, changed := range []bool{false, true} {
			name := f.name
			if changed {
				name += ", and a change came before the write began to read"
			}
			t.Run(name, func(t *testing.T) {
				w := newCoveredCell(t)
				if changed {
					w.change()
				}
				w.write(w.reads())
				if _, open := dirtySince(w.key); !open {
					t.Fatal("SETUP: the window has closed while the refresh is still in flight")
				}
				want := w.ms.Load()
				var samples []int64
				SetDirtyToFreshRecorder(func(ms int64) { samples = append(samples, ms) })
				t.Cleanup(func() { SetDirtyToFreshRecorder(nil) })
				var before, after [unfreshReasons]uint64
				for i := range before {
					before[i] = w.r.dirtyStats.unfresh[i].Load()
				}
				w.ms.Add(5000)
				f.fail(w)
				if s, open := dirtyStampFor(w.key); open {
					t.Fatalf("RED: the stored answer has the latest change, and after the refresh failed its window is still open (known-stale: %v)", s.stale != knownStaleNone)
				}
				if len(samples) != 1 || samples[0] != want {
					t.Fatalf("RED: the samples are %v ms, want one of %d ms: from the change to the write", samples, want)
				}
				for i := range after {
					after[i] = w.r.dirtyStats.unfresh[i].Load()
				}
				if after != before {
					t.Fatalf("RED: a window that ended with a new answer counts as one that did not: %v, before %v", after, before)
				}
				w.change()
				if since, open := dirtySince(w.key); !open || !since.Equal(windowNow()) {
					t.Fatalf("RED: the next change has opened no window of its own (open: %v)", open)
				}
			})
		}
	}
}

// Faults: every accepted write covers the window; a later change does not take that back; one
// whose number is not higher does not; a write over it does not; one that can not say when it
// began to read does not; a refused write covers the window; so does one made from a part that is
// known to be old; such a write over it does not take that back.
func TestCoveredWindow_StaysOpenWhileTheAnswerMayLackAChange(t *testing.T) {
	for _, o := range []struct {
		name  string
		order func(w *coveredCell)
	}{
		// The mark is of nothing that the write has read, as one that a stored list passes on
		// (remarkLayerConsumers). So the write is not marked again, and only its beginning
		// says that it may lack the change.
		{"a change after the write began to read", func(w *coveredCell) {
			ctx := w.reads()
			w.change()
			remarks := Deps().movedRemarkGuardedTotal.Load()
			w.write(ctx)
			if Deps().movedRemarkGuardedTotal.Load() != remarks {
				w.t.Fatal("SETUP: the write was marked again")
			}
		}},
		{"a change after the write", func(w *coveredCell) {
			w.write(w.reads())
			w.change()
		}},
		{"a write made from a copy that is older than the change", func(w *coveredCell) {
			before := depEventSeq.Load()
			Deps().bumpCoordinateGen(coveredGVR, "ns", "a")
			w.r.markDirty(w.key, windowNow())
			ctx := w.reads() // it begins after the change, and takes over what was read before
			Deps().Record(ctx, w.key, coveredGVR, "ns", "a")
			NoteContentAsOf(ctx, coveredGVR, "ns", "a", before)
			remarks := Deps().movedRemarkGuardedTotal.Load()
			w.write(ctx)
			if Deps().movedRemarkGuardedTotal.Load() != remarks+1 {
				w.t.Fatal("SETUP: the write was not marked again")
			}
		}},
		{"an older write over the one that had the change", func(w *coveredCell) {
			older := w.reads()
			w.change()
			w.write(w.reads())
			w.write(older)
		}},
		{"a write over it that does not say when it began to read", func(w *coveredCell) {
			w.write(w.reads())
			if !w.c.put(w.key, w.entry()) {
				w.t.Fatal("SETUP: the plain write was refused")
			}
		}},
		{"a write made from a part that is known to be old", func(w *coveredCell) {
			w.writeFromOld(w.reads())
		}},
		{"a write made from such a part over the one that had the change", func(w *coveredCell) {
			w.write(w.reads())
			w.writeFromOld(w.reads())
		}},
		{"a write for an answer that has left the store since, and is stored again", func(w *coveredCell) {
			ctx, gen := w.reads(), w.c.CaptureGen(w.key)
			if !w.c.deleteForDep(w.key) || !w.c.put(w.key, w.entry()) {
				w.t.Fatal("SETUP: the answer was not removed and stored again")
			}
			w.ms.Add(1000)
			w.t0 = windowNow()
			w.r.markDirty(w.key, w.t0) // a remark: no new event
			w.begin()
			w.r.windowUnfresh(w.key, w.t0, unfreshDropped, knownStaleNone)
			w.begin()
			if w.c.putIfGen(ctx, w.key, w.entry(), gen) {
				w.t.Fatal("SETUP: a write for the removed answer was accepted")
			}
		}},
	} {
		for _, f := range coveredFails {
			t.Run(o.name+": "+f.name, func(t *testing.T) {
				w := newCoveredCell(t)
				o.order(w)
				w.ms.Add(1000)
				f.fail(w)
				if since, open := dirtySince(w.key); !open || !since.Equal(w.t0) {
					t.Fatalf("RED: %s, and the window has closed too early (open: %v)", o.name, open)
				}
			})
		}
	}
}
