// issue1972_mark_ends_with_the_page_test.go — #1972: a cell's mark ("an input moved, and
// no accepted Put has carried it in") goes only once the old cell was replaced or has
// left the store. Three ends of a dequeue removed it while the old cell stayed:
//
//	GONE     the object answered 404 on every attempt: the mark went before the cell;
//	REFUSED  the rebuild's Put was refused: nothing replaced the cell;
//	FILLED   the dequeue found no cell, and one was stored and marked before the dequeue
//	         took the key's window.
//
// Each arm drives the real processNext on the test's own goroutine, so the order is
// exact and nothing waits on time.

package cache

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func i1972Unfresh(r *refresher) (out [unfreshReasons]uint64) {
	for i := range out {
		out[i] = r.dirtyStats.unfresh[i].Load()
	}
	return out
}

func i1972WantUnfresh(t *testing.T, r *refresher, before [unfreshReasons]uint64, want unfreshReason) {
	t.Helper()
	before[want]++
	if got := i1972Unfresh(r); got != before {
		t.Errorf("windows ended unfresh (remarked, evicted, declined, dropped) = %v, want %v", got, before)
	}
}

func TestIssue1972_GONE_TheMarkStaysUntilThePageIsGone(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	terminalEnv(t)
	c, keys := terminalFixture(t, 1)
	key, r := keys[0], refresherSingleton()
	ResetGoneForgetHooksForTest()
	t.Cleanup(ResetGoneForgetHooksForTest)
	hooks := 0
	// Runs inside the eviction, before the cell leaves.
	RegisterGoneForgetHook(func(schema.GroupVersionResource, string, string) {
		hooks++
		if !c.Has(key) {
			t.Error("PRECONDITION: the cell left before the eviction")
		} else if !InputsMovedSincePut(key) {
			t.Error("RED (#1972): the old page is still in the store and its mark is gone: a read now calls it fresh")
		}
	})
	attempts := 0
	RegisterRefreshFunc("widgets", func(context.Context, string, ResolvedKeyInputs) error {
		attempts++
		return fmt.Errorf("re-fetch: %w", ErrSelfObjectGone)
	})
	before := i1972Unfresh(r)
	terminalMark(keys)
	for attempts <= maxRefreshRequeues {
		if !r.processNext(context.Background()) {
			t.Fatal("PRECONDITION: the refresher stopped")
		}
	}
	if hooks != 1 {
		t.Fatalf("PRECONDITION: the eviction ran %d times, want 1", hooks)
	}
	if c.Has(key) || InputsMovedSincePut(key) {
		t.Fatalf("after the eviction: cell stored = %v, mark = %v, want neither", c.Has(key), InputsMovedSincePut(key))
	}
	i1972WantUnfresh(t, r, before, unfreshEvicted)
}

func TestIssue1972_REFUSED_ARefusedRebuildLeavesThePageKnownAsOutOfDate(t *testing.T) {
	for _, evicted := range []bool{false, true} {
		t.Run(fmt.Sprintf("page_left_meanwhile=%v", evicted), func(t *testing.T) {
			CompleteRBACSnapshotForTest(t)
			terminalEnv(t)
			c, keys := terminalFixture(t, 1)
			key, r := keys[0], refresherSingleton()
			runs := 0
			RegisterRefreshFunc("widgets", func(ctx context.Context, k string, in ResolvedKeyInputs) error {
				runs++
				gen := c.CaptureGen(k)
				if evicted && !c.deleteForDep(k) {
					t.Error("PRECONDITION: the cell was not evicted")
				}
				putCtx, cancel := context.WithCancel(ctx)
				cancel() // the store takes nothing from a cancelled rebuild
				put := c.replaceIfGenRefresh(putCtx, k, &ResolvedEntry{RawJSON: []byte(`{"body":"new"}`), Inputs: &in}, gen)
				if put != PutRefused {
					t.Errorf("PRECONDITION: the Put was not refused: %v", put)
				}
				NoteRefreshWrite(ctx, k, put.Stored())
				return nil
			})
			before := i1972Unfresh(r)
			terminalMark(keys)
			r.processNext(context.Background())
			if runs != 1 {
				t.Fatalf("PRECONDITION: the rebuild ran %d times, want 1", runs)
			}

			entry, _ := c.GetNoTouch(key)
			if evicted {
				if entry != nil || InputsMovedSincePut(key) {
					t.Fatalf("the cell left: stored = %v, mark = %v, want neither", entry != nil, InputsMovedSincePut(key))
				}
				i1972WantUnfresh(t, r, before, unfreshEvicted)
				return
			}
			if entry == nil || string(entry.RawJSON) != `{"body":"old"}` {
				t.Fatalf("PRECONDITION: want the old page in the store, got %+v", entry)
			}
			if !InputsMovedSincePut(key) {
				t.Fatal("RED (#1972): the rebuild was refused, the old page stays, and its mark is gone: a read now calls it fresh")
			}
			if _, reason, ok := KnownStale(key); !ok || reason != "declined" {
				t.Fatalf("known-stale = %v (%q), want declined: the next read then starts the repair", ok, reason)
			}
			i1972WantUnfresh(t, r, before, unfreshDeclined)
		})
	}
}

func TestIssue1972_FILLED_APageStoredWhileItsKeyIsDequeuedKeepsItsMark(t *testing.T) {
	first := schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "firsts"}
	second := schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "seconds"}
	for _, filled := range []bool{true, false} {
		t.Run(fmt.Sprintf("filled=%v", filled), func(t *testing.T) {
			CompleteRBACSnapshotForTest(t)
			terminalEnv(t)
			c, keys := terminalFixture(t, 1)
			key, r := keys[0], refresherSingleton()
			in := mustInputs(t, c, key)
			mark := func(gvr schema.GroupVersionResource) {
				depEventSeq.Add(1)
				r.onDirtyMark(key, gvr, nil)
			}

			// A mark whose cell leaves just after the mark found it: the key is queued,
			// with a window and no cell.
			var left atomic.Bool
			t.Cleanup(SetRefreshHookResidencyCheckedHookForTest(func(string, bool) {
				if left.CompareAndSwap(false, true) && !c.deleteForDep(key) {
					t.Error("PRECONDITION: the cell was not evicted")
				}
			}))
			mark(first)
			if c.Has(key) || !InputsMovedSincePut(key) {
				t.Fatalf("PRECONDITION: cell stored = %v, window open = %v, want a window and no cell", c.Has(key), InputsMovedSincePut(key))
			}

			// The window's clock is read while the dequeue takes the window: after it
			// looked for the cell and after it consumed the triggers.
			fills := 0
			t.Cleanup(SetDirtyWindowClockForTest(func() time.Time {
				if _, pending := r.triggerGVRByKey.Load(key); filled && !pending && fills == 0 {
					fills++
					c.put(key, &ResolvedEntry{RawJSON: []byte(`{"body":"old"}`), Inputs: in})
					mark(second)
				}
				return time.Now()
			}))
			runs, both := 0, false
			RegisterRefreshFunc("widgets", func(ctx context.Context, k string, in ResolvedKeyInputs) error {
				runs++
				both = RefreshTriggerHas(ctx, first) && RefreshTriggerHas(ctx, second)
				c.put(k, &ResolvedEntry{RawJSON: []byte(`{"body":"new"}`), Inputs: &in})
				NoteRefreshWrite(ctx, k, true)
				return nil
			})
			before := i1972Unfresh(r)
			r.processNext(context.Background())
			if runs != 0 {
				t.Fatal("PRECONDITION: the dequeue found the cell, so it lost no mark")
			}
			if !filled {
				if InputsMovedSincePut(key) {
					t.Fatal("a mark is left on a key that has no cell: the next page stored there would read as stale")
				}
				if r.queue.Len() != 0 {
					t.Fatalf("%d keys queued for a cell that is gone", r.queue.Len())
				}
				i1972WantUnfresh(t, r, before, unfreshEvicted)
				return
			}

			if fills != 1 {
				t.Fatal("PRECONDITION: no page was stored while the key was dequeued")
			}
			if !c.Has(key) {
				t.Fatal("PRECONDITION: the stored page is gone")
			} else if !InputsMovedSincePut(key) {
				t.Fatal("RED (#1972): the page stored while its key was dequeued lost its mark: a read now calls it fresh")
			}
			if got := i1972Unfresh(r); got != before {
				t.Fatalf("windows ended unfresh = %v, want %v: the window is still open", got, before)
			}
			r.processNext(context.Background())
			if runs != 1 || !both {
				t.Fatalf("the next dequeue: %d refreshes, both triggers = %v, want 1 with both", runs, both)
			}
			if InputsMovedSincePut(key) || r.queue.Len() != 0 {
				t.Fatalf("after the refresh: mark = %v, %d keys queued, want neither", InputsMovedSincePut(key), r.queue.Len())
			}
		})
	}
}
