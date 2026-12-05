package cache

// #1705 — a resolve whose context was cancelled (its client went away) is
// stored in no cell: the store's own admission refuses it, for every write that
// takes the resolve's context, whoever writes.

import (
	"context"
	"testing"
	"time"
)

func TestIssue1705_TheStoreAdmitsNoWriteOfACancelledResolve(t *testing.T) {
	setSnapshot1233(t, &RBACSnapshot{Synced: true})
	cancelled := func() context.Context {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}
	for _, w := range storeWrites1233 {
		if w.noCtx {
			continue // takes no ctx: the cancellation cannot reach it
		}
		t.Run(w.name, func(t *testing.T) {
			c := newResolvedCache(10, 1<<20, time.Hour)
			key := "k-" + w.name
			if w.name == "PutContentIfGen" {
				key, _ = contentKey1233("cm")
			}
			if w.replace {
				if !c.put(key, &ResolvedEntry{RawJSON: []byte(`{"v":0}`), Inputs: &ResolvedKeyInputs{CacheEntryClass: w.class}}) {
					t.Fatal("setup: the live cell must be written")
				}
			}
			if w.do(cancelled(), c, key) {
				t.Fatalf("#1705 RED: %s stored the result of a cancelled resolve", w.name)
			}
			got, resident := c.GetNoTouch(key)
			if w.replace {
				if !resident || string(got.RawJSON) != `{"v":0}` {
					t.Fatalf("#1705 RED: %s replaced the live cell with a cancelled resolve's body", w.name)
				}
			} else if resident {
				t.Fatalf("#1705 RED: %s left a cell resident for a cancelled resolve", w.name)
			}

			// Control: the same write under a live context stores, so the refusal
			// above is the cancellation and not the fixture.
			c2 := newResolvedCache(10, 1<<20, time.Hour)
			if w.replace {
				c2.put(key, &ResolvedEntry{RawJSON: []byte(`{"v":0}`), Inputs: &ResolvedKeyInputs{CacheEntryClass: w.class}})
			}
			if !w.do(context.Background(), c2, key) {
				t.Fatalf("control: %s must store under a live context", w.name)
			}
			// A deadline is not a cancellation: an expired ctx keeps today's behaviour.
			dctx, dcancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer dcancel()
			c3 := newResolvedCache(10, 1<<20, time.Hour)
			if w.replace {
				c3.put(key, &ResolvedEntry{RawJSON: []byte(`{"v":0}`), Inputs: &ResolvedKeyInputs{CacheEntryClass: w.class}})
			}
			if !w.do(dctx, c3, key) {
				t.Fatalf("a deadline-expired ctx must not be treated as a client cancel (%s)", w.name)
			}
		})
	}
}
