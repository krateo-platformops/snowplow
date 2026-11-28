// narrow_603_rerecord_test.go — #603 step 2: nothing is narrowed while a key's
// computation is in progress, a RE-resolve of an already narrowed key included.
//
// A re-record of an existing narrowed edge used to keep the old read set for the
// whole re-computation, so a spec edit that adds `.status.phase` met an edge
// narrowed to `.metadata.name` until the new Put. The scope that records an edge
// now owns it, and a new owner resets it to pending (reads as all); only the
// owner's Put may narrow it again.
//
//	RR1  the reviewer's repro: after the re-record and before the Put the edge
//	     reads all, and the new Put narrows it to the NEW read set;
//	RR2  a refresher pass and a concurrent /call of one key: the edge stays all
//	     until the owner's (last started) Put, and a superseded computation's
//	     own accepted Put never narrows it (either commit order);
//	RR3  the same under -race, resolves running concurrently.
package api

import (
	"context"
	"strings"
	"sync"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func narrowed603(s string) bool { return strings.HasPrefix(s, "narrowed:") }

// resolveCtx603 is resolve765b with an explicit fresh ctx per computation (each
// WithL1KeyContext is one computation's scope).
func resolveCtx603(key string, st *templates.API) context.Context {
	return resolve765b(key, st)
}

func TestNarrow603_RR1_AReResolveResetsTheEdgeUntilItsPut(t *testing.T) {
	newWatcher375(t)
	const key = "n603-rr1"
	v1 := resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
	cache.NarrowScopeFromContext(v1, key).Commit() // V1's Put
	if got := cache.ListInterestStateForTest(key, dk765()); !narrowed603(got) || strings.Contains(got, "phase") {
		t.Fatalf("setup: V1 must narrow to .metadata.name, got %q", got)
	}
	// V2: the spec was edited to read .status.phase as well.
	v2 := resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name, phase: .status.phase}]`))
	if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
		t.Fatalf("RR1 RED: during V2's computation (after the re-record, before the Put) the edge is %q, still the "+
			"read set V1 decided: a status.phase event would be skipped", got)
	}
	cache.NarrowScopeFromContext(v2, key).Commit() // V2's Put
	if got := cache.ListInterestStateForTest(key, dk765()); !narrowed603(got) || !strings.Contains(got, "phase") {
		t.Fatalf("RR1: V2's Put must narrow the edge to the NEW read set (with phase), got %q", got)
	}
}

func TestNarrow603_RR2_ASupersededComputationNeverNarrows(t *testing.T) {
	for _, order := range []string{"owner-last", "superseded-last"} {
		t.Run(order, func(t *testing.T) {
			newWatcher375(t)
			key := "n603-rr2-" + order
			r := resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name}]`)) // the refresher pass: starts first
			c := resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name}]`)) // a /call: starts later, owns the edge
			if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
				t.Fatalf("RR2 RED: with two computations in flight the edge is %q", got)
			}
			rs, cs := cache.NarrowScopeFromContext(r, key), cache.NarrowScopeFromContext(c, key)
			if order == "owner-last" {
				rs.Commit() // the superseded computation's Put lands first
				if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
					t.Fatalf("RR2 RED: a superseded computation's Put narrowed the edge: %q", got)
				}
				cs.Commit()
				if got := cache.ListInterestStateForTest(key, dk765()); !narrowed603(got) {
					t.Fatalf("RR2: the owner's Put must narrow the edge, got %q", got)
				}
				return
			}
			cs.Commit() // the owner's Put lands first: narrowed
			if got := cache.ListInterestStateForTest(key, dk765()); !narrowed603(got) {
				t.Fatalf("RR2 setup: the owner's Put must narrow the edge, got %q", got)
			}
			rs.Commit() // then a superseded computation's accepted Put: the stored body is not the owner's
			if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
				t.Fatalf("RR2 RED: the edge stayed narrowed after a superseded computation's accepted Put: %q", got)
			}
		})
	}
}

// RR3 runs the computations of one key concurrently (-race), and commits them
// concurrently: the edge is never narrowed before the first commit, and after
// every commit it is narrowed only if the owner's was the last one.
func TestNarrow603_RR3_ConcurrentComputationsOfOneKey(t *testing.T) {
	newWatcher375(t)
	const key, n = "n603-rr3", 4
	ctxs := make([]context.Context, n)
	var wg sync.WaitGroup
	for i := range ctxs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctxs[i] = resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
		}()
	}
	wg.Wait()
	if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
		t.Fatalf("RR3 RED: narrowed before any Put: %q", got)
	}
	for i := range ctxs {
		wg.Add(1)
		go func() { defer wg.Done(); cache.NarrowScopeFromContext(ctxs[i], key).Commit() }()
	}
	wg.Wait()
	// Whatever the interleaving, a later sequential re-resolve + Put narrows it again.
	v := resolveCtx603(key, stage765(`[.w.items[] | {name: .metadata.name}]`))
	if got := cache.ListInterestStateForTest(key, dk765()); narrowed603(got) {
		t.Fatalf("RR3 RED: narrowed during a re-resolve: %q", got)
	}
	cache.NarrowScopeFromContext(v, key).Commit()
	if got := cache.ListInterestStateForTest(key, dk765()); !narrowed603(got) {
		t.Fatalf("RR3: the last computation's Put must narrow, got %q", got)
	}
}
