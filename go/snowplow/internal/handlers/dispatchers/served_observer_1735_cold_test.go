// served_observer_1735_cold_test.go — #1735: a cold serve's objects come from its own resolve's
// dep-gen sink. This file proves the sink is there on every cold cause the serve decision names,
// and that two concurrent calls of a permanently-declined key are each told their object even when
// the first's release stripped the key's edges before the second's body write.
package dispatchers

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// Every cold cause reaches the serve site with a dep-gen sink on its resolve's context, or says
// plainly that it has none. A cause with no sink would be a serve the observer is blind to.
func TestServedObserver_EveryColdCauseResolvesUnderADepGenSink(t *testing.T) {
	type arm struct {
		name  string
		setup func(t *testing.T, e *s1265Env) context.Context
	}
	arms := []arm{
		{"never_stored", func(t *testing.T, e *s1265Env) context.Context { return h1ReqCtx(h1User) }},
		{"declined_put", func(t *testing.T, e *s1265Env) context.Context {
			e.requesterDialled.Store(true)
			return h1ReqCtx(h1User)
		}},
		{"expired_ttl", func(t *testing.T, e *s1265Env) context.Context {
			t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "60")
			ctx := h1ReqCtx(h1User)
			e.warmCell(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"old":1}` + "\n")})
			t.Cleanup(cache.ResolvedCache().SetClockForTest(func() time.Time { return time.Now().Add(2 * time.Minute) }))
			return ctx
		}},
		{"evicted_maxage", func(t *testing.T, e *s1265Env) context.Context {
			t.Setenv("RESOLVED_CACHE_TTL_SECONDS", strconv.Itoa(10*24*3600))
			t.Setenv("RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS", "120")
			ctx := h1ReqCtx(h1User)
			e.warmCell(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"old":1}` + "\n")})
			t.Cleanup(cache.ResolvedCache().SetClockForTest(func() time.Time { return time.Now().Add(5 * time.Minute) }))
			return ctx
		}},
		{"ineligible_key", func(t *testing.T, e *s1265Env) context.Context { return h1ReqCtx("mallory") }},
		{"stale_input_resolve", func(t *testing.T, e *s1265Env) context.Context {
			e.onResolve = func(ctx context.Context) {
				if !cache.StaleServeDisabled(ctx) {
					cache.StaleServeSinkFromContext(ctx).Note("s1735-content-cell")
				}
			}
			return h1ReqCtx(h1User)
		}},
		{"dry_run", func(t *testing.T, e *s1265Env) context.Context { return cache.WithInert(h1ReqCtx(h1User)) }},
		{"cache_off_l1", func(t *testing.T, e *s1265Env) context.Context {
			t.Setenv("RESOLVED_CACHE_ENABLED", "false")
			cache.ResetResolvedCacheForTest()
			return h1ReqCtx(h1User)
		}},
		{"cache_off", func(t *testing.T, e *s1265Env) context.Context {
			t.Setenv("CACHE_ENABLED", "false")
			cache.ResetResolvedCacheForTest()
			return h1ReqCtx(h1User)
		}},
	}
	noSink := map[string]bool{"dry_run": true, "cache_off_l1": true, "cache_off": true}
	for _, tg := range s1265Targets {
		for _, a := range arms {
			t.Run(tg.name+"/"+a.name, func(t *testing.T) {
				e := s1265Setup(t, tg)
				ctx := a.setup(t, e)
				inner := e.onResolve
				var mu sync.Mutex
				sawSink := false
				e.onResolve = func(rctx context.Context) {
					if inner != nil {
						inner(rctx)
					}
					_, _, ok := cache.DepGenDepsFromContext(rctx)
					mu.Lock()
					sawSink = sawSink || ok
					mu.Unlock()
				}
				rec := e.serve(ctx, nil)
				if rec.Header().Get(ServeOutcomeHeader) != "cold" {
					t.Fatalf("setup: this arm is a cold serve; outcome %q", rec.Header().Get(ServeOutcomeHeader))
				}
				e.wantResolves(t, a.name, 1)
				mu.Lock()
				defer mu.Unlock()
				if noSink[a.name] {
					// By construction: no key (cache off) or an inert resolve records nothing. The
					// observer says so (a WARN) and reports nothing; no timer, no other source.
					if sawSink {
						t.Errorf("a cold serve (%s) was expected to carry no dep-gen sink, and does: drop it from noSink", a.name)
					}
					return
				}
				if !sawSink {
					t.Errorf("a cold serve (%s) resolved with no dep-gen sink on its context: the served-objects observer would be blind to it", a.name)
				}
			})
		}
	}
}

// With the cache off the observer can never be told anything, so registering it fails loudly at
// setup and registers nothing; with the cache on it registers. A dry run never arms and logs
// nothing.
func TestServedObserver_RegistrationFailsWhenTheCacheIsOffAndADryRunNeverArms(t *testing.T) {
	for _, env := range []string{"CACHE_ENABLED", "RESOLVED_CACHE_ENABLED"} {
		t.Run(env+"=false", func(t *testing.T) {
			t.Setenv("CACHE_ENABLED", "true")
			t.Setenv("RESOLVED_CACHE_ENABLED", "true")
			t.Setenv(env, "false")
			if err := ServedObserverAvailable(); err == nil || !strings.Contains(err.Error(), "served rules need the cache on") {
				t.Fatalf("ServedObserverAvailable = %v, want an error naming that served rules need the cache on", err)
			}
			if err := SetServedObjectsObserver(func([]cache.DepKey) {}); err == nil {
				SetServedObjectsObserver(nil)
				t.Fatal("registering the observer with the cache off succeeded: a served rule would run silently inert")
			}
			if servedObserver.Load() != nil {
				t.Fatal("a failed registration left an observer registered")
			}
			if err := SetServedObjectsObserver(nil); err != nil {
				t.Fatalf("removing the observer is refused: %v", err)
			}
		})
	}
	for _, tg := range s1265Targets {
		t.Run(tg.name+"/dry_run_never_arms", func(t *testing.T) {
			e := s1265Setup(t, tg)
			if err := ServedObserverAvailable(); err != nil {
				t.Fatalf("setup: the cache is on and the observer is unavailable: %v", err)
			}
			rec := registerServedRecorder(t)
			e.onResolve = recordsObject
			e.serve(cache.WithInert(h1ReqCtx(h1User)), nil)
			if e.resolves.Load() == 0 {
				t.Fatal("no resolve ran: the arm proves nothing")
			}
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("a dry run notified the observer: %v", calls)
			}
		})
	}
}

// Two concurrent calls of one permanently-declined key. Call B parks mid-resolve holding the build
// flight (#1646); call A, arriving meanwhile, JOINS that flight and waits instead of resolving. Once B
// is released A wakes, re-reads, misses (the key is declined, nothing is stored) and resolves cold
// under its own dep-gen sink. Both calls are told their object, and the declined key's tracker edges
// are gone at the end.
func TestServedObserver_TwoConcurrentDeclinedCallsAreEachToldTheirObject(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.requesterDialled.Store(true) // declined for every call: the key never has a cell
			reachedB := make(chan struct{})
			releaseB := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(releaseB) }) }
			defer release() // a failing arm must never leave B parked
			var n int
			var mu sync.Mutex
			resolves := func() int { mu.Lock(); defer mu.Unlock(); return n }
			e.onResolve = func(ctx context.Context) {
				recordsObject(ctx)
				mu.Lock()
				n++
				me := n
				mu.Unlock()
				if me == 1 { // call B: parked mid-resolve, holding the flight
					close(reachedB)
					select {
					case <-releaseB:
					case <-time.After(30 * time.Second):
					}
				}
			}
			ctx := h1ReqCtx(h1User)
			doneB := make(chan struct{})
			go func() { defer close(doneB); e.serve(ctx, nil) }() // B
			select {
			case <-reachedB:
			case <-time.After(10 * time.Second):
				t.Fatal("call B never reached its resolve")
			}
			doneA := make(chan struct{})
			go func() { defer close(doneA); e.serve(ctx, nil) }() // A joins B's flight
			l1646WaitFor(t, "call A to wait in the join", func() bool { return buildJoinWaiting.Load() == 1 })
			if got := resolves(); got != 1 {
				t.Fatalf("call A resolved (%d resolves) while B still held the flight: it did not wait for the build", got)
			}
			release()
			for name, d := range map[string]chan struct{}{"A": doneA, "B": doneB} {
				select {
				case <-d:
				case <-time.After(10 * time.Second):
					t.Fatalf("call %s never finished after B was released", name)
				}
			}
			if got := resolves(); got != 2 {
				t.Fatalf("%d resolves after both calls, want 2: the joiner did not resolve cold after its wait", got)
			}
			key, _, _ := e.key(t, ctx)
			if held := len(cache.Deps().EdgesUnder(key)); held != 0 {
				t.Fatalf("the tracker holds %d edges under the declined key after both calls", held)
			}
			calls := rec.settle(t)
			if len(calls) != 2 {
				t.Fatalf("two concurrent calls, %d notifications: %v", len(calls), calls)
			}
			for i, c := range calls {
				wantOneServeOf(t, "call "+strconv.Itoa(i), [][]cache.DepKey{c})
			}
		})
	}
}
