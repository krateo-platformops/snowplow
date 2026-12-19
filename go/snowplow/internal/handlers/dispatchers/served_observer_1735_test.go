// served_observer_1735_test.go — #1735: the served-objects observer, driven through the REAL
// restactions and widgets ServeHTTP (the #1265 harness: only the H1 seams are swapped).
//
// THE ORACLE IS NOT THE INSTRUMENT. The edge a serve depends on is recorded by the resolve seam
// itself (cache.Deps().Record under the key in its ctx, as the real resolve does at
// resolve.go's innerCall site) or placed under a warmed cell's key before the hit; the
// observer's record is then checked against those objects, never against another reading of the
// observer.
//
//   - V1 every serve variant (fresh hit, stale hits, seeded cell, cold resolve whose cell is
//     stored, cold resolve declined, cold resolve whose edges a concurrent release or a refused
//     Put stripped) notifies the observer exactly once, with the object;
//   - V2 traffic that is not a top-level customer call (seed, refresher, prewarm hops, nested
//     self-loopbacks, exports, stale re-runs, demand revalidation) never does; neither does a
//     refused call;
//   - V3 only exact object edges are reported: a list edge names no object;
//   - V4 the nil observer (production) leaves bodies, headers and counters exactly as they are;
//   - V5 the hand-off is bounded and never blocks the serve.
package dispatchers

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/plumbing/endpoints"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

var (
	gvr1735      = schema.GroupVersionResource{Group: "composition.krateo.io", Version: "v1", Resource: "benchapps1735"}
	sentinel1735 = cache.DepKey{GVR: gvr1735, Namespace: "sentinel-ns", Name: "sentinel-1735"}
)

const obj1735 = "obj-a-1735"

// servedRecorder is a registered observer that keeps what it was told.
type servedRecorder struct {
	mu    sync.Mutex
	calls [][]cache.DepKey
	// block, when set, holds the observer until it is closed (the bounded hand-off arm).
	block chan struct{}
}

func (r *servedRecorder) fn(objs []cache.DepKey) {
	if r.block != nil {
		<-r.block
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, append([]cache.DepKey(nil), objs...))
}

func mustSetServed(t *testing.T, fn ServedObjectsObserver) {
	t.Helper()
	if err := SetServedObjectsObserver(fn); err != nil {
		t.Fatalf("setup: %v", err)
	}
}

func registerServedRecorder(t *testing.T) *servedRecorder {
	t.Helper()
	r := &servedRecorder{}
	mustSetServed(t, r.fn)
	t.Cleanup(func() { SetServedObjectsObserver(nil) })
	return r
}

// settle returns what the observer was told so far, other than a sentinel pushed behind it: the
// queue is FIFO and has one worker, so once the sentinel arrives everything before it has.
func (r *servedRecorder) settle(t *testing.T) [][]cache.DepKey {
	t.Helper()
	st := servedObserver.Load()
	if st == nil {
		t.Fatal("setup: no observer is registered")
	}
	st.notify(context.Background(), []cache.DepKey{sentinel1735})
	deadline := time.Now().Add(10 * time.Second)
	for {
		r.mu.Lock()
		var out [][]cache.DepKey
		seen := false
		for _, c := range r.calls {
			if len(c) == 1 && c[0] == sentinel1735 {
				seen = true
				continue
			}
			out = append(out, c)
		}
		r.mu.Unlock()
		if seen {
			r.mu.Lock()
			r.calls = nil
			r.mu.Unlock()
			return out
		}
		if time.Now().After(deadline) {
			t.Fatal("the observer's worker did not reach the sentinel within 10s")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// recordsObject is the resolve's read of the object: the exact edge and a list edge (which must
// never reach the observer), under the key the resolve's ctx carries.
func recordsObject(ctx context.Context) {
	key := cache.L1KeyFromContext(ctx)
	cache.Deps().Record(ctx, key, gvr1735, h1NS, obj1735)
	cache.Deps().RecordList(ctx, key, gvr1735, h1NS)
}

// wantOneServeOf asserts the observer was told exactly once, with the object once, and with no
// list edge among what it was told.
func wantOneServeOf(t *testing.T, what string, calls [][]cache.DepKey) {
	t.Helper()
	if len(calls) != 1 {
		t.Fatalf("%s: the observer was called %d times, want exactly once: %v", what, len(calls), calls)
	}
	n := 0
	for _, dk := range calls[0] {
		if dk.Name == "" || dk.Name == "*" {
			t.Fatalf("%s: the observer was told a list edge %v: it names no object", what, dk)
		}
		if dk.GVR == gvr1735 && dk.Namespace == h1NS && dk.Name == obj1735 {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%s: the object was reported %d times, want once: %v", what, n, calls[0])
	}
}

// warmWithEdge warms a cell under the request's key with the object's edge under it, as a stored
// resolve's would be.
func (e *s1265Env) warmWithEdge(t *testing.T, ctx context.Context, entry *cache.ResolvedEntry) string {
	t.Helper()
	key, handle, inputs := e.key(t, ctx)
	if handle == nil || inputs == nil || inputs.BindingUID == "" {
		t.Fatalf("setup: expected a live, servable key; key=%q", key)
	}
	cache.Deps().Record(ctx, key, gvr1735, h1NS, obj1735)
	cache.Deps().RecordList(ctx, key, gvr1735, h1NS)
	entry.Inputs = inputs
	putFixture(handle, key, entry)
	return key
}

// --- V1: every serve variant ---------------------------------------------------

func TestServedObserver_EveryServeVariantNotifiesExactlyOnceWithTheObject(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name

		t.Run(h+"/cold_resolve_stored", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.onResolve = recordsObject
			r := e.serve(h1ReqCtx(h1User), nil)
			s1265Header(t, "a cold resolve", r, "cold")
			key, handle, _ := e.key(t, h1ReqCtx(h1User))
			if _, ok := handle.Get(key); !ok {
				t.Fatal("setup: this arm is the stored cold resolve")
			}
			wantOneServeOf(t, "a cold resolve whose cell is stored", rec.settle(t))
		})

		t.Run(h+"/fresh_hit", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			r := e.serve(ctx, nil)
			s1265Header(t, "a hit", r, "fresh")
			e.wantResolves(t, "a hit", 0)
			wantOneServeOf(t, "a fresh hit", rec.settle(t))
		})

		t.Run(h+"/stale_hit_dirty", func(t *testing.T) {
			e := s1265Setup(t, tg)
			cache.ResetRefresherForTest()
			t.Cleanup(cache.ResetRefresherForTest)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			key := e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			cache.DirtyMarkForTest(key)
			r := e.serve(ctx, nil)
			s1265Header(t, "a dirty hit", r, "stale")
			wantOneServeOf(t, "a stale hit (inputs moved since its Put)", rec.settle(t))
		})

		t.Run(h+"/stale_hit_stale_derived", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n"), StaleDerived: true})
			r := e.serve(ctx, nil)
			s1265Header(t, "a stale-derived hit", r, "stale")
			wantOneServeOf(t, "a stale-derived hit", rec.settle(t))
		})

		t.Run(h+"/seeded_cell_hit", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"seeded":1}` + "\n"), SeededAtBoot: true})
			r := e.serve(ctx, nil)
			s1265Header(t, "a seeded cell", r, "fresh")
			wantOneServeOf(t, "a seeded cell", rec.settle(t))
		})

		// A Put gate declined the cell (here: a requester-credential read): nothing resident under
		// the key, but the resolve read the object and the visitor was shown what it read.
		t.Run(h+"/cold_resolve_put_declined", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.requesterDialled.Store(true)
			e.onResolve = recordsObject
			ctx := h1ReqCtx(h1User)
			r := e.serve(ctx, nil)
			s1265Header(t, "a declined resolve", r, "cold")
			key, handle, _ := e.key(t, ctx)
			if _, ok := handle.Get(key); ok {
				t.Fatal("setup: the Put must have been declined")
			}
			wantOneServeOf(t, "a cold resolve whose Put was declined", rec.settle(t))
		})

		// Another call of the same key ended declined and released the key's edges (the tracker's
		// releaseUnstored strips EVERY edge of a non-resident key) while this one was resolving.
		// The tracker holds nothing under the key at the body write; the resolve's own record does.
		t.Run(h+"/cold_resolve_edges_stripped_by_a_concurrent_release", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.requesterDialled.Store(true)
			e.onResolve = func(ctx context.Context) {
				recordsObject(ctx)
				cache.Deps().RemoveL1Key(cache.L1KeyFromContext(ctx)) // the other call's release
			}
			ctx := h1ReqCtx(h1User)
			r := e.serve(ctx, nil)
			s1265Header(t, "a call whose edges were stripped", r, "cold")
			key, _, _ := e.key(t, ctx)
			if held := len(cache.Deps().EdgesUnder(key)); held != 0 {
				t.Fatalf("setup: the tracker still holds %d edges under the key; the arm proves nothing", held)
			}
			wantOneServeOf(t, "a cold resolve whose edges the tracker lost", rec.settle(t))
		})

		// The cell's Put is refused (the key was evicted during the resolve): the refusal strips
		// the key's edges before the body is written.
		t.Run(h+"/cold_resolve_put_refused", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			key, handle, _ := e.key(t, ctx)
			e.onResolve = func(rctx context.Context) {
				recordsObject(rctx)
				c := cache.ResolvedCache()
				c.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"racer":true}`)})
				c.DeleteForTest(key)
			}
			r := e.serve(ctx, nil)
			s1265Header(t, "a call whose Put was refused", r, "cold")
			if _, ok := handle.Get(key); ok {
				t.Fatal("setup: the Put must have been refused")
			}
			if held := len(cache.Deps().EdgesUnder(key)); held != 0 {
				t.Fatalf("setup: the tracker still holds %d edges under the key; the arm proves nothing", held)
			}
			wantOneServeOf(t, "a cold resolve whose Put was refused", rec.settle(t))
		})

		// Served again: the observer is told again (once-ness is the observer's, by uid).
		t.Run(h+"/every_serve_is_reported", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.onResolve = recordsObject
			ctx := h1ReqCtx(h1User)
			e.serve(ctx, nil) // cold
			e.serve(ctx, nil) // hit
			calls := rec.settle(t)
			if len(calls) != 2 {
				t.Fatalf("two customer calls, %d notifications: %v", len(calls), calls)
			}
		})
	}
}

// --- V2: only a top-level customer call that was served --------------------------

func TestServedObserver_NonCustomerTrafficAndRefusalsNeverNotify(t *testing.T) {
	arms := []struct {
		name string
		ctx  func() context.Context
		edit func(*http.Request)
	}{
		{"seed_self_loopback", nil, func(r *http.Request) {
			r.Header.Set(workclass.Header, workclass.Seed.String())
			r.Header.Set(cache.BackgroundHeader, "1")
			r.Header.Set(cache.NestedDepthHeader, "1")
		}},
		{"background_hop", nil, func(r *http.Request) { r.Header.Set(cache.BackgroundHeader, "1") }},
		{"refresher_work_class", nil, func(r *http.Request) { r.Header.Set(workclass.Header, workclass.Refresh.String()) }},
		{"customer_nested_self_loopback", nil, func(r *http.Request) { r.Header.Set(cache.NestedDepthHeader, "1") }},
		{"export_redispatch", func() context.Context { return cache.WithExportRead(h1ReqCtx(h1User)) }, nil},
		{"stale_rerun_pass", func() context.Context { return cache.WithStaleServeDisabled(h1ReqCtx(h1User)) }, nil},
	}
	for _, tg := range s1265Targets {
		h := tg.name
		for _, a := range arms {
			t.Run(h+"/"+a.name, func(t *testing.T) {
				e := s1265Setup(t, tg)
				rec := registerServedRecorder(t)
				e.onResolve = recordsObject
				ctx := h1ReqCtx(h1User)
				if a.ctx != nil {
					ctx = a.ctx()
				}
				e.serve(ctx, a.edit)
				if e.resolves.Load() == 0 {
					t.Fatal("no resolve ran: the arm proves nothing")
				}
				if calls := rec.settle(t); len(calls) != 0 {
					t.Fatalf("a %s serve notified the observer: %v", a.name, calls)
				}
			})
		}

		// A hit on a warm cell from a non-customer caller notifies nothing either.
		t.Run(h+"/background_hit", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			e.serve(ctx, func(r *http.Request) { r.Header.Set(workclass.Header, workclass.Refresh.String()) })
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("a background hit notified the observer: %v", calls)
			}
		})

		t.Run(h+"/refused", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.onResolve = recordsObject
			e.allow.Store(false)
			if r := e.serve(h1ReqCtx(h1User), nil); r.Code != http.StatusForbidden {
				t.Fatalf("setup: a denied dispatch must 403; got %d", r.Code)
			}
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("a refused call notified the observer: %v", calls)
			}
		})
	}

	// The real seed (cohort / keep-warm units go through seedOneWidget).
	t.Run("widgets/seed", func(t *testing.T) {
		e := s1265Setup(t, s1265Targets[1])
		rec := registerServedRecorder(t)
		e.onResolve = recordsObject
		entry := liveEntry(h1WidgetUnstructured(map[string]any{}), h1WidgetGVR, unpaginatedPrewarm)
		seedCtx := withCohortSeedContext(context.Background(),
			seedTarget{Username: h1User, Groups: []string{"devs"}}, endpoints.Endpoint{}, nil)
		if err := seedOneWidget(seedCtx, entry, h1NS, seedModeBoot); err != nil {
			t.Fatalf("seedOneWidget: %v", err)
		}
		if e.resolves.Load() == 0 {
			t.Fatal("setup: the seed never reached the resolve: the arm proves nothing")
		}
		if calls := rec.settle(t); len(calls) != 0 {
			t.Fatalf("a seed notified the observer: %v", calls)
		}
	})
}

// --- V3: a cell that does not depend on an object, and a list edge, name none ----

func TestServedObserver_OnlyTheObjectsTheCellDependsOnAreReported(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			e.onResolve = func(ctx context.Context) { // a list edge only: no object
				cache.Deps().RecordList(ctx, cache.L1KeyFromContext(ctx), gvr1735, h1NS)
			}
			e.serve(h1ReqCtx(h1User), nil)
			for _, c := range rec.settle(t) {
				for _, dk := range c {
					if dk.GVR == gvr1735 {
						t.Fatalf("a list edge was reported as an object: %v", dk)
					}
				}
			}
		})
	}
}

// --- V4: the production nil observer ---------------------------------------------------

// With no observer registered a serve is what it was: the same body, headers and counters as one
// with an observer that ignores everything; and no worker is started.
func TestServedObserver_NilObserverChangesNothing(t *testing.T) {
	if servedObserver.Load() != nil {
		t.Fatal("setup: an observer is registered at test start; production has none")
	}
	for _, tg := range s1265Targets {
		type outcome struct {
			bodies  []string
			headers []string
			delta   map[string]uint64
			status  []int
		}
		run := func(t *testing.T, observe bool) outcome {
			e := s1265Setup(t, tg)
			if observe {
				mustSetServed(t, func([]cache.DepKey) {})
				t.Cleanup(func() { SetServedObjectsObserver(nil) })
			}
			e.onResolve = recordsObject
			ctx := h1ReqCtx(h1User)
			before := s1265Snap(t)
			var o outcome
			for i := 0; i < 3; i++ { // cold, then two hits
				r := e.serve(ctx, nil)
				o.bodies = append(o.bodies, r.Body.String())
				o.headers = append(o.headers, r.Header().Get(ServeOutcomeHeader)+"|"+r.Header().Get(ServeCauseHeader))
				o.status = append(o.status, r.Code)
			}
			o.delta = s1265Delta(t, before)
			return o
		}
		t.Run(tg.name, func(t *testing.T) {
			nilObs := run(t, false)
			if servedObserver.Load() != nil {
				t.Fatal("the nil run left an observer registered")
			}
			withObs := run(t, true)
			want := map[string]uint64{tg.name + "|cold": 1, tg.name + "|fresh": 2, "cold|" + tg.name + "|" + coldCauseNeverStored: 1}
			if len(nilObs.delta) != len(want) {
				t.Fatalf("nil observer: counters moved %v, want %v", nilObs.delta, want)
			}
			for k, v := range want {
				if nilObs.delta[k] != v || withObs.delta[k] != v {
					t.Fatalf("counters differ: nil=%v with=%v want=%v", nilObs.delta, withObs.delta, want)
				}
			}
			for i := range nilObs.bodies {
				if nilObs.bodies[i] != withObs.bodies[i] || nilObs.headers[i] != withObs.headers[i] || nilObs.status[i] != withObs.status[i] {
					t.Fatalf("serve %d differs with an observer: nil=(%d %q %q) with=(%d %q %q)", i,
						nilObs.status[i], nilObs.headers[i], nilObs.bodies[i], withObs.status[i], withObs.headers[i], withObs.bodies[i])
				}
			}
		})
	}
}

// --- V5: the hand-off is bounded and never blocks the serve -----------------------------

func TestServedObserver_AStuckObserverNeverBlocksAServeAndTheQueueIsBounded(t *testing.T) {
	tg := s1265Targets[0]
	e := s1265Setup(t, tg)
	rec := &servedRecorder{block: make(chan struct{})}
	mustSetServed(t, rec.fn)
	t.Cleanup(func() { SetServedObjectsObserver(nil) })
	released := false
	release := func() {
		if !released {
			released = true
			close(rec.block)
		}
	}
	t.Cleanup(release)
	e.onResolve = recordsObject
	ctx := h1ReqCtx(h1User)
	e.serve(ctx, nil) // cold; the worker takes it and blocks
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < servedQueueCap+50; i++ { // more than the queue holds
			e.serve(ctx, nil)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("serves blocked behind a stuck observer")
	}
	st := servedObserver.Load()
	if d := st.dropped.Load(); d == 0 {
		t.Fatalf("%d serves behind a stuck observer, none dropped: the queue is not bounded at %d", servedQueueCap+50, servedQueueCap)
	}
	if n := len(st.queue); n > servedQueueCap {
		t.Fatalf("the queue holds %d, over its bound %d", n, servedQueueCap)
	}
	release()
	// the observer works again once released: a sentinel reaches it
	for deadline := time.Now().Add(10 * time.Second); len(st.queue) > 0; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the released observer did not drain its queue within 10s")
		}
	}
	rec.settle(t)
}

// A panicking observer is recovered: the serve and the worker survive.
func TestServedObserver_APanickingObserverKillsNeitherTheServeNorTheWorker(t *testing.T) {
	e := s1265Setup(t, s1265Targets[0])
	var mu sync.Mutex
	calls := 0
	mustSetServed(t, func(objs []cache.DepKey) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			panic("observer bug")
		}
	})
	t.Cleanup(func() { SetServedObjectsObserver(nil) })
	e.onResolve = recordsObject
	ctx := h1ReqCtx(h1User)
	if r := e.serve(ctx, nil); r.Code != http.StatusOK {
		t.Fatalf("the serve with a panicking observer answered %d", r.Code)
	}
	e.serve(ctx, nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := calls
		mu.Unlock()
		if n >= 2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the worker did not survive the panic: %d calls", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
