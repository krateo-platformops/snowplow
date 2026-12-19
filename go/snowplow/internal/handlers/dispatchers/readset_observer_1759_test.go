// readset_observer_1759_test.go — #1759: the read-set observer, driven through the REAL restactions
// and widgets ServeHTTP (the #1265 harness: only the H1 seams are swapped).
//
// THE ORACLE IS NOT THE INSTRUMENT. The edges a call read are recorded by the resolve seam itself
// (cache.Deps().Record / RecordList under the key in its ctx, as the real resolve does; the same
// recording under a real api.Resolve is proved in resolvers/restactions/api
// readset_sink_1759_test.go) or placed under a warmed cell's key before a hit; the observer's record
// is checked against those coordinates and against the status the response recorder saw.
//
//   - R1 a continueOnError stage whose informer misses: a 200 call, the miss's edge delivered;
//   - R2 a stage miss without continueOnError: a non-2xx call, the edge delivered with its status;
//   - R3 a list edge is delivered (name "*"), and an exact edge beside it;
//   - R4 a hit (fresh or stale cell) delivers its edges from the tracker;
//   - R5 the nil observer is a no-op: nothing wrapped, the response unchanged;
//   - R6 only what customerServe counts, and a refusal recorded nothing so it says nothing;
//   - R7 no identity: the payload's fields are exactly coordinates, a target and a status;
//   - R8 the hand-off is bounded, never blocks the serve, and survives a panicking observer.
package dispatchers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

type readCall1759 struct {
	call  ReadSetCall
	edges []cache.DepKey
}

type readSetRecorder struct {
	mu    sync.Mutex
	calls []readCall1759
	block chan struct{}
}

func (r *readSetRecorder) fn(call ReadSetCall, edges []cache.DepKey) {
	if r.block != nil {
		<-r.block
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, readCall1759{call: call, edges: append([]cache.DepKey(nil), edges...)})
}

var readSetSentinel1759 = cache.DepKey{GVR: gvr1735, Namespace: "sentinel-ns", Name: "sentinel-1759"}

func registerReadSetRecorder(t *testing.T) *readSetRecorder {
	t.Helper()
	r := &readSetRecorder{}
	if err := SetReadSetObserver(r.fn); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { SetReadSetObserver(nil) })
	return r
}

// settle returns what the observer was told so far: the queue is FIFO with one worker, so once the
// sentinel pushed behind it arrives everything before it has.
func (r *readSetRecorder) settle(t *testing.T) []readCall1759 {
	t.Helper()
	st := readSetObserver.Load()
	if st == nil {
		t.Fatal("setup: no read-set observer is registered")
	}
	st.notify(context.Background(), readSetNote{edges: []cache.DepKey{readSetSentinel1759}})
	deadline := time.Now().Add(10 * time.Second)
	for {
		r.mu.Lock()
		var out []readCall1759
		seen := false
		for _, c := range r.calls {
			if len(c.edges) == 1 && c.edges[0] == readSetSentinel1759 {
				seen = true
				continue
			}
			out = append(out, c)
		}
		if seen {
			r.calls = nil
		}
		r.mu.Unlock()
		if seen {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatal("the read-set worker did not reach the sentinel within 10s")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// readsRecorder is the resolve's reads: an exact edge for the object a stage read and a list edge.
func readsBoth(ctx context.Context) {
	key := cache.L1KeyFromContext(ctx)
	cache.Deps().Record(ctx, key, gvr1735, h1NS, obj1735)
	cache.Deps().RecordList(ctx, key, gvr1735, h1NS)
}

func edgeNames(edges []cache.DepKey) []string {
	var out []string
	for _, e := range edges {
		if e.GVR == gvr1735 && e.Namespace == h1NS {
			out = append(out, e.Name)
		}
	}
	sort.Strings(out)
	return out
}

func wantOneRead(t *testing.T, what string, tg s1265Target, calls []readCall1759, status int, names ...string) {
	t.Helper()
	if len(calls) != 1 {
		t.Fatalf("%s: the observer was called %d times, want once: %v", what, len(calls), calls)
	}
	c := calls[0]
	want := ReadSetCall{Group: tg.gvr.Group, Resource: tg.gvr.Resource, Namespace: h1NS, Name: tg.crName, Status: status}
	if c.call != want {
		t.Fatalf("%s: call = %+v, want %+v", what, c.call, want)
	}
	sort.Strings(names)
	if got := edgeNames(c.edges); !reflect.DeepEqual(got, names) {
		t.Fatalf("%s: edges %v, want names %v (all: %v)", what, got, names, c.edges)
	}
	for _, e := range c.edges {
		if e.GVR.Version == "" || e.GVR.Resource == "" {
			t.Fatalf("%s: an edge without a version or resource: %+v", what, e)
		}
	}
}

// R1/R2/R3: the miss, the failing call and the list edge.
func TestReadSetObserver_DeliversEveryRecordedEdgeAtAnyStatus(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name

		// A continueOnError stage whose informer misses records its edge before the dispatch and
		// the call still answers 200.
		t.Run(h+"/continueOnError_miss_200", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = func(ctx context.Context) {
				cache.Deps().Record(ctx, cache.L1KeyFromContext(ctx), gvr1735, h1NS, "missing-obj")
			}
			r := e.serve(h1ReqCtx(h1User), nil)
			if r.Code != http.StatusOK {
				t.Fatalf("setup: a swallowed stage miss must answer 200, got %d", r.Code)
			}
			wantOneRead(t, "continueOnError miss", tg, rec.settle(t), http.StatusOK, "missing-obj")
		})

		// A stage miss without continueOnError fails the resolve: the call is non-2xx, and its edge is
		// still delivered, with the status.
		t.Run(h+"/stage_miss_non2xx", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = func(ctx context.Context) {
				cache.Deps().Record(ctx, cache.L1KeyFromContext(ctx), gvr1735, h1NS, "missing-obj")
			}
			e.resolveErr = errors.New("a stage failed")
			r := e.serve(h1ReqCtx(h1User), nil)
			if r.Code < 400 {
				t.Fatalf("setup: a failed resolve must answer non-2xx, got %d", r.Code)
			}
			wantOneRead(t, "stage miss, no continueOnError", tg, rec.settle(t), r.Code, "missing-obj")
		})

		// The list edge (name "*") is delivered, beside the exact one: the served observer drops it.
		t.Run(h+"/list_edge", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = readsBoth
			e.serve(h1ReqCtx(h1User), nil)
			wantOneRead(t, "list + exact", tg, rec.settle(t), http.StatusOK, "*", obj1735)
		})

		// A Put gate declined the cell and a concurrent release stripped the tracker: the resolve's
		// own record still reaches the observer.
		t.Run(h+"/declined_and_stripped", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.requesterDialled.Store(true)
			e.onResolve = func(ctx context.Context) {
				readsBoth(ctx)
				cache.Deps().RemoveL1Key(cache.L1KeyFromContext(ctx))
			}
			e.serve(h1ReqCtx(h1User), nil)
			wantOneRead(t, "declined and stripped", tg, rec.settle(t), http.StatusOK, "*", obj1735)
		})

		// The same edge read twice is told once.
		t.Run(h+"/duplicates_collapse", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = func(ctx context.Context) { readsBoth(ctx); readsBoth(ctx) }
			e.serve(h1ReqCtx(h1User), nil)
			wantOneRead(t, "duplicates", tg, rec.settle(t), http.StatusOK, "*", obj1735)
		})
	}
}

// R4: a hit's edges come from the tracker.
func TestReadSetObserver_AHitDeliversItsEdgesFromTheTracker(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		t.Run(h+"/fresh_hit", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			r := e.serve(ctx, nil)
			s1265Header(t, "a hit", r, "fresh")
			e.wantResolves(t, "a hit", 0)
			wantOneRead(t, "fresh hit", tg, rec.settle(t), http.StatusOK, "*", obj1735)
		})
		t.Run(h+"/stale_hit", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			ctx := h1ReqCtx(h1User)
			e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n"), StaleDerived: true})
			r := e.serve(ctx, nil)
			s1265Header(t, "a stale hit", r, "stale")
			wantOneRead(t, "stale hit", tg, rec.settle(t), http.StatusOK, "*", obj1735)
		})
	}
}

// R5: the nil observer.
func TestReadSetObserver_NilObserverChangesNothing(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		t.Run(h, func(t *testing.T) {
			if readSetObserver.Load() != nil {
				t.Fatal("setup: an observer is registered")
			}
			// Nothing is wrapped: the handler writes through the very writer it was given.
			rw := httptest.NewRecorder()
			req := httptest.NewRequest("GET", "/call", nil).WithContext(h1ReqCtx(h1User))
			s, _ := beginCustomerServe(rw, req, serveHandlerRestactions)
			if got := s.observeStatus(rw); got != http.ResponseWriter(rw) {
				t.Fatalf("a nil observer wrapped the writer: %T", got)
			}

			run := func(register bool) (int, string, http.Header, map[string]uint64) {
				e := s1265Setup(t, tg)
				if register {
					registerReadSetRecorder(t)
				}
				e.onResolve = readsBoth
				before := s1265Snap(t)
				r := e.serve(h1ReqCtx(h1User), nil)
				after := s1265Snap(t)
				delta := map[string]uint64{}
				for k, v := range after {
					if d := v - before[k]; d != 0 {
						delta[k] = d
					}
				}
				return r.Code, r.Body.String(), r.Header().Clone(), delta
			}
			c0, b0, h0, d0 := run(false)
			SetReadSetObserver(nil)
			c1, b1, h1, d1 := run(true)
			if c0 != c1 || b0 != b1 || !reflect.DeepEqual(h0, h1) || !reflect.DeepEqual(d0, d1) {
				t.Fatalf("registering an observer changed the response or the counters:\n nil: %d %q %v %v\n set: %d %q %v %v", c0, b0, h0, d0, c1, b1, h1, d1)
			}
		})
	}
}

// R6: the population is customerServe's; a refusal recorded nothing.
func TestReadSetObserver_OnlyTopLevelCustomerCallsAndRefusalsSayNothing(t *testing.T) {
	arms := []struct {
		name string
		ctx  func() context.Context
		edit func(*http.Request)
	}{
		{"background_hop", nil, func(r *http.Request) { r.Header.Set(cache.BackgroundHeader, "1") }},
		{"customer_nested_self_loopback", nil, func(r *http.Request) { r.Header.Set(cache.NestedDepthHeader, "1") }},
		{"export_redispatch", func() context.Context { return cache.WithExportRead(h1ReqCtx(h1User)) }, nil},
		{"stale_rerun_pass", func() context.Context { return cache.WithStaleServeDisabled(h1ReqCtx(h1User)) }, nil},
		{"dry_run", func() context.Context { return cache.WithInert(h1ReqCtx(h1User)) }, nil},
	}
	for _, tg := range s1265Targets {
		h := tg.name
		for _, a := range arms {
			t.Run(h+"/"+a.name, func(t *testing.T) {
				e := s1265Setup(t, tg)
				rec := registerReadSetRecorder(t)
				e.onResolve = readsBoth
				ctx := h1ReqCtx(h1User)
				if a.ctx != nil {
					ctx = a.ctx()
				}
				e.serve(ctx, a.edit)
				if calls := rec.settle(t); len(calls) != 0 {
					t.Fatalf("a %s call notified the observer: %v", a.name, calls)
				}
			})
		}
		// An RBAC denial returns before any resolve exists: no record, no notification.
		t.Run(h+"/rbac_denied_refusal", func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.allow.Store(false)
			e.onResolve = readsBoth
			r := e.serve(h1ReqCtx(h1User), nil)
			if r.Code != http.StatusForbidden {
				t.Fatalf("setup: want 403, got %d", r.Code)
			}
			e.wantResolves(t, "a denied call", 0)
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("a refused call notified the observer: %v", calls)
			}
		})
	}
}

// R7: nothing but coordinates, a target and a status passes.
func TestReadSetObserver_NoIdentityCrossesTheObserver(t *testing.T) {
	// The payload's shape is a closed list: a new field fails here, to be reviewed for identity.
	fields := func(v any) []string {
		var out []string
		ty := reflect.TypeOf(v)
		for i := 0; i < ty.NumField(); i++ {
			out = append(out, ty.Field(i).Name+":"+ty.Field(i).Type.String())
		}
		return out
	}
	if got, want := fields(ReadSetCall{}), []string{"Group:string", "Resource:string", "Namespace:string", "Name:string", "Status:int"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ReadSetCall fields %v, want %v", got, want)
	}
	if got, want := fields(cache.DepKey{}), []string{"GVR:schema.GroupVersionResource", "Namespace:string", "Name:string"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("cache.DepKey fields %v, want %v", got, want)
	}
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerReadSetRecorder(t)
			e.onResolve = readsBoth
			ctx := h1ReqCtx(h1User)
			key, _, _ := e.key(t, ctx)
			e.serve(ctx, nil)
			calls := rec.settle(t)
			if len(calls) != 1 {
				t.Fatalf("want one call, got %v", calls)
			}
			dump := fmt.Sprintf("%+v", calls)
			for _, secret := range []string{h1User, key} {
				if secret != "" && strings.Contains(dump, secret) {
					t.Fatalf("the payload carries %q: %s", secret, dump)
				}
			}
		})
	}
}

// R8: bounded, non-blocking, panic-proof.
func TestReadSetObserver_HandOffIsBoundedAndNeverBlocksTheServe(t *testing.T) {
	e := s1265Setup(t, s1265Targets[0])
	rec := &readSetRecorder{block: make(chan struct{})}
	if err := SetReadSetObserver(rec.fn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { SetReadSetObserver(nil) })
	e.onResolve = readsBoth
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < readSetQueueCap+50; i++ {
			e.serve(h1ReqCtx(h1User), func(r *http.Request) {}) // cold or hit alike; none may block
		}
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("a serve blocked behind a stuck read-set observer")
	}
	st := readSetObserver.Load()
	if st.dropped.Load() == 0 {
		t.Fatalf("%d calls behind a stuck observer, none dropped: the queue is not bounded", readSetQueueCap+50)
	}
	if n := len(st.queue); n > readSetQueueCap {
		t.Fatalf("the queue holds %d, over its bound %d", n, readSetQueueCap)
	}
	close(rec.block)
}

func TestReadSetObserver_APanickingObserverKillsNeitherWorkerNorServe(t *testing.T) {
	e := s1265Setup(t, s1265Targets[0])
	var mu sync.Mutex
	n := 0
	if err := SetReadSetObserver(func(ReadSetCall, []cache.DepKey) {
		mu.Lock()
		n++
		first := n == 1
		mu.Unlock()
		if first {
			panic("observer bug")
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { SetReadSetObserver(nil) })
	e.onResolve = readsBoth
	for i := 0; i < 2; i++ {
		if r := e.serve(h1ReqCtx(h1User), nil); r.Code != http.StatusOK {
			t.Fatalf("serve %d: %d", i, r.Code)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		got := n
		mu.Unlock()
		if got >= 2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the worker died with the panic: %d notifications reached the observer, want 2", got)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// The served observer is untouched: a non-2xx call still tells it nothing, a 2xx still gets exact edges only.
func TestReadSetObserver_ServedObserverKeepsItsPopulation(t *testing.T) {
	tg := s1265Targets[0]
	e := s1265Setup(t, tg)
	served := registerServedRecorder(t)
	reads := registerReadSetRecorder(t)
	e.onResolve = readsBoth
	e.resolveErr = errors.New("a stage failed")
	e.serve(h1ReqCtx(h1User), nil)
	if calls := served.settle(t); len(calls) != 0 {
		t.Fatalf("the served observer was told of a non-2xx call: %v", calls)
	}
	if calls := reads.settle(t); len(calls) != 1 {
		t.Fatalf("the read-set observer was not told of it: %v", calls)
	}
	e.resolveErr = nil
	e.serve(h1ReqCtx(h1User), nil)
	wantOneServeOf(t, "a 2xx call", served.settle(t))
	wantOneRead(t, "a 2xx call", tg, reads.settle(t), http.StatusOK, "*", obj1735)
}
