package api

// content_outlives_type_1921_test.go — #1921, closed by #1928's rule: a shared copy of a
// type's object or list is not read any more once the type is taken away (its CRD deleted,
// its version dropped).
//
// The copy stays in the store and is marked, but its refresh is answered from the type's
// informer, which is gone. Until that refresh had given up, the copy looked like any other
// that waits for its refresh, and every reader took it. Afterwards a customer was still
// shown it as a known-stale copy that is about to be replaced, which never happened.
//
// Whether a reader took the copy is told by the fills: whoever does not take it starts one.
//
// Mutations: do not ask whether the type changed (AcceptContentCopy) is caught in the cache
// package; show a known-stale copy of a type that is gone → the second test RED.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func fills1921() (n uint64) {
	for _, v := range ContentFillStatsSnapshot().Total {
		n += v
	}
	return n
}

// takeAway1921 does what triggerCRDDelete and retireUnservedVersion do.
func takeAway1921(rw *cache.ResourceWatcher, gvr schema.GroupVersionResource) {
	rw.RemoveResourceType(gvr)
	cache.Deps().OnResourceTypeRemoved(gvr)
}

func TestIssue1921_ACopyThatOutlivedItsTypeIsNotRead(t *testing.T) {
	other := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	readers := map[string]func(context.Context) context.Context{
		"a visitor":   func(ctx context.Context) context.Context { return ctx },
		"the prewarm": cache.WithBackgroundResolve,
		"a page's refresh for the type": func(ctx context.Context) context.Context {
			return cache.WithRefreshTriggerGVR(cache.WithBackgroundResolve(ctx), f1WidgetsGVR)
		},
		"a page's refresh for something else": func(ctx context.Context) context.Context {
			return cache.WithRefreshTriggerGVR(cache.WithBackgroundResolve(ctx), other)
		},
	}
	object := q618Namespaces[0] + "-w1"
	for _, c := range []struct {
		what, path, ns, name string
		events               bool // the list follows events
	}{
		{"an object", q618NSPath(q618Namespaces[0]) + "/" + object, q618Namespaces[0], object, false},
		{"a plain list", q618ClusterPath, "", "", false},
		{"a list that follows events", q618ClusterPath, "", "", true},
	} {
		for who, as := range readers {
			t.Run(c.what+"/"+who, func(t *testing.T) {
				t.Cleanup(cache.SetListCellAnchoringForTest(c.events))
				rw := newQ618Watcher(t)
				store := cache.ResolvedCache()
				read := func() (served bool, fills uint64) {
					t.Helper()
					n := fills1921()
					_, s, ok, _, err := apistageContentServe(as(q618Ctx()), store, buildCall(http.MethodGet, c.path), false)
					if err != nil {
						t.Fatalf("the read failed: %v", err)
					}
					return s && ok, fills1921() - n
				}
				key := cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, c.ns, c.name))
				cache.BumpCoordinateForTest(other, "elsewhere", "x") // the copy's age is then a real number
				if ok, _ := read(); !ok {
					t.Fatal("SETUP: the informer must answer")
				}
				if e, stored := store.GetNoTouch(key); !stored || (e.ListCell() != nil) != c.events {
					t.Fatalf("SETUP: the copy must be stored, following events: %v (stored %v)", c.events, stored)
				}
				if ok, n := read(); !ok || n != 0 {
					t.Fatalf("CONTROL: a copy of a type that is there must be read (served %v, %d fills)", ok, n)
				}

				takeAway1921(rw, f1WidgetsGVR)
				if _, stored := store.GetNoTouch(key); !stored {
					t.Fatal("SETUP: the copy must still be stored, or the arm shows nothing")
				}
				if _, _, stale := cache.KnownStale(key); stale {
					t.Fatal("SETUP: no refresh has failed yet, so the copy must not be known-stale")
				}
				if _, n := read(); n != 1 {
					t.Fatalf("RED #1921: the type is gone and the reader took its old copy (%d fills, want 1)", n)
				}

				_, listed := rw.EnsureResourceType(f1WidgetsGVR) // the type is back
				select {
				case <-listed:
				case <-time.After(20 * time.Second):
					t.Fatal("SETUP: the type's new informer did not list")
				}
				rw.WaitTypesWatchedForTest(t, f1WidgetsGVR) // #1787: its event ends every copy read before it
				if ok, _ := read(); !ok {
					t.Fatal("the type is back and its informer does not answer")
				}
				if ok, n := read(); !ok || n != 0 {
					t.Errorf("RED: a copy read after the type came back is not used (served %v, %d fills)", ok, n)
				}
			})
		}
	}
}

// Its refresh has given up, so the copy is known-stale, and the visitor's page can be
// corrected later (#710): such a visitor is shown an old copy at once. Not this one.
func TestIssue1921_AKnownStaleCopyOfAGoneTypeIsNotShown(t *testing.T) {
	f := newD2Fixture(t) // known-stale: its object changed and its refresh gave up
	dropped := func() int64 { return cache.RefresherStatsByStat()["dirty_ended_unfresh_dropped"] }
	before := dropped()
	takeAway1921(cache.Global(), r1FsaGVR)
	if !fill710WaitFor(30*time.Second, func() bool {
		_, _, stale := cache.KnownStale(f.contentKey)
		return stale && dropped() > before
	}) {
		t.Fatal("SETUP: the copy is not known-stale again after the type is gone")
	}
	if _, stored := f.store.GetNoTouch(f.contentKey); !stored {
		t.Fatal("SETUP: the copy must still be stored")
	}

	const page = "page-1921"
	ctx, sink := cache.WithStaleServeSink(cache.WithL1KeyContext(r1Ctx(), page), page, "restactions", "")
	n, shown := fills1921(), StaleServeStatsSnapshot().ServeTotal
	if _, _, _, _, err := apistageContentServe(ctx, f.store, fill710ListCall(), false); err != nil {
		t.Fatalf("the read failed: %v", err)
	}
	s := StaleServeStatsSnapshot()
	if sink.StaleDerived() || s.ServeTotal != shown || s.DebtOpen != 0 || fills1921() != n+1 {
		t.Errorf("RED #1921: the type is gone and the visitor was shown its old copy, to be replaced later (shown %d, open %d, %d fills)",
			s.ServeTotal-shown, s.DebtOpen, fills1921()-n)
	}
}
