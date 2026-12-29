package api

// gone_type_fill_test.go: the real fill and the real refresh of a shared copy, when its type
// is taken away (cache/gone_type.go). The CRD events are in the cache package's tests.

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

var copiesGoneType = []struct {
	what, path, ns, name string
	events               bool // the list follows events
}{
	{"an object", q618NSPath(q618Namespaces[0]) + "/" + q618Namespaces[0] + "-w1", q618Namespaces[0], q618Namespaces[0] + "-w1", false},
	{"a plain list", q618ClusterPath, "", "", false},
	{"a list that follows events", q618ClusterPath, "", "", true},
}

// The fill has read the informer, and then the type is taken away: the reader gets what was
// read, and nothing is stored. Once the type is back its copy is stored as always.
func TestGoneTypeFill_AFillThatEndsAfterTheRemovalStoresNothing(t *testing.T) {
	for _, c := range copiesGoneType {
		t.Run(c.what, func(t *testing.T) {
			t.Cleanup(cache.SetListCellAnchoringForTest(c.events))
			rw := newQ618Watcher(t)
			store := cache.ResolvedCache()
			key := cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, c.ns, c.name))
			var away atomic.Bool
			orig := dispatchViaInformerFn
			t.Cleanup(func() { dispatchViaInformerFn = orig })
			dispatchViaInformerFn = func(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, context.Context) {
				raw, ok, fctx := orig(ctx, call)
				if away.CompareAndSwap(true, false) {
					takeAway1921(rw, f1WidgetsGVR)
				}
				return raw, ok, fctx
			}
			read := func() bool {
				t.Helper()
				_, served, ok, _, err := apistageContentServe(q618Ctx(), store, buildCall(http.MethodGet, c.path), false)
				if err != nil {
					t.Fatalf("the read failed: %v", err)
				}
				return served && ok
			}
			away.Store(true)
			if !read() || away.Load() {
				t.Fatal("SETUP: the informer must answer, and the type go right after")
			}
			if _, stored := store.GetNoTouch(key); stored {
				t.Error("RED: the fill stored a copy of a type that is gone")
			}

			_, listed := rw.EnsureResourceType(f1WidgetsGVR) // the type is back
			select {
			case <-listed:
			case <-time.After(20 * time.Second):
				t.Fatal("SETUP: the type's new informer did not list")
			}
			if !read() {
				t.Fatal("the type is back and its informer does not answer")
			}
			if e, stored := store.GetNoTouch(key); !stored || (e.ListCell() != nil) != c.events {
				t.Errorf("RED: the type is back and its copy is not stored as before (stored %v)", stored)
			}
		})
	}
}

// The refresher takes the copy out of the store without trying to refresh it.
func TestGoneTypeFill_TheRefresherTakesTheCopyOut(t *testing.T) {
	for _, c := range copiesGoneType {
		t.Run(c.what, func(t *testing.T) {
			t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", "1")
			t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", "2")
			t.Cleanup(cache.SetRefresherRateFloorForTest("0"))
			t.Cleanup(cache.SetListCellAnchoringForTest(c.events))
			rw := newQ618Watcher(t)
			store := cache.ResolvedCache()
			key := cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, c.ns, c.name))
			if _, served, ok, _, err := apistageContentServe(q618Ctx(), store, buildCall(http.MethodGet, c.path), false); err != nil || !served || !ok {
				t.Fatalf("SETUP: the informer must answer (%v)", err)
			}
			if _, stored := store.GetNoTouch(key); !stored {
				t.Fatal("SETUP: the copy must be stored")
			}
			cache.ResetRefresherForTest()
			var failed atomic.Int64
			cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
				_, err := RefreshContentEntry(ctx, in)
				if err != nil {
					failed.Add(1)
				}
				return err
			})
			ctx, cancel := context.WithCancel(context.Background())
			cache.StartRefresher(ctx)
			t.Cleanup(func() { cancel(); cache.ResetRefresherForTest() })

			takeAway1921(rw, f1WidgetsGVR)
			if !fill710WaitFor(20*time.Second, func() bool { _, stored := store.GetNoTouch(key); return !stored }) {
				t.Error("RED: the type is gone and its copy stays in the store")
			}
			if n := failed.Load(); n != 0 {
				t.Errorf("RED: %d failed tries, want none", n)
			}
		})
	}
}
