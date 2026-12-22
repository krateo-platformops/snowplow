package api

// content_outlives_type_1921_test.go — a shared copy of a type's object or list is not
// read any more once the type is taken away (its CRD deleted, its version dropped).
//
// The cell stays in the store and is marked, but its refresh is answered from the type's
// informer, which is gone. Until that refresh has given up, the cell looked like any other
// cell that waits for its refresh, and every reader took it.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1921_ACellThatOutlivedItsTypeIsNotRead(t *testing.T) {
	other := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	readers := map[string]func(context.Context) context.Context{
		"a visitor":       func(ctx context.Context) context.Context { return ctx },
		"background work": cache.WithBackgroundResolve,
		"a refresh of a page": func(ctx context.Context) context.Context {
			return cache.WithRefreshTriggerGVR(cache.WithBackgroundResolve(ctx), other)
		},
	}
	object := q618NSPath(q618Namespaces[0]) + "/" + q618Namespaces[0] + "-w1"
	for what, path := range map[string]string{"an object": object, "a list": q618ClusterPath} {
		for who, as := range readers {
			t.Run(what+"/"+who, func(t *testing.T) {
				rw := newQ618Watcher(t)
				store := cache.ResolvedCache()
				read := func() bool {
					_, served, ok, _, err := apistageContentServe(as(q618Ctx()), store, buildCall(http.MethodGet, path), false)
					if err != nil {
						t.Fatalf("the read failed: %v", err)
					}
					return served && ok
				}
				ns, name := "", ""
				if path == object {
					ns, name = q618Namespaces[0], q618Namespaces[0]+"-w1"
				}
				key := cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, ns, name))
				if !read() {
					t.Fatal("SETUP: the informer must answer")
				}
				if _, stored := store.GetNoTouch(key); !stored {
					t.Fatal("SETUP: the answer must be stored")
				}
				if cache.ContentOutlivedType(store, key, f1WidgetsGVR) || !read() {
					t.Fatal("a cell of a type that is there must be read")
				}

				// As triggerCRDDelete and retireUnservedVersion do it.
				rw.RemoveResourceType(f1WidgetsGVR)
				cache.Deps().OnResourceTypeRemoved(f1WidgetsGVR)
				if _, stored := store.GetNoTouch(key); !stored {
					t.Fatal("SETUP: the cell must still be there, or the arm shows nothing")
				}
				if _, _, stale := cache.KnownStale(key); stale {
					t.Fatal("SETUP: no refresh has failed yet, so the cell must not be known-stale")
				}
				if read() {
					t.Fatal("RED #1921: the type is gone, and the reader got its old copy")
				}

				// The type is back: that read registered it again.
				_, listed := rw.EnsureResourceType(f1WidgetsGVR)
				select {
				case <-listed:
				case <-time.After(20 * time.Second):
					t.Fatal("SETUP: the type's new informer did not list")
				}
				if !read() {
					t.Fatal("the type is back and its informer does not answer")
				}
				if cache.ContentOutlivedType(store, key, f1WidgetsGVR) {
					t.Error("the cell was filled after the type came back and still counts as old")
				}
			})
		}
	}
}
