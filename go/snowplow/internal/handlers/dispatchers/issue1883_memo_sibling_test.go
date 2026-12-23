//go:build unit

package dispatchers

// issue1883_memo_sibling_test.go — #1883: two widgets of one identity share a
// RESTAction whose list that identity may not make. The second is served from
// the per-pass resolve memo, so nothing it reads is read again: the producer's
// edges are replayed onto its key (#277). It must end with exactly what the
// producer has: no edge on the refused list, and the note that says so (so
// /debug/deps does not call it broken and the gauge counts it). The control is
// the same two widgets of an identity that may make the list: both have the edge.
//
// Mutations, each RED here: noteRefusedList records the edge; the memo without
// ReplayUnreadLists; the memo without the producer's edges (the control).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
)

func TestIssue1883_TheMemoSiblingDependsOnWhatTheProducerReads(t *testing.T) {
	for _, c := range []struct {
		user    string
		allowed bool
	}{{psBob, false}, {psAlice, true}} {
		t.Run(c.user, func(t *testing.T) {
			k423Env(t)
			a := psArm{name: "configmaps/group/watch", target: psConfigmapsGVR, watchShape: true}
			w1, w2 := n912Widget("w-one"), n912Widget("w-two")
			psBuildWatcher(t, a, append(k423WidgetExtras(a), runtime.Object(k423ListCR(a)), runtime.Object(w1), runtime.Object(w2))...)
			if _, ch := cache.Global().EnsureResourceType(h1RAGVR); ch != nil {
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatal("RA informer did not sync")
				}
			}
			srv := psFakeAPIServer(t, a, k423Counters())
			psSeedClientconfigs(t, srv.URL)
			orig := widgetsResolveFn
			t.Cleanup(func() { widgetsResolveFn = orig })
			widgetsResolveFn = func(ctx context.Context, opts widgets.ResolveOptions) (*widgets.Widget, error) {
				out, _ := widgets.Resolve(ctx, opts) // the fixture has no CRD schema: the body is not what is asserted
				if out == nil {
					out = &unstructured.Unstructured{Object: map[string]any{}}
				}
				return out, nil
			}

			memo := cache.NewSeedResolveMemo()
			ctx := cache.WithSeedResolveMemo(psUserCtx(a, c.user), memo)
			for _, w := range []*unstructured.Unstructured{w1, w2} {
				restore := setFetchObjectForTest(func(*http.Request) objects.Result {
					return objects.Result{GVR: h1WidgetGVR, Unstructured: w.DeepCopy()}
				})
				rec := httptest.NewRecorder()
				(&widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: srv.URL}}).ServeHTTP(rec,
					httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
				restore()
				if rec.Code != http.StatusOK {
					t.Fatalf("PRE: /call %s: %d %s", w.GetName(), rec.Code, psTrunc(rec.Body.String(), 200))
				}
			}
			if hits, misses := memo.Stats(); hits != 1 {
				t.Fatalf("PRE: the second widget was not served from the memo (hits=%d misses=%d)", hits, misses)
			}
			cells := map[string]string{}
			store := cache.ResolvedCache()
			for _, k := range store.KeysForTest() {
				if e, ok := store.GetNoTouch(k); ok && e != nil && e.Inputs != nil && e.Inputs.CacheEntryClass == "widgets" {
					cells[e.Inputs.Name] = k
				}
			}
			if len(cells) != 2 {
				t.Fatalf("PRE: stored widget cells %v, want both", cells)
			}
			for name, k := range cells {
				edge := false
				for _, d := range cache.Deps().EdgesUnder(k) {
					edge = edge || d.GVR == a.target
				}
				e, _ := store.GetNoTouch(k)
				wantNoted := 1
				if c.allowed {
					wantNoted = 0
				}
				if edge != c.allowed || e.UnreadLists() != wantNoted {
					t.Errorf("RED: %s: edge on the list=%v noted as not read=%d, want %v and %d", name, edge, e.UnreadLists(), c.allowed, wantNoted)
				}
			}
		})
	}
}
