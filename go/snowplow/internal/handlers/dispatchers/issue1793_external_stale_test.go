package dispatchers

// issue1793_external_stale_test.go — #1793, the #1796 reviewer's HIGH case: an
// external-TTL widget (krateo.io/external-cache-ttl-seconds) whose resolve makes
// a third-party external touch, a stale first pass that the dispatcher withdraws,
// and the re-run carrying an undeclared x. The re-run's Put stores the body into
// the cell every request of the key shares, so that body must never be x-shaped.

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func TestWidgetLookup_ExternalTTL_StaleRerunWithUndeclaredX_NeverStoresAnXShapedBody(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	cr := h1WidgetUnstructured(spec)
	cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "300"})

	var calls, withSink atomic.Int64
	// The probe's shape: the real widgets.Resolve, preceded by a third-party
	// external touch on every pass and a stale note on the FIRST pass only (the
	// pass the dispatcher withdraws and re-runs).
	restoreResolve := setWidgetsResolveForTest(func(ctx context.Context, opts widgets.ResolveOptions) (*widgets.Widget, error) {
		cache.ExternalTouchedSinkFromContext(ctx).BumpThirdParty()
		if calls.Add(1) == 1 {
			if s := cache.StaleServeSinkFromContext(ctx); s != nil {
				withSink.Add(1)
				s.Note("probe-content-key")
			}
		}
		return widgets.Resolve(ctx, opts)
	})
	defer restoreResolve()
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	defer r1()
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer r2()

	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.srvURL}}
	serve := func(q string) string {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/call"+q, nil).WithContext(e.ctx()))
		if rec.Code != 200 {
			t.Fatalf("/call%s: %d %s", q, rec.Code, psTrunc(rec.Body.String(), 300))
		}
		return rec.Body.String()
	}
	body := serve(extrasQuery(`{"x":"` + k1793Value + `"}`))
	if strings.Contains(body, k1793Value) {
		t.Fatalf("the served body is x-shaped: %s", psTrunc(body, 300))
	}
	if calls.Load() < 1 {
		t.Fatalf("PRECONDITION: the resolve seam never ran")
	}
	key, hnd, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, nil))
	ent, ok := hnd.Get(key)
	if !ok {
		t.Fatalf("PRECONDITION: the re-run's external-TTL Put must have stored a cell (otherwise nothing is asserted)")
	}
	if bytes.Contains(ent.RawJSON, []byte(k1793Value)) {
		t.Fatalf("#1793: the shared cell holds an x-shaped body: %s", psTrunc(string(ent.RawJSON), 300))
	}
	t.Logf("resolve passes=%d, passes carrying a stale sink=%d", calls.Load(), withSink.Load())
	if got := serve(""); strings.Contains(got, k1793Value) {
		t.Fatalf("a later request was served an x-shaped body: %s", psTrunc(got, 300))
	}
}
