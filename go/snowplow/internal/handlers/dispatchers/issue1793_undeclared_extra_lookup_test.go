package dispatchers

// issue1793_undeclared_extra_lookup_test.go — #1793: the READ side of the F6
// quarantine. A widget whose widgetDataTemplate reads `.x` WITHOUT declaring x
// in spec.keyExtras: x drops from the lookup key (effectiveKeyExtras), so a
// request carrying x derives the SAME key as a request carrying none. The Put is
// guarded (requestExtrasFullyDeclared); the lookup is not. Does request 2 get
// request 1's cached body (which ignores x)?
//
// Drives the REAL widgetsHandler.ServeHTTP and the REAL widgets.Resolve (only
// the object fetch and the coarse RBAC verdict are seamed, as in
// servehttp_orchestration_test.go; discovery + CRD come from a local fake).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	crdschema "github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// k1793Ctx is the requester as the auth middleware leaves one: identity plus the
// user's own endpoint (the resourcesRefs step reads it).
func k1793Ctx(srvURL string) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srvURL, Token: "tok"}))
}

func k1793Serve(t *testing.T, srvURL, query string, declared bool) string {
	t.Helper()
	spec := map[string]any{
		"widgetData": map[string]any{},
		"widgetDataTemplate": []any{
			map[string]any{"forPath": "title", "expression": "${ .x // \"none\" }"},
		},
	}
	if declared { // control arm only; the #1793 arm leaves x undeclared
		spec["keyExtras"] = []any{"x"}
	}
	cr := h1WidgetUnstructured(spec)
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer func() { r2(); r1() }()
	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: srvURL}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call"+query, nil).WithContext(k1793Ctx(srvURL)))
	if rec.Code != 200 {
		t.Fatalf("widgets /call%s: %d %s", query, rec.Code, psTrunc(rec.Body.String(), 300))
	}
	return rec.Body.String()
}

// k1793Run serves request 1 (no extras) then request 2 (?extras={"x":"one"}) for
// one widget through the real handler and returns both served bodies.
func k1793Run(t *testing.T, declared bool) (body1, body2 string) {
	t.Helper()
	h1BuildWatcher(t)
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	crdschema.InvalidateCRDSchemaMemo()
	t.Cleanup(crdschema.InvalidateCRDSchemaMemo)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !h643ServeDiscovery(rw, r.URL.Path) {
			rw.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	body1 = k1793Serve(t, srv.URL, "", declared)
	t.Logf("request 1 (no extras) body: %s", psTrunc(body1, 600))
	if n := len(cache.ResolvedCache().KeysForTest()); n == 0 {
		t.Fatalf("PRECONDITION: request 1 must store a cell (keys=%d)", n)
	}
	body2 = k1793Serve(t, srv.URL, "?extras="+url.QueryEscape(`{"x":"one"}`), declared)
	t.Logf("request 2 (extras x=one) body: %s", psTrunc(body2, 600))
	return body1, body2
}

// TestWidgetLookup_UndeclaredExtraReadByTemplate_ServedFreshResolve is the
// CORRECT behaviour for #1793: request 2 (x=one) must not be served a body that
// ignores x.
func TestWidgetLookup_UndeclaredExtraReadByTemplate_ServedFreshResolve(t *testing.T) {
	t.Skip("#1793: confirmed, fix pending")
	body1, body2 := k1793Run(t, false)
	if body2 == body1 {
		t.Errorf("#1793 CONFIRMED: request 2 carrying x was served request 1's cached body byte-for-byte")
	}
	if !strings.Contains(body2, `"title":"one"`) {
		t.Errorf("#1793: request 2's body does not reflect x=one (a fresh resolve would echo it)")
	}
}

// TestWidgetLookup_DeclaredExtraReadByTemplate_ServedFreshResolve is the control:
// the same widget with keyExtras:[x] partitions the key, so request 2 is a miss
// and a fresh resolve echoes x. It proves the harness CAN serve the fresh body
// (the assertion above is not unsatisfiable).
func TestWidgetLookup_DeclaredExtraReadByTemplate_ServedFreshResolve(t *testing.T) {
	body1, body2 := k1793Run(t, true)
	if body2 == body1 || !strings.Contains(body2, `"title":"one"`) {
		t.Fatalf("control: a DECLARED extra must yield a fresh body echoing x")
	}
	if !strings.Contains(body1, `"title":"none"`) {
		t.Fatalf("control: request 1 must carry the no-extras body")
	}
}
