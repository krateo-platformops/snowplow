package dispatchers

// issue1793_strip_undeclared_extras_test.go — #1793: a widget resolves with
// exactly the request extras its cache key folds in. An undeclared extra is
// dropped before the resolve, so a body is always a function of its key: a hit
// and a fresh resolve are indistinguishable, and no Put has to be declined.
//
// Every arm drives the REAL widgetsHandler.ServeHTTP and the REAL
// widgets.Resolve (only the object fetch and the coarse RBAC verdict are
// seamed, as in servehttp_orchestration_test.go; discovery + CRD come from a
// local fake).

import (
	"bytes"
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
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const k1793Value = "zz-extra-value-1793"

type k1793Env struct {
	t      *testing.T
	srvURL string
}

func k1793Setup(t *testing.T) *k1793Env {
	t.Helper()
	h1BuildWatcher(t)
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	crdschema.InvalidateCRDSchemaMemo()
	t.Cleanup(crdschema.InvalidateCRDSchemaMemo)
	widgets.ResetRequestExtrasStrippedForTest()
	t.Cleanup(widgets.ResetRequestExtrasStrippedForTest)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !h643ServeDiscovery(rw, r.URL.Path) {
			rw.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return &k1793Env{t: t, srvURL: srv.URL}
}

func (e *k1793Env) ctx() context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srvURL, Token: "tok"}))
}

// titleSpec is a widget whose title is the jq program; keyExtras only when
// declared.
func titleSpec(expr string, declared ...string) map[string]any {
	spec := map[string]any{
		"widgetData":         map[string]any{},
		"widgetDataTemplate": []any{map[string]any{"forPath": "title", "expression": expr}},
	}
	if len(declared) > 0 {
		ke := []any{}
		for _, d := range declared {
			ke = append(ke, d)
		}
		spec["keyExtras"] = ke
	}
	return spec
}

func extrasQuery(js string) string { return "?extras=" + url.QueryEscape(js) }

// serveCtx serves one request on ctx (the stale re-run passes a marked one).
func (e *k1793Env) serveCtx(ctx context.Context, spec map[string]any, query string) string {
	e.t.Helper()
	cr := h1WidgetUnstructured(spec)
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer func() { r2(); r1() }()
	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.srvURL}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call"+query, nil).WithContext(ctx))
	if rec.Code != 200 {
		e.t.Fatalf("widgets /call%s: %d %s", query, rec.Code, psTrunc(rec.Body.String(), 300))
	}
	return rec.Body.String()
}

func (e *k1793Env) serve(spec map[string]any, query string) string {
	return e.serveCtx(e.ctx(), spec, query)
}

// cellFor returns the stored per-user cell of the widget under the key a request
// with the given extras derives (the key is frozen: the same for any undeclared
// extra).
func (e *k1793Env) cellFor(spec map[string]any, reqExtras map[string]any) (body []byte, stored bool) {
	cr := h1WidgetUnstructured(spec)
	key, h, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, reqExtras))
	if h == nil || key == "" {
		e.t.Fatalf("PRECONDITION: a live handle and key")
	}
	ent, ok := h.Get(key)
	if !ok {
		return nil, false
	}
	return ent.RawJSON, true
}

// ---------------------------------------------------------------------------
// acceptance: the old #1793 falsifier, re-expressed
// ---------------------------------------------------------------------------

// Request 2 carries an undeclared x. It must be served a body equal to a fresh
// resolve WITHOUT x, whether it hits or misses, and a Put must happen.
func TestWidgetLookup_UndeclaredExtraReadByTemplate_ServedFreshResolve(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)

	// Cold start with x only: the body must not echo x, and the cell is stored
	// (the F6 decline is gone).
	body1 := e.serve(spec, extrasQuery(`{"x":"`+k1793Value+`"}`))
	if strings.Contains(body1, k1793Value) || !strings.Contains(body1, `"title":"none"`) {
		t.Fatalf("an undeclared x must not reach the template: %s", psTrunc(body1, 400))
	}
	cell, stored := e.cellFor(spec, nil)
	if !stored || bytes.Contains(cell, []byte(k1793Value)) {
		t.Fatalf("a Put must happen, and the cell must hold no x-shaped body (stored=%v)", stored)
	}
	// A request without x (a hit on that cell) and one with a different x all
	// equal a fresh resolve without x.
	for _, q := range []string{"", extrasQuery(`{"x":"other"}`)} {
		if got := e.serve(spec, q); got != body1 {
			t.Fatalf("request %q was not served the body of a fresh resolve without x:\n got  %s\n want %s", q, psTrunc(got, 400), psTrunc(body1, 400))
		}
	}
	if got := widgets.RequestExtrasStrippedSnapshot(); len(got) != 1 {
		t.Fatalf("the stripped counter must hold one widget kind, got %v", got)
	}
}

// Control: a DECLARED extra still reaches the widget and partitions the key.
func TestWidgetLookup_DeclaredExtra_StillReachesTheWidget(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`, "x")
	body1 := e.serve(spec, "")
	body2 := e.serve(spec, extrasQuery(`{"x":"one"}`))
	if !strings.Contains(body1, `"title":"none"`) || !strings.Contains(body2, `"title":"one"`) {
		t.Fatalf("a declared extra must reach the widget: %s / %s", psTrunc(body1, 300), psTrunc(body2, 300))
	}
	if n := len(widgets.RequestExtrasStrippedSnapshot()); n != 0 {
		t.Fatalf("nothing was stripped from a fully declared request: %v", widgets.RequestExtrasStrippedSnapshot())
	}
}

// ---------------------------------------------------------------------------
// the stale-serve re-run (the #1796 reviewer's HIGH finding)
// ---------------------------------------------------------------------------

// A stale-serve re-run resolves with the original request's extras and stores
// the body (it never reads a cell). The stored cell is shared by every request of
// the key, so it must never be x-shaped. The #1796 rule declined the lookup but
// the re-run's Put stored the x-shaped body regardless; with the strip the body
// the re-run stores cannot contain x.
func TestWidgetLookup_StaleServeRerun_NeverStoresAnXShapedBody(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	rerunCtx := cache.WithStaleServeDisabled(e.ctx())
	body := e.serveCtx(rerunCtx, spec, extrasQuery(`{"x":"`+k1793Value+`"}`))
	if strings.Contains(body, k1793Value) {
		t.Fatalf("the re-run's own body is x-shaped: %s", psTrunc(body, 400))
	}
	cell, stored := e.cellFor(spec, nil)
	if !stored {
		t.Fatalf("PRECONDITION: the re-run must have stored a cell")
	}
	if bytes.Contains(cell, []byte(k1793Value)) {
		t.Fatalf("#1793: the shared cell holds an x-shaped body: %s", psTrunc(string(cell), 400))
	}
	if got := e.serve(spec, ""); strings.Contains(got, k1793Value) {
		t.Fatalf("a later request was served an x-shaped body: %s", psTrunc(got, 400))
	}
}

// ---------------------------------------------------------------------------
// the seed is unchanged
// ---------------------------------------------------------------------------

// The boot / keepwarm seed carries no request extras: nothing is stripped, the
// counter does not move, and its key is the key of a request whose every extra
// was undeclared (the keys are frozen).
func TestWidgetLookup_Seed_UnchangedByTheStrip(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	cr := h1WidgetUnstructured(spec)
	if kept, n := widgets.StripRequestExtras(cr.Object, nil); kept != nil || n != 0 {
		t.Fatalf("a seed (nil extras) must pass through untouched, got %v %d", kept, n)
	}
	seedKey := effectiveKeyExtras(e.ctx(), cr.Object, nil)
	reqKey := effectiveKeyExtras(e.ctx(), cr.Object, map[string]any{"x": "one", "y": "two"})
	if len(seedKey) != 0 || len(reqKey) != 0 {
		t.Fatalf("the key folds no undeclared extra: seed %v request %v", seedKey, reqKey)
	}
	e.serve(spec, "")
	if n := len(widgets.RequestExtrasStrippedSnapshot()); n != 0 {
		t.Fatalf("a request without extras must not count a strip: %v", widgets.RequestExtrasStrippedSnapshot())
	}
}

// ---------------------------------------------------------------------------
// the invariant, at the key
// ---------------------------------------------------------------------------

// The request-extras part of the key input equals what Resolve sees, through the
// real effectiveKeyExtras (inline maps and identity injection are spec/JWT
// derived, not request extras).
func TestWidgetLookup_KeyRequestPart_EqualsResolveInput(t *testing.T) {
	e := k1793Setup(t)
	cases := []struct {
		declared []string
		req      map[string]any
	}{
		{nil, map[string]any{"a": 1, "b": 2}},
		{[]string{"a"}, map[string]any{"a": 1, "b": 2}},
		{[]string{"a", "b"}, map[string]any{"a": 1}},
		{[]string{"username"}, map[string]any{"username": "u", "tz": "UTC"}},
	}
	for i, c := range cases {
		cr := h1WidgetUnstructured(titleSpec(`${ "x" }`, c.declared...))
		key := effectiveKeyExtras(e.ctx(), cr.Object, c.req)
		kept, _ := widgets.StripRequestExtras(cr.Object, c.req)
		if len(key) != len(kept) {
			t.Fatalf("case %d: key part %v != resolve input %v", i, key, kept)
		}
		for k, v := range kept {
			if key[k] != v {
				t.Fatalf("case %d: key part %v != resolve input %v", i, key, kept)
			}
		}
	}
}
