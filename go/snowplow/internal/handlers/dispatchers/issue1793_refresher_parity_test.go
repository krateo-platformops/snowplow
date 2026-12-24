package dispatchers

// issue1793_refresher_parity_test.go — #1793 review finding: the refresher must
// resolve with the REQUEST part of the key extras only (ResolvedKeyInputs.
// RequestExtras), so a refresh renders the body a dispatcher request renders.
// Before, it passed the whole key-extras map (inline maps, injected identity,
// the inline-parent marker) as request extras: same key, different body.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

type parityResult struct {
	dispatcher, refresher any // status.widgetData.title
	strippedByRefresh     map[string]uint64
}

// k1793ParityRun serves the widget through the real dispatcher with the given
// request extras, then re-resolves the stored cell's inputs through the real
// refresher resolve (resolveWidgetForRefresh) and returns both titles.
func k1793ParityRun(t *testing.T, e *k1793Env, spec map[string]any, query string, ann ...map[string]string) parityResult {
	t.Helper()
	cr := h1WidgetUnstructured(spec)
	for _, a := range ann {
		cr.SetAnnotations(a)
	}
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	defer r1()
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer r2()

	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.srvURL}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call"+query, nil).WithContext(e.ctx()))
	if rec.Code != 200 {
		t.Fatalf("/call%s: %d %s", query, rec.Code, psTrunc(rec.Body.String(), 300))
	}
	var disp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &disp); err != nil {
		t.Fatalf("dispatcher body: %v", err)
	}

	// The stored cell's inputs (what the refresher is handed).
	var reqExtras map[string]any
	if query != "" {
		reqExtras = parseExtrasQuery(t, query)
	}
	key, hnd, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, reqExtras))
	ent, ok := hnd.Get(key)
	if !ok || ent.Inputs == nil {
		t.Fatalf("PRECONDITION: the dispatcher must have stored a cell with inputs (stored=%v)", ok)
	}

	before := widgets.RequestExtrasStrippedSnapshot()
	rctx := cache.WithInternalRESTConfig(e.ctx(), &rest.Config{Host: e.srvURL})
	out, err := resolveWidgetForRefresh(rctx, objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}, *ent.Inputs, psAuthnNS)
	if err != nil {
		t.Fatalf("refresher resolve: %v", err)
	}
	after := widgets.RequestExtrasStrippedSnapshot()
	var ref map[string]any
	if err := json.Unmarshal(out, &ref); err != nil {
		t.Fatalf("refresher body: %v", err)
	}
	moved := map[string]uint64{}
	for k, v := range after {
		if v != before[k] {
			moved[k] = v - before[k]
		}
	}
	title := func(m map[string]any) any {
		v, _, _ := unstructured.NestedFieldNoCopy(m, "status", "widgetData", "title")
		return v
	}
	return parityResult{dispatcher: title(disp), refresher: title(ref), strippedByRefresh: moved}
}

func parseExtrasQuery(t *testing.T, q string) map[string]any {
	t.Helper()
	req := httptest.NewRequest("GET", "/call"+q, nil)
	var m map[string]any
	if err := json.Unmarshal([]byte(req.URL.Query().Get("extras")), &m); err != nil {
		t.Fatalf("extras query: %v", err)
	}
	return m
}

func inlineXSpec(declared ...string) map[string]any {
	spec := titleSpec(`${ .x // "none" }`, declared...)
	spec["resourcesRefsTemplateExtras"] = map[string]any{"x": "inline-value"}
	return spec
}

// The review's probe: a name declared in keyExtras that ALSO exists inline. The
// dispatcher shows the widget only the request value (none here); the refresher
// used to show it the inline value (it is in the key extras). RED before the
// fix: dispatcher "none", refresher "inline-value".
func TestRefresherVsDispatcher_DeclaredInlineKey(t *testing.T) {
	e := k1793Setup(t)
	r := k1793ParityRun(t, e, inlineXSpec("x"), "")
	if r.dispatcher != "none" || r.refresher != r.dispatcher {
		t.Fatalf("dispatcher %v, refresher %v: a refresh must render the dispatcher's body", r.dispatcher, r.refresher)
	}
}

// username declared in keyExtras on an inline-embedding parent: the key folds the
// inline-parent identity marker, and the refresher used to hand it to the widget
// as a request extra. Both paths must render the same body.
func TestRefresherVsDispatcher_UsernameInKeyExtrasOnInlineParent(t *testing.T) {
	e := k1793Setup(t)
	// UserConfig rewrites the server URL unless test mode is on; the inline ref's
	// discovery must reach the fake so the ref resolves and the cell is stored.
	prevTM := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prevTM) })
	spec := titleSpec(`${ .username // "none" }`, "username")
	spec["resourcesRefs"] = map[string]any{"items": []any{map[string]any{
		"id": "child", "apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
		"resource": h1WidgetGVR.Resource, "namespace": h1NS, "name": "child", "verb": "GET", "inline": true,
	}}}
	if !hasInlineGETRef(h1WidgetUnstructured(spec).Object) {
		t.Fatal("fixture does not build an inline-embedding parent")
	}
	// The first dispatch warms the plurals store (its discovery is an external
	// touch that declines the Put); the second finds no external touch and stores.
	k1793Warm(t, e, spec)
	r := k1793ParityRun(t, e, spec, "")
	if r.dispatcher != "none" || r.refresher != r.dispatcher {
		t.Fatalf("dispatcher %v, refresher %v", r.dispatcher, r.refresher)
	}
}

// Dispatcher and refresher render the same body for each request shape.
func TestRefresherVsDispatcher_ByteParityOverRequestShapes(t *testing.T) {
	shapes := []struct {
		name  string
		spec  map[string]any
		query string
	}{
		{"undeclared request x", titleSpec(`${ .x // "none" }`), extrasQuery(`{"x":"req"}`)},
		{"declared request x", titleSpec(`${ .x // "none" }`, "x"), extrasQuery(`{"x":"req"}`)},
		{"declared x, no request", titleSpec(`${ .x // "none" }`, "x"), ""},
		{"declared x, inline x, request x", inlineXSpec("x"), extrasQuery(`{"x":"req"}`)},
		{"declared x, inline x, no request", inlineXSpec("x"), ""},
		{"undeclared x, inline x, request x", inlineXSpec(), extrasQuery(`{"x":"req"}`)},
		{"declared x, request x and y", titleSpec(`${ (.x // "none") + "/" + (.y // "none") }`, "x"), extrasQuery(`{"x":"a","y":"b"}`)},
	}
	for _, s := range shapes {
		t.Run(s.name, func(t *testing.T) {
			e := k1793Setup(t)
			r := k1793ParityRun(t, e, s.spec, s.query)
			if !reflect.DeepEqual(r.dispatcher, r.refresher) {
				t.Fatalf("dispatcher %v != refresher %v", r.dispatcher, r.refresher)
			}
		})
	}
}

// A refresh passes an already-stripped request part, so the stripped counter
// counts customer requests only: one refresh leaves it unchanged.
func TestRefresh_DoesNotMoveTheStrippedCounter(t *testing.T) {
	e := k1793Setup(t)
	// The request carries undeclared y (and the key extras hold an undeclared inline x, which the old whole-map refresher would strip): the dispatcher strips y (counter moves),
	// the refresh must not.
	r := k1793ParityRun(t, e, inlineXSpec(), extrasQuery(`{"y":"b"}`))
	if len(r.strippedByRefresh) != 0 {
		t.Fatalf("a refresh moved the stripped counter: %v", r.strippedByRefresh)
	}
	if got := widgets.RequestExtrasStrippedSnapshot(); len(got) == 0 {
		t.Fatalf("PRECONDITION: the dispatcher request must have stripped y (counter did not move)")
	}
}
