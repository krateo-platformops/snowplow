package dispatchers

// issue1793_inline_nested_test.go — #1793: inline children and nested
// resolve:true widgets see only the declared request extras.

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/client-go/rest"
)

// An inline child is handed the PARENT's already-stripped extras, never the raw
// request extras: the parent cell is keyed without an undeclared x, so a child
// that saw x would embed an x-shaped body into it. The child is a RESTAction with
// one api stage served by a fake endpoint (so its dict IS built, which a stage-less
// RESTAction skips) and a filter echoing .x and .y. The parent declares y only;
// the request carries x (undeclared) and y (declared). The embedded child must
// show y and lack x. A widget-kind inline child cannot be tested behaviourally yet
// (#1795: the nested resolve matches resource "widgets"); #1794's ref extras are
// not on main: when it lands the merge is mergeRef(strippedParent, ref).
func TestWidgetLookup_InlineChild_GetsParentsStrippedExtras(t *testing.T) {
	const ns, childName = "krateo-system", "inner-restaction"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	inner := nestedInnerRESTAction(ns, childName)
	spec := inner.Object["spec"].(map[string]any)
	spec["filter"] = `{"resolved":true,"seenX":(.x // "none"),"seenY":(.y // "none")}`
	spec["api"] = []any{map[string]any{"name": "d", "path": "/data", "verb": "GET"}}
	newNestedCallWatcherWithInner(t, ns, childName, inner, nestedCallRoleBinding(ns, "u1"))

	parent := h1WidgetUnstructured(titleSpec(`${ "constant" }`, "y"))
	req := map[string]any{"x": k1793Value, "y": "declared-y"}
	stripped, _ := widgets.StripRequestExtras(parent.Object, req)

	ctx := inlineTestCtx(t, "u1", "parent-L1-key")
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srv.URL})
	ctx = cache.WithInternalRESTConfig(xcontext.BuildContext(ctx, xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "tok"})), &rest.Config{Host: srv.URL})
	res := parentWithInlineRef(ns, childName, true, true)
	if n := embedInlineChildren(ctx, slog.Default(), res, -1, -1, stripped); n != 1 {
		t.Fatalf("embedded %d children, want 1", n)
	}
	b, _ := json.Marshal(firstItem(t, res)["rendered"])
	got := string(b)
	if strings.Contains(got, k1793Value) || !strings.Contains(got, `"seenX":"none"`) {
		t.Fatalf("the inline child saw the undeclared x: %s", psTrunc(got, 1200))
	}
	if !strings.Contains(got, `"seenY":"declared-y"`) {
		t.Fatalf("the inline child must see the declared y (else the arm proves nothing): %s", psTrunc(got, 1200))
	}
	// Control: the raw request extras would have shown x to the child.
	ctx2 := cache.WithL1KeyContext(ctx, "parent-L1-key-raw")
	res2 := parentWithInlineRef(ns, childName, true, true)
	if n := embedInlineChildren(ctx2, slog.Default(), res2, -1, -1, req); n != 1 {
		t.Fatalf("control embedded %d children, want 1", n)
	}
	b2, _ := json.Marshal(firstItem(t, res2)["rendered"])
	if !strings.Contains(string(b2), k1793Value) {
		t.Skipf("control: raw extras did not reach the child (a shared child cell?): %s", psTrunc(string(b2), 600))
	}
	// Wiring: the dispatcher hands embedInlineChildren the stripped extras.
	src, err := os.ReadFile("widgets.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "inlineExtras, _ := widgets.StripRequestExtras(") ||
		!strings.Contains(string(src), "embedInlineChildren(ctx, log, res, perPage, page, inlineExtras)") {
		t.Fatal("widgets.go must pass the parent's stripped extras (inlineExtras) to embedInlineChildren")
	}
}

// A nested resolve:true to a widget runs widgets.Resolve with the caller's
// extras (nested_call.go widgets arm; the same call, made directly): the strip
// inside Resolve means the nested widget sees only what ITS OWN keyExtras declares.
func TestWidgetLookup_NestedResolveWidget_StripsAgainstItsOwnDeclaration(t *testing.T) {
	e := k1793Setup(t)
	run := func(spec map[string]any) string {
		res, err := widgets.Resolve(e.ctx(), widgets.ResolveOptions{
			In: h1WidgetUnstructured(spec), PerPage: -1, Page: -1,
			RC:      &rest.Config{Host: e.srvURL},
			AuthnNS: psAuthnNS,
			Extras:  map[string]any{"x": k1793Value},
		})
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		b, _ := json.Marshal(res.Object["status"])
		return string(b)
	}
	if got := run(titleSpec(`${ .x // "none" }`)); strings.Contains(got, k1793Value) {
		t.Fatalf("nested widget (x undeclared) saw x: %s", psTrunc(got, 300))
	}
	if got := run(titleSpec(`${ .x // "none" }`, "x")); !strings.Contains(got, k1793Value) {
		t.Fatalf("nested widget (x declared) must see x: %s", psTrunc(got, 300))
	}
}
