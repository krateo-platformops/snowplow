package dispatchers

// issue1793_inline_nested_test.go — #1793: inline children and nested
// resolve:true widgets see only the declared request extras.

import (
	"encoding/json"
	"go/ast"
	"os"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/client-go/rest"
)

// An inline child is handed the PARENT's already-stripped extras, never the raw
// request extras: the parent cell is keyed without an undeclared x, so a child
// that saw x would embed an x-shaped body into it. A behavioural arm is not
// expressible on a fixture RESTAction: one with no api stages returns before its
// dict is built (api.ResolveWithFailure, len(Items)==0), so its filter never sees
// extras. So this is a call-site census; the strip semantics themselves are proven
// by the other arms. (#1794's ref extras are not on main: when it lands the merge
// is mergeRef(strippedParent, ref), never the raw request extras.)
func TestWidgetLookup_InlineChild_GetsParentsStrippedExtras(t *testing.T) {
	_, f := parseDispatchers1725(t, "widgets.go")
	calls := 0
	ast.Inspect(f, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok || callName1725(c) != "embedInlineChildren" {
			return true
		}
		calls++
		last, ok := c.Args[len(c.Args)-1].(*ast.Ident)
		if !ok || last.Name != "inlineExtras" {
			t.Errorf("embedInlineChildren must receive inlineExtras (the parent's stripped extras), got %v", c.Args[len(c.Args)-1])
		}
		return true
	})
	if calls != 1 {
		t.Fatalf("found %d embedInlineChildren call sites in widgets.go, want 1", calls)
	}
	src, err := os.ReadFile("widgets.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "inlineExtras, _ := widgets.StripRequestExtras(") {
		t.Fatal("inlineExtras must come from widgets.StripRequestExtras")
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
