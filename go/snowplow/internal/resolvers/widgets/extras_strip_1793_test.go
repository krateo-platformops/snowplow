package widgets

// extras_strip_1793_test.go — #1793: Resolve sees exactly the request extras the
// cache key folds in.

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// stripKept is StripRequestExtras without the count.
func stripKept(cr map[string]any, in map[string]any) map[string]any {
	kept, _ := StripRequestExtras(cr, in)
	return kept
}

// Property: for any request extras and any widget declaration, the request
// extras the resolve input carries (before the server-side identity injection)
// equal the request-extras part of the key input, key for key and value for
// value; the count is the number of names removed; the input is never mutated.
func TestStripRequestExtras_EqualsTheKeyInput_Property(t *testing.T) {
	rng := rand.New(rand.NewSource(1793))
	names := []string{"a", "b", "c", "username", "groups", "displayName", "tz", "projects", "name", "namespace"}
	pick := func() []string {
		var out []string
		for _, n := range names {
			if rng.Intn(3) == 0 {
				out = append(out, n)
			}
		}
		return out
	}
	for i := 0; i < 500; i++ {
		declared, idc := pick(), pick()
		req := map[string]any{}
		for _, n := range pick() {
			req[n] = fmt.Sprintf("v-%d-%s", i, n)
		}
		cr := a3CR(idc, declared)
		before := map[string]any{}
		for k, v := range req {
			before[k] = v
		}

		kept, n := StripRequestExtras(cr, req)
		want := FilterDeclaredKeyExtras(cr, req)
		if len(kept) == 0 && len(want) == 0 {
			// both empty (nil or {}): equal
		} else if !reflect.DeepEqual(kept, want) {
			t.Fatalf("case %d: resolve input %v != key input %v (declared %v, request %v)", i, kept, want, declared, req)
		}
		if n != len(req)-len(want) {
			t.Fatalf("case %d: stripped count %d, want %d", i, n, len(req)-len(want))
		}
		if !reflect.DeepEqual(req, before) {
			t.Fatalf("case %d: the caller's map was mutated", i)
		}
	}
}

func resolveEcho(t *testing.T, cr map[string]any, req map[string]any, ui jwtutil.UserInfo, expr string) any {
	t.Helper()
	spec := cr["spec"].(map[string]any)
	spec["widgetData"] = map[string]any{}
	spec["widgetDataTemplate"] = []any{map[string]any{"forPath": ".echoed", "expression": expr}}
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(ui))
	obj, _ := Resolve(ctx, ResolveOptions{In: &unstructured.Unstructured{Object: cr}, Extras: req})
	wd, _, err := unstructured.NestedMap(obj.Object, "status", "widgetData")
	if err != nil {
		t.Fatalf("status.widgetData: %v", err)
	}
	return wd["echoed"]
}

// Viewer-context keys keep today's rule and are NOT the #1116 reserved keys: a
// widget sees one only when it declares it. displayName is declarable ONLY in
// keyExtras: identityContext is enum-filtered to {username, groups}
// (GetIdentityContext), so an identityContext entry named displayName is dropped
// and the client's displayName is stripped, exactly as before the generalisation.
func TestStrip_ViewerContextKeys_TodaysRule(t *testing.T) {
	ui := jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}}
	req := map[string]any{"displayName": "Client Name", "tz": "Europe/Rome"}

	if got := resolveEcho(t, a3CR(nil, []string{"displayName"}), req, ui, `${ .displayName // "none" }`); got != "Client Name" {
		t.Fatalf("displayName declared in keyExtras must reach the widget; got %#v", got)
	}
	if got := resolveEcho(t, a3CR([]string{"displayName"}, nil), req, ui, `${ .displayName // "none" }`); got != "none" {
		t.Fatalf("identityContext cannot declare displayName (enum), so it stays stripped as before; got %#v", got)
	}
	if got := resolveEcho(t, a3CR(nil, nil), req, ui, `${ .displayName // "none" }`); got != "none" {
		t.Fatalf("undeclared displayName must be stripped; got %#v", got)
	}
	if got := resolveEcho(t, a3CR([]string{"username"}, nil), map[string]any{"username": "evil"}, ui, `${ .username // "none" }`); got != "alice" {
		t.Fatalf("identityContext:[username] must inject the JWT value; got %#v", got)
	}
	if got := resolveEcho(t, a3CR(nil, []string{"tz"}), req, ui, `${ .tz // "none" }`); got != "Europe/Rome" {
		t.Fatalf("tz declared in keyExtras must reach the widget; got %#v", got)
	}
}

// spec.apiRef.extras is the widget's own, spec-level and already in the key: it is
// never stripped. Only request extras are filtered, and a declared request extra
// still wins over the inline value on a shared key (mergeRequestWins).
func TestStrip_ApiRefInlineExtras_NeverStripped_DeclaredRequestWins(t *testing.T) {
	ctx := context.Background()
	mk := func(keyExtras []string) map[string]any {
		cr := a3CR(nil, keyExtras)
		cr["spec"].(map[string]any)["apiRef"] = map[string]any{
			"name": "ra", "namespace": "ns",
			"extras": map[string]any{"a": "inline-a", "x": "inline-x"},
		}
		return cr
	}
	req := map[string]any{"x": "request-x", "y": "request-y"}

	// x declared: the request value wins on the shared key; y (undeclared) is gone;
	// the inline-only key survives.
	got := ApiRefExtras(ctx, mk([]string{"x"}), req)
	if !reflect.DeepEqual(got, map[string]any{"a": "inline-a", "x": "request-x"}) {
		t.Fatalf("declared request extra must win over the inline value, inline-only key kept, undeclared dropped; got %v", got)
	}
	// x undeclared: the request value is dropped; the inline value is NOT stripped.
	got = ApiRefExtras(ctx, mk(nil), req)
	if !reflect.DeepEqual(got, map[string]any{"a": "inline-a", "x": "inline-x"}) {
		t.Fatalf("inline extras are never stripped and an undeclared request extra cannot override them; got %v", got)
	}
}

// The counter counts a resolve that dropped extras, by widget kind, and nothing
// else: no key name and no value.
func TestStrip_CounterCountsResolvesNotKeys(t *testing.T) {
	ResetRequestExtrasStrippedForTest()
	t.Cleanup(ResetRequestExtrasStrippedForTest)
	cr := a3CR(nil, []string{"a"})
	cr["apiVersion"], cr["kind"] = "widgets.templates.krateo.io/v1beta1", "Panel"
	resolveEcho(t, cr, map[string]any{"a": "1", "secret-key-name": "secret-value", "b": "2"}, jwtutil.UserInfo{Username: "alice"}, `${ "x" }`)
	resolveEcho(t, cr, map[string]any{"a": "1"}, jwtutil.UserInfo{Username: "alice"}, `${ "x" }`)
	snap := RequestExtrasStrippedSnapshot()
	if len(snap) != 1 || snap["widgets.templates.krateo.io/v1beta1/Panel"] != 1 {
		t.Fatalf("want exactly one count for the Panel kind, got %v", snap)
	}
	for k := range snap {
		if k != "widgets.templates.krateo.io/v1beta1/Panel" {
			t.Fatalf("label leaked %q", k)
		}
	}
}
