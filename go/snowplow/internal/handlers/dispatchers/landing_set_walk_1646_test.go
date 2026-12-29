package dispatchers

// landing_set_walk_1646_test.go — #1646: the REAL walker stamps the declared
// tree the landing set reads: walkRoot records the nav root (INIT first),
// walkChild stamps the widget a child was reached under, and restores the
// previous parent when the child's descent ends.

import (
	"context"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/client-go/rest"
)

func TestW1646_WalkRootRecordsTheRoot_DescendRecordsEveryDeclaredEdge_VisitedOrNot(t *testing.T) {
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		return map[string]any{}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(h))
	ctx := context.Background()

	root := l1646Widget("the-root")
	// The resolve may fail here (no cluster); the harvest precedes it, and the
	// stamps are all this test reads.
	_ = w.walkRoot(ctx, navigationRoot{Root: root, GVR: h1WidgetGVR})
	roots := h.roots()
	if len(roots) != 1 || roots[0].Name != "the-root" || roots[0].Namespace != h1NS || roots[0].GVR != h1WidgetGVR {
		t.Fatalf("roots = %+v", roots)
	}

	// descendChildren records the edge to EVERY recursed child: one already
	// visited (a widget shared with another page), one whose fetch fails, and one
	// that is not a GET (never recursed, no edge).
	childPath := func(name string) string {
		return "/call?resource=panels&apiVersion=widgets.templates.krateo.io%2Fv1beta1&name=" + name + "&namespace=" + h1NS
	}
	visitedRef, _ := objects.ParseCallPathToObjectRef(childPath("shared-child"))
	w.visited[navWidgetEndpointKey(visitedRef)] = struct{}{}
	_ = w.descendChildren(ctx, h1WidgetGVR, root, 0, []navChildRef{
		{ID: "a", Path: childPath("shared-child"), Verb: "GET"},
		{ID: "b", Path: childPath("fresh-child"), Verb: "GET"},
		{ID: "c", Path: childPath("write-child"), Verb: "POST"},
	})
	got := map[string]bool{}
	for _, c := range l1646Unit(t, h, "the-root").Children {
		got[c.Name] = true
	}
	if !got["shared-child"] || !got["fresh-child"] || got["write-child"] || len(got) != 2 {
		t.Fatalf("declared edges = %v, want shared-child (visited) and fresh-child, not the POST", got)
	}
	// The same edge recorded twice is one edge.
	_ = w.descendChildren(ctx, h1WidgetGVR, root, 0, []navChildRef{{ID: "a", Path: childPath("shared-child"), Verb: "GET"}})
	if n := len(l1646Unit(t, h, "the-root").Children); n != 2 {
		t.Fatalf("edges must not duplicate, got %d", n)
	}

	// The same root entered twice (a re-walk) is one root.
	_ = w.walkRoot(ctx, navigationRoot{Root: root, GVR: h1WidgetGVR})
	if len(h.roots()) != 1 {
		t.Fatalf("a re-walked root is recorded once, got %d", len(h.roots()))
	}
}

// The walk records, from what it just RESOLVED, whether a widget declares nav
// items: the stored spec holds `items: []` and widgetDataTemplate fills it.
func TestW1646_TheWalkRecordsNavDeclaredFromTheResolvedOutput(t *testing.T) {
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		return map[string]any{}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(h))
	nav := h1WidgetUnstructured(map[string]any{
		"widgetData":         map[string]any{"items": []any{}},
		"widgetDataTemplate": []any{map[string]any{"forPath": "items", "expression": `${ [{"path": "/a"}] }`}},
	})
	nav.SetName("a-nav")
	plain := h1WidgetUnstructured(map[string]any{"widgetData": map[string]any{"items": []any{}}})
	plain.SetName("a-plain")
	// The walk resolves under an endpoint-carrying ctx (withPhase1SAContext in production).
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://kube.invalid"}))
	if err := w.walk(ctx, nav, h1WidgetGVR, cache.DepGenEpochNow(), 1, unpaginatedPrewarm); err != nil {
		t.Fatalf("walk nav: %v", err)
	}
	if err := w.walk(ctx, plain, h1WidgetGVR, cache.DepGenEpochNow(), 1, unpaginatedPrewarm); err != nil {
		t.Fatalf("walk plain: %v", err)
	}
	if !l1646Unit(t, h, "a-nav").DeclaresNav {
		t.Fatal("the walk must record that the nav declares items, from its resolved output")
	}
	if l1646Unit(t, h, "a-plain").DeclaresNav {
		t.Fatal("a widget with no resolved items declares none")
	}
}
