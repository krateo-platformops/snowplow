package dispatchers

// landing_set_walk_1646_test.go — #1646: the REAL walker stamps the declared
// tree the landing set reads: walkRoot records the nav root (INIT first),
// walkChild stamps the widget a child was reached under, and restores the
// previous parent when the child's descent ends.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

func TestW1646_WalkRootRecordsTheRoot_WalkChildStampsItsParent_AndRestores(t *testing.T) {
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
	_ = w.walkRoot(ctx, root, h1WidgetGVR)
	roots := h.roots()
	if len(roots) != 1 || roots[0].Name != "the-root" || roots[0].Namespace != h1NS || roots[0].GVR != h1WidgetGVR {
		t.Fatalf("roots = %+v", roots)
	}
	if e := l1646Unit(t, h, "the-root"); e.Parent != "" {
		t.Fatalf("a nav root has no parent, got %q", e.Parent)
	}

	// A child reached under the root, then a grandchild under the child.
	child := objects.Result{GVR: h1WidgetGVR, Unstructured: l1646Widget("the-child")}
	_ = w.walkChild(ctx, navChildRef{}, child, 0, root, h1WidgetGVR)
	grand := objects.Result{GVR: h1WidgetGVR, Unstructured: l1646Widget("the-grandchild")}
	_ = w.walkChild(ctx, navChildRef{}, grand, 1, child.Unstructured, h1WidgetGVR)
	if got, want := l1646Unit(t, h, "the-child").Parent, navWidgetCoordKey(h1WidgetGVR, h1NS, "the-root"); got != want {
		t.Fatalf("child parent = %q, want %q", got, want)
	}
	if got, want := l1646Unit(t, h, "the-grandchild").Parent, navWidgetCoordKey(h1WidgetGVR, h1NS, "the-child"); got != want {
		t.Fatalf("grandchild parent = %q, want %q", got, want)
	}
	// The bracket restored: a harvest after the descents is reached under nothing.
	h.harvestNavWidget(l1646Widget("later"), h1WidgetGVR, unpaginatedPrewarm)
	if p := l1646Unit(t, h, "later").Parent; p != "" {
		t.Fatalf("the parent bracket leaked: %q", p)
	}

	// The same root entered twice (a re-walk) is one root.
	_ = w.walkRoot(ctx, root, h1WidgetGVR)
	if len(h.roots()) != 1 {
		t.Fatalf("a re-walked root is recorded once, got %d", len(h.roots()))
	}
}

var _ = (*unstructured.Unstructured)(nil)
