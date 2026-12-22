package dispatchers

// issue1730_access_identity_free_test.go — #1730: an identity-free cell never
// stores a body that holds the caller's access-stage verdict; an identity-bound
// one is untouched (its key rotates with the caller's bindings); the access
// verdict is a SEPARATE sink from UAF's (no UAF TTL cap); and the routing
// predicate is unchanged.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1730_WidgetContentNeverStoresAnAccessVerdict(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)

	in := h1WidgetUnstructured(map[string]any{})
	res := h1WidgetUnstructured(map[string]any{})

	ctx := withWidgetContentPutSinks(context.Background())
	cache.BumpAccessTouched(ctx) // what runAccessStage / apiref's declaration bump do
	before := cache.AccessSkippedPutForTest()
	populateWidgetContentL1(ctx, h1WidgetGVR, in, -1, -1, nil, res, 0)

	c := cache.ResolvedCache()
	if n := len(c.KeysForTest()); n != 0 {
		t.Fatalf("IDENTITY-FREE LEAK: the widgetContent cell was seeded with %d entries from a resolve holding an access verdict", n)
	}
	if cache.AccessSkippedPutForTest() <= before {
		t.Fatalf("the access decline did not fire (the arm did not reach it)")
	}
	if cache.UAFTouchedSinkFromContext(ctx).Count() != 0 {
		t.Fatalf("the access verdict must not feed the UAF sink (no UAF short-TTL cap)")
	}

	// CONTROL: the same populate without an access verdict seeds the shell.
	populateWidgetContentL1(withWidgetContentPutSinks(context.Background()), h1WidgetGVR, in, -1, -1, nil, res, 0)
	if len(c.KeysForTest()) == 0 {
		t.Fatalf("CONTROL: a populate with no access verdict must seed the shell")
	}
}

// An apiRef widget with no template keeps the identity-free routing: the
// predicate is unchanged by #1730.
func TestIssue1730_RoutingPredicateUnchanged_ApiRefWithoutTemplateStaysIdentityFree(t *testing.T) {
	if isRBACSensitiveApiRefWidget(widgetWithTemplates("ra", false, false, 1).Object) {
		t.Fatalf("an apiRef widget with no template must stay identity-free (it cannot surface the dict)")
	}
	if !isRBACSensitiveApiRefWidget(widgetWithTemplates("ra", true, false, 1).Object) {
		t.Fatalf("CONTROL: a templated apiRef widget is routed to the per-cohort layer")
	}
}
