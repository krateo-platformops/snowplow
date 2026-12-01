package dispatchers

// s7_key_per_user_1664_test.go — #1664, the S7 widget (identityContext:
// [username], apiRef RA whose path hashes the username) folds the viewer's
// username into its cache key: two users get two cells, and a client-sent
// ?extras=username moves neither key. The resolve itself (path built from the
// injected username) is TestS7_* in internal/resolvers/widgets.

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func s7Spec() map[string]any {
	return map[string]any{
		"identityContext": []any{"username"},
		"apiRef":          map[string]any{"name": h1RAName, "namespace": h1NS},
		"widgetData":      map[string]any{},
	}
}

// s7Key derives the dispatch key under alice's binding for the key extras of
// `as` (the identity the widget folds) with the client-sent `extras`.
func s7Key(t *testing.T, as string, extras map[string]any) string {
	t.Helper()
	cr := h1WidgetUnstructured(s7Spec())
	ke := effectiveKeyExtras(h1ReqCtx(as), cr.Object, extras)
	if ke["username"] != as {
		t.Fatalf("the key extras for %s carry username %v, want the injected %s", as, ke["username"], as)
	}
	// Same binding (alice's) for every call, so only the folded identity differs.
	key, handle, _ := dispatchCacheLookupKey(h1ReqCtx(h1User), "widgets",
		h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, ke)
	if handle == nil || key == "" {
		t.Fatalf("no cache key for %s (key=%q handle=%v)", as, key, handle != nil)
	}
	return key
}

func TestS7_CacheKeyDiffersPerUser_AndIgnoresForgedExtras(t *testing.T) {
	h1BuildWatcher(t)
	cache.ResetResolvedCacheForTest()

	alice := s7Key(t, "alice", nil)
	if forged := s7Key(t, "alice", map[string]any{"username": "bob"}); forged != alice {
		t.Fatalf("a client-sent username moved alice's key:\n  plain  %s\n  forged %s", alice, forged)
	}
	if bob := s7Key(t, "bob", nil); bob == alice {
		t.Fatalf("alice and bob share the cache key %s: the S7 cell would be served across users", alice)
	}
}
