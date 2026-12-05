package dispatchers

// issue1730_access_refresher_gate_test.go — #1730: the background refresher must
// not re-Put a body holding a caller-specific access verdict into an
// identity-free cell (widgetContent), and must evict the older entry; an
// identity-bound class (restactions) with a verdict still refreshes. Drives the
// real resolveAndPopulateL1 with a stubbed resolve that bumps the access sink.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1730_RefresherIdentityFreeGate(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	c := cache.ResolvedCache()

	touch := false
	restore := setResolveOnceForTest(func(ctx context.Context, _ cache.ResolvedKeyInputs) ([]byte, error) {
		if touch {
			cache.BumpAccessTouched(ctx)
		}
		return []byte(`{"fresh":1}`), nil
	})
	t.Cleanup(restore)

	run := func(class, name string, bump bool) (string, bool) {
		touch = bump
		in := cache.ResolvedKeyInputs{CacheEntryClass: class, Group: "templates.krateo.io", Version: "v1",
			Resource: "widgets", Namespace: "krateo-system", Name: name, BindingUID: "uid", RepresentativeUsername: "alice"}
		if class == cache.CacheEntryClassWidgetContent {
			in.BindingUID, in.RepresentativeUsername = "", ""
		}
		key := cache.ComputeKey(in)
		c.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"prior":1}`), Inputs: &in})
		if err := resolveAndPopulateL1(context.Background(), in, nil, nil); err != nil {
			t.Fatal(err)
		}
		e, ok := c.Get(key)
		if !ok {
			return "", false
		}
		return string(e.RawJSON), true
	}
	before := cache.AccessSkippedPutForTest()
	got, ok := run(cache.CacheEntryClassWidgetContent, "wc-access", true)
	if ok && got == `{"fresh":1}` {
		t.Fatalf("LEAK: identity-free refresher re-Put an access-verdict body: %s", got)
	}
	if ok {
		t.Fatalf("older identity-free entry must be evicted, still %s", got)
	}
	if cache.AccessSkippedPutForTest() != before+1 {
		t.Fatalf("decline counter did not tick")
	}
	if got, ok := run(cache.CacheEntryClassWidgetContent, "wc-plain", false); !ok || got != `{"fresh":1}` {
		t.Fatalf("CONTROL: identity-free without access must refresh, got %q %v", got, ok)
	}
	if got, ok := run("restactions", "ra-access", true); !ok || got != `{"fresh":1}` {
		t.Fatalf("identity-bound class with access verdict must still refresh, got %q %v", got, ok)
	}
}
