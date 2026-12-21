package dispatchers

// issue1724_keepwarm_tracked_skip_test.go — #1724: the keep-warm sweep no longer
// re-resolves a live TRACKED cell however old its body is (change tracking keeps
// it fresh and no timer expires it); it still re-resolves an old UNTRACKED cell,
// which must be re-Put before its TTL.

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1724_KeepwarmSkipsOldTrackedCellButReResolvesOldUntracked(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "3600")
	t.Setenv("RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS", "86400")
	t.Setenv("RESOLVED_CACHE_SUMMARY_EVERY_SECONDS", "36000")
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	c := cache.ResolvedCache()
	if c == nil {
		t.Skip("resolved cache disabled")
	}

	// Both bodies are 50 minutes old: past the keep-warm age threshold (TTL/4 =
	// 15 min) and still inside the 1 h TTL, so an untracked cell is live.
	old := time.Now().Add(-50 * time.Minute)
	mk := func(name string, edges bool) string {
		in := cache.ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "ns", Name: name}
		key := cache.ComputeKey(in)
		c.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in, CreatedAt: old, BornAt: old})
		if edges {
			cache.Deps().Record(context.Background(), key, schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r"}, "ns", name)
		}
		return key
	}
	tracked, untracked := mk("tracked", true), mk("untracked", false)

	if !seedSkipDecision(context.Background(), seedModeKeepwarm, c, tracked, "widgets", "ns/tracked") {
		t.Fatalf("a live TRACKED cell must be skipped by the keep-warm sweep at any age")
	}
	if seedSkipDecision(context.Background(), seedModeKeepwarm, c, untracked, "widgets", "ns/untracked") {
		t.Fatalf("an old UNTRACKED cell must still be re-resolved before its TTL")
	}
}
