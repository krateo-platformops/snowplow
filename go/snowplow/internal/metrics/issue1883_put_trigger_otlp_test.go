// issue1883_put_trigger_otlp_test.go — #1883: the refresh Puts by trigger reach
// OTLP with the values /debug/vars shows (one accessor, no drift).

package metrics

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1883_PutsByTriggerOTLPAndExpvarAgree(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	reset := func() { cache.ResetRefreshCycleForTest(); cache.ResetDepsForTest(); cache.ResetResolvedCacheForTest() }
	reset()
	t.Cleanup(reset)
	alerts := schema.GroupVersionResource{Group: "observability.krateo.io", Version: "v1", Resource: "alerts1883"}
	t.Cleanup(cache.SetRefreshPutTriggerWatchedForTest(func(g schema.GroupVersionResource) bool { return g == alerts }))
	c := cache.ResolvedCache()
	in := cache.ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "otlp1883"}
	k := cache.ComputeKey(in)
	c.PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in})
	for range 3 {
		ctx := cache.WithL1KeyContext(cache.WithRefreshTriggerGVR(context.Background(), alerts), k)
		if out := c.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in}, c.CaptureGen(k)); !out.Stored() {
			t.Fatalf("PRE: refresh Put refused: %v", out)
		}
	}

	all := flatten(collectViaRealCallback(t, "test"))
	rows := cache.RefreshPutTriggerSnapshot()
	pts := pointsFor(all, "snowplow_refresh_cycle_put_by_trigger_total")
	if len(pts) != 2*len(rows) || len(rows) != 4 {
		t.Fatalf("%d points for %d rows", len(pts), len(rows))
	}
	seen := false
	for _, p := range pts {
		for _, r := range rows {
			if r.GVR != p.attrs["gvr"] {
				continue
			}
			want := r.Changed
			if p.attrs["content"] == "identical" {
				want = r.Identical
				seen = seen || (r.GVR == alerts.String() && want == 3)
			}
			if uint64(p.value) != want {
				t.Errorf("RED: %v = %d, expvar row %+v", p.attrs, p.value, r)
			}
		}
	}
	if !seen {
		t.Errorf("PRE: the three identical Puts of the alerts trigger are not in the rows: %+v", rows)
	}
}
