package metrics

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// The counter is on OTLP, where it can be read while /debug cannot: one series,
// no attribute, present at 0.
func TestSignInUnknownOTLP_PresentAtZeroAndCounts(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true") // CFG-1: a cache-side instrument
	cache.ResetSignInUnknownForTest()
	t.Cleanup(cache.ResetSignInUnknownForTest)
	for want := int64(0); want < 3; want++ {
		pts := pointsFor(collect1265(t), "snowplow_sign_in_unknown_total")
		if len(pts) != 1 || pts[0].value != want || len(pts[0].attrs) != 0 {
			t.Fatalf("RED: points %+v, want one with value %d and no attribute", pts, want)
		}
		cache.BumpSignInUnknown()
	}
}
