package metrics

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// #1304: the skipped-stage counter reaches OTLP in either cache mode, with the
// count /debug/vars holds, one series per reason and no other attribute.
func TestAuditStageSkipped1304_OTLP(t *testing.T) {
	for _, mode := range []string{"true", "false"} {
		t.Run("cache="+mode, func(t *testing.T) {
			t.Setenv("CACHE_ENABLED", mode)
			audit.CountStageSkipped(audit.SkippedNothingStored)
			want := audit.StageSkippedCount(audit.SkippedNothingStored)

			pts := pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_audit_stage_skipped_total")
			if len(pts) != 1 {
				t.Fatalf("got %d points, want 1: %v", len(pts), pts)
			}
			if p := pts[0]; p.value != want || p.attrs["reason"] != "nothing_stored" || len(p.attrs) != 1 {
				t.Fatalf("point %+v: want value %d and the single attribute reason=nothing_stored", p, want)
			}
		})
	}
}
