package metrics

// informer_absence_otlp_1668_test.go — #1668: the informer-answered-absence
// counter reaches OTLP through the real registration: one series per outcome of
// the closed set, the outcome the only attribute (no identity, GVR or name), and
// the value moves with the objects package's counter.

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/objects"
)

func TestIssue1668_InformerAbsenceReachesOTLP(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	before := map[string]int64{}
	for _, p := range pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_objects_informer_absence_total") {
		before[p.attrs["outcome"]] = p.value
	}
	objects.RecordInformerAbsenceForTest("denied_deferred")
	objects.RecordInformerAbsenceForTest("denied_deferred")
	objects.RecordInformerAbsenceForTest("not_found")

	pts := pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_objects_informer_absence_total")
	if len(pts) != len(objects.InformerAbsenceOutcomes) || len(pts) != 2 {
		t.Fatalf("%d series, want one per outcome (%v)", len(pts), objects.InformerAbsenceOutcomes)
	}
	got := map[string]int64{}
	for _, p := range pts {
		if len(p.attrs) != 1 || p.attrs["outcome"] == "" {
			t.Fatalf("attributes %v; want exactly {outcome}", p.attrs)
		}
		got[p.attrs["outcome"]] = p.value
	}
	if got["denied_deferred"]-before["denied_deferred"] != 2 || got["not_found"]-before["not_found"] != 1 {
		t.Fatalf("values did not move with the counter: before %v after %v", before, got)
	}
}
