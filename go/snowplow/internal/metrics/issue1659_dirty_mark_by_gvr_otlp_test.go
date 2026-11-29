// issue1659_dirty_mark_by_gvr_otlp_test.go — #1659: the per-GVR events and marks
// reach OTLP with the same values /debug/vars shows (one accessor, no drift).

package metrics

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1659_DirtyMarkByGVRParityOTLPAndExpvar(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	alerts := schema.GroupVersionResource{Group: "observability.krateo.io", Version: "v1", Resource: "alerts1659"}
	unwatched := schema.GroupVersionResource{Group: "x.io", Version: "v1", Resource: "unwatched1659"}
	restore := cache.SetDirtyMarkWatchedForTest(func(g schema.GroupVersionResource) bool { return g == alerts })
	defer restore()

	ctx := context.Background()
	for _, k := range []string{"L1_1659_a", "L1_1659_b", "L1_1659_c"} {
		cache.Deps().RecordList(ctx, k, alerts, "ns")
	}
	cache.Deps().RecordList(ctx, "L1_1659_u", unwatched, "ns")
	cache.Deps().OnAdd(alerts, "ns", "obj")
	cache.Deps().OnAdd(unwatched, "ns", "obj")

	want := map[string]cache.DirtyMarkGVRRow{}
	for _, r := range cache.DirtyMarkGVRSnapshot() {
		want[r.GVR] = r
	}
	if r := want[alerts.String()]; r.Events < 1 || r.Marks < 3 {
		t.Fatalf("alerts row = %+v, want events>=1 marks>=3", r)
	}
	if _, ok := want[unwatched.String()]; ok {
		t.Fatal("an unwatched GVR has its own series")
	}
	if r := want["__other__"]; r.Events < 1 || r.Marks < 1 {
		t.Fatalf("closed bucket = %+v, want the unwatched event", r)
	}

	all := flatten(collectViaRealCallback(t, "test"))
	for name, pick := range map[string]func(cache.DirtyMarkGVRRow) uint64{
		"snowplow_deps_dirty_mark_events_by_gvr_total": func(r cache.DirtyMarkGVRRow) uint64 { return r.Events },
		"snowplow_deps_dirty_mark_marks_by_gvr_total":  func(r cache.DirtyMarkGVRRow) uint64 { return r.Marks },
	} {
		pts := pointsFor(all, name)
		if len(pts) != len(want) {
			t.Fatalf("%s: %d points, want %d (one per expvar row)", name, len(pts), len(want))
		}
		for _, p := range pts {
			r, ok := want[p.attrs["gvr"]]
			if !ok || uint64(p.value) != pick(r) {
				t.Errorf("%s{gvr=%q} = %d, expvar row %+v", name, p.attrs["gvr"], p.value, r)
			}
		}
	}
}
