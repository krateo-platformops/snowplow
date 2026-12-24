// issue1719_refresh_causes_otlp_test.go — #1719: the splits reach OTLP with the
// values /debug/vars shows, every reason included at zero.

package metrics

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1719_RefreshCausesReachOTLP(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	gvr := schema.GroupVersionResource{Group: "x.io", Version: "v1", Resource: "things1719"}
	dk := cache.DepKey{GVR: gvr, Namespace: "ns", Name: "*"}
	d := cache.Deps()
	d.RecordList(context.Background(), "L1_1719_plain", gvr, "ns")
	d.RecordListNarrowable(context.Background(), "L1_1719_clock", gvr, "ns")
	d.WidenListInterest("L1_1719_clock", dk, cache.CommitWhyOfAnalysis("builtin now/0 is not a function of the input"))
	d.OnAdd(gvr, "ns", "obj")
	cache.AddListCellPassForTest(1500 * time.Nanosecond)
	cache.CountUpdateSameRVForTest(gvr, false)
	cache.CountUpdateSameRVForTest(gvr, false)
	cache.CountUpdateSameRVForTest(gvr, true)

	all := flatten(collectViaRealCallback(t, "test"))
	for name, rows := range map[string][]cache.ListInterestReason{
		"snowplow_deps_list_narrow_interest_all_total": cache.ListInterestAllReasons(),
		"snowplow_deps_interest_jq_unprovable_total":   cache.ListInterestUnprovableReasons(),
	} {
		want := map[string]uint64{}
		for _, r := range rows {
			want[r.Reason] = r.Count
		}
		if want["jq:now"] != 1 {
			t.Errorf("PRE: %s: jq:now = %d, want 1 (%v)", name, want["jq:now"], want)
		}
		pts := pointsFor(all, name)
		if len(pts) != len(want) {
			t.Errorf("RED: %s has %d points, want %d", name, len(pts), len(want))
		}
		for _, p := range pts {
			if w, ok := want[p.attrs["reason"]]; !ok || uint64(p.value) != w {
				t.Errorf("RED: %s%v = %d, want %d", name, p.attrs, p.value, w)
			}
		}
	}

	s := cache.ListCellStatsSnapshot()
	pass := map[string]int64{}
	for _, p := range pointsFor(all, "snowplow_list_compare_pass_total") {
		pass[p.attrs["stat"]] = p.value
	}
	if s.PassNS < 1500 || s.PassNS == s.Passes {
		t.Errorf("PRE: the pass time is not there: %+v", s)
	}
	if len(pass) != 2 || pass["passes"] != int64(s.Passes) || pass["ns"] != int64(s.PassNS) {
		t.Errorf("RED: snowplow_list_compare_pass_total = %v, want passes %d and ns %d", pass, s.Passes, s.PassNS)
	}
	same := map[string]int64{}
	for _, p := range pointsFor(all, "snowplow_deps_update_same_rv_by_gvr_total") {
		same[p.attrs["gvr"]+"|"+p.attrs["content"]] = p.value
	}
	if len(same) != 2 || same[gvr.String()+"|identical"] != 2 || same[gvr.String()+"|changed"] != 1 {
		t.Errorf("RED: snowplow_deps_update_same_rv_by_gvr_total = %v, want identical 2 and changed 1 for %s", same, gvr)
	}
}
