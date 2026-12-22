// issue1883_otlp_test.go — #1883: the lists that are no dependency reach OTLP with
// the values /debug/vars shows (one accessor, no drift).

package metrics

import (
	"testing"

	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

func TestIssue1883_ListDependencyOTLPAndExpvarAgree(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	deps := restactionsapi.ListDependencySnapshot()
	pts := pointsFor(flatten(collectViaRealCallback(t, "test")), "snowplow_list_dependency_total")
	if len(pts) != len(deps) || len(deps) != 2+len(restactionsapi.ReadGaps) {
		t.Fatalf("snowplow_list_dependency_total: %d points for %d cells", len(pts), len(deps))
	}
	for _, d := range deps {
		found := false
		for _, p := range pts {
			if p.attrs["outcome"] == d.Outcome && p.attrs["reason"] == d.Reason {
				found = uint64(p.value) == d.Count
			}
		}
		if !found {
			t.Errorf("RED: no point {%s,%s} = %d", d.Outcome, d.Reason, d.Count)
		}
	}
}
