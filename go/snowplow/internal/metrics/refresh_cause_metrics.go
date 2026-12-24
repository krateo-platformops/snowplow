package metrics

// refresh_cause_metrics.go — #1719: what keeps refreshes going, on OTLP, with the
// values /debug/vars shows (one accessor each). Every label is a closed set: a
// reason defined in code, or a type this process watches.

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func registerRefreshCauseInstruments(m metric.Meter) error {
	interestAll, err := m.Int64ObservableCounter("snowplow_deps_list_narrow_interest_all_total",
		metric.WithDescription("List dirty marks of cells whose list edge reads everything, by reason (#1719): plain_record, no_edge, a verdict reason of snowplow_deps_interest_verdict_total, or jq:<construct> for jq the analysis cannot follow (jq:now: the clock). Their sum equals snowplow_deps_list_narrow_total{outcome=kept, reason=interest_all}."))
	if err != nil {
		return err
	}
	unprovable, err := m.Int64ObservableCounter("snowplow_deps_interest_jq_unprovable_total",
		metric.WithDescription("List edges of a RESTAction resolve whose jq the analysis cannot follow, by reason jq:<construct> (#1719). Their sum equals snowplow_deps_interest_verdict_total{outcome=all, reason=jq_unprovable}."))
	if err != nil {
		return err
	}
	passes, err := m.Int64ObservableCounter("snowplow_list_compare_pass_total",
		metric.WithDescription("Comparator passes of the incremental list cells, by stat (#1719): passes, and ns, the nanoseconds of wall time they took. The rate of ns divided by 1e9 is the number of cores the passes keep busy; it reads higher when they wait for a core."))
	if err != nil {
		return err
	}
	sameRV, err := m.Int64ObservableCounter("snowplow_deps_update_same_rv_by_gvr_total",
		metric.WithDescription("UPDATEs that carried the resourceVersion the object already had, by gvr (a type this process watches) and content (#1719): identical (a relist or resync replay, dropped) and changed (kept, dependents marked)."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, r := range cache.ListInterestAllReasons() {
			o.ObserveInt64(interestAll, int64(r.Count), metric.WithAttributes(attribute.String("reason", r.Reason)))
		}
		for _, r := range cache.ListInterestUnprovableReasons() {
			o.ObserveInt64(unprovable, int64(r.Count), metric.WithAttributes(attribute.String("reason", r.Reason)))
		}
		s := cache.ListCellStatsSnapshot()
		o.ObserveInt64(passes, int64(s.Passes), metric.WithAttributes(attribute.String("stat", "passes")))
		o.ObserveInt64(passes, int64(s.PassNS), metric.WithAttributes(attribute.String("stat", "ns")))
		for _, r := range cache.SameRVByGVRSnapshot() {
			gvr := attribute.String("gvr", r.GVR)
			o.ObserveInt64(sameRV, int64(r.Replayed), metric.WithAttributes(gvr, attribute.String("content", "identical")))
			o.ObserveInt64(sameRV, int64(r.Changed), metric.WithAttributes(gvr, attribute.String("content", "changed")))
		}
		return nil
	}, interestAll, unprovable, passes, sameRV)
	return err
}
