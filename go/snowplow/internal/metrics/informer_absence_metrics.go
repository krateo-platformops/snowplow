package metrics

// informer_absence_metrics.go — #1668: GETs of an object a synced informer does
// not hold, answered from the informer (authorize, then 404 or 403) instead of
// a live apiserver GET. One series per outcome of a closed set; no identity, no
// GVR, no name.

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/krateo-platformops/snowplow/internal/objects"
)

func registerInformerAbsenceInstrument(m metric.Meter) error {
	absence, err := m.Int64ObservableCounter("snowplow_objects_informer_absence_total",
		metric.WithDescription("GETs of an object a synced informer does not hold, answered by the informer with no apiserver round trip, by outcome: not_found (the caller may get it: answered 404) and denied_deferred (the caller may not, by the in-process RBAC: NOT answered, sent to the apiserver, #1668)."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		snap := objects.InformerAbsenceSnapshot()
		for _, outcome := range objects.InformerAbsenceOutcomes {
			o.ObserveInt64(absence, int64(snap[outcome]), metric.WithAttributes(attribute.String("outcome", outcome)))
		}
		return nil
	}, absence)
	return err
}
