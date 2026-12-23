package metrics

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/support/audit"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// registerAuditStageSkippedInstrument hand-wires #1304's counter onto OTLP (no
// expvar->OTLP bridge): it reads audit.StageSkippedCount, the count /debug/vars
// publishes, so the two cannot diverge. The one attribute is the closed reason
// set (audit.StageSkippedReasons); never a person, an object or a RESTAction.
// Registered whatever the cache mode: the audit trail does not depend on it.
func registerAuditStageSkippedInstrument(m metric.Meter) error {
	c, err := m.Int64ObservableCounter(audit.StageSkippedVar,
		metric.WithDescription("RESTAction write stages that were sent and got no audit record (#1304), by reason {nothing_stored: the Kubernetes apiserver only evaluated the create, e.g. an access review, and stored nothing}. Every reason is present at 0."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, r := range audit.StageSkippedReasons {
			o.ObserveInt64(c, audit.StageSkippedCount(r), metric.WithAttributes(attribute.String("reason", r)))
		}
		return nil
	}, c)
	return err
}
