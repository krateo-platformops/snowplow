package metrics

// target_token_metrics.go: the exchanges for a token made out to a target
// (internal/authn/target_token.go) and the calls that carry the caller's own token
// (restactions/api/target_token.go) on OTLP. outcome is a closed set: no name, no
// target. The counter reads what /debug/vars renders.

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/krateo-platformops/snowplow/internal/authn"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// targetTokenBoundsMS ends at the longest an exchange takes (authn.TargetTokenTimeout).
var targetTokenBoundsMS = []float64{5, 10, 25, 50, 100, 250, 500, 1000, 2000}

func registerTargetTokenInstruments(m metric.Meter) error {
	total, err := m.Int64ObservableCounter("snowplow_target_token_exchanges_total",
		metric.WithDescription("Exchanges with authn for a token made out to a configured target, by outcome. deferred: not sent, because the wait that authn asked for is not over. Present at 0."))
	if err != nil {
		return err
	}
	took, err := m.Int64Histogram("snowplow_target_token_exchange_ms",
		metric.WithDescription("How long each exchange with authn for a token made out to a configured target took (ms), by outcome."),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(targetTokenBoundsMS...))
	if err != nil {
		return err
	}
	authn.SetTargetTokenRecorder(func(ms int64, outcome string) {
		took.Record(context.Background(), ms, metric.WithAttributes(attribute.String("outcome", outcome)))
	})
	own, err := m.Int64ObservableCounter("snowplow_caller_token_calls_total",
		metric.WithDescription("Calls of RESTAction stages that carry the caller's own token to a server that is neither a configured target nor snowplow itself, while a target is configured. Present at 0."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for outcome, n := range authn.TargetTokenExchanges() {
			o.ObserveInt64(total, int64(n), metric.WithAttributes(attribute.String("outcome", outcome)))
		}
		o.ObserveInt64(own, int64(restactionsapi.CallerTokenCalls()))
		return nil
	}, total, own)
	return err
}
