package metrics

// sign_in_unknown_metrics.go — the requests answered 503 because snowplow could
// not say whether their sign-in still stands, on OTLP: /debug/vars is itself
// behind that check. The observable reads cache.SignInUnknownTotal, which
// /debug/vars renders. No attribute. Registered only when the cache is on
// (CFG-1: the expvar key is published from a Disabled()-gated init).

import (
	"context"

	"go.opentelemetry.io/otel/metric"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func registerSignInUnknownInstrument(m metric.Meter) error {
	total, err := m.Int64ObservableCounter("snowplow_sign_in_unknown_total",
		metric.WithDescription("Requests answered 503 because snowplow could not tell at the moment whether their sign-in still stands: the Secrets in AUTHN_NAMESPACE have not been read once in this pod. Present at 0; it should stay there."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(total, int64(cache.SignInUnknownTotal()))
		return nil
	}, total)
	return err
}
