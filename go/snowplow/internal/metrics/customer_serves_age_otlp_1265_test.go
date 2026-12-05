package metrics

// customer_serves_age_otlp_1265_test.go — #1265: the age-at-expiry histogram is
// registered through the REAL registration, fed by the dispatchers' observer,
// bucketed by the explicit bounds, and emits only the closed attributes {cause,
// ttl_class}: never a key or an identity.

import (
	"context"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

func TestCustomerServesAge1265_HistogramMirrorsTheObserverWithClosedAttributes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	if err := registerInstruments(mp.Meter(meterName), "deadbeef"); err != nil {
		t.Fatalf("registerInstruments: %v", err)
	}
	t.Cleanup(func() { dispatchers.SetColdAgeAtExpiryRecorder(nil) })

	dispatchers.RecordColdAgeAtExpiryForTest("expired_ttl", "other_override", 301000)
	dispatchers.RecordColdAgeAtExpiryForTest("expired_ttl", "other_override", 305000)
	dispatchers.RecordColdAgeAtExpiryForTest("evicted_maxage", "store", 90000000)
	dispatchers.RecordColdAgeAtExpiryForTest("not_a_cause", "store", 5) // closed: records nothing

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	got := map[string]uint64{}
	var found bool
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "snowplow_customer_serves_cold_age_at_expiry_ms" {
				continue
			}
			found = true
			h, ok := m.Data.(metricdata.Histogram[int64])
			if !ok {
				t.Fatalf("instrument is %T, want an int64 histogram", m.Data)
			}
			for _, dp := range h.DataPoints {
				attrs := map[string]string{}
				for _, kv := range dp.Attributes.ToSlice() {
					attrs[string(kv.Key)] = kv.Value.Emit()
				}
				if len(attrs) != 2 || attrs["cause"] == "" || attrs["ttl_class"] == "" {
					t.Fatalf("attributes %v are not exactly {cause, ttl_class}", attrs)
				}
				got[attrs["cause"]+"|"+attrs["ttl_class"]] = dp.Count
				if len(dp.Bounds) != len(dispatchers.ColdAgeAtExpiryBoundsMS) {
					t.Fatalf("bounds = %v, want the dispatchers' %v", dp.Bounds, dispatchers.ColdAgeAtExpiryBoundsMS)
				}
			}
		}
	}
	if !found {
		t.Fatal("snowplow_customer_serves_cold_age_at_expiry_ms is not registered")
	}
	if len(got) != 2 || got["expired_ttl|other_override"] != 2 || got["evicted_maxage|store"] != 1 {
		t.Fatalf("histogram counts = %v, want expired_ttl|other_override=2 and evicted_maxage|store=1 only", got)
	}
}
