package metrics

// customer_serves_metrics.go — #1265 P0: the served-cold counter on OTLP,
// hand-wired (no expvar→OTLP bridge). The observables read the same snapshots
// /debug/vars renders (dispatchers.CustomerServesSnapshot,
// CustomerColdServesSnapshot), so the two surfaces cannot diverge. Attributes
// are closed sets: handler, outcome, class_warm, cause, caller_class and decline_reason; never an identity, a
// key or a resource name. Registered whatever the cache mode, like the expvar
// keys: with the cache off every serve is cold{cache_off}.

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

func registerCustomerServeInstruments(m metric.Meter) error {
	serves, err := m.Int64ObservableCounter("snowplow_customer_serves_total",
		metric.WithDescription("Top-level customer /call serves, once each, by handler {restactions, widgets}, outcome {fresh: a resident cell; stale: a resident cell whose inputs moved or that was stored from a stale input; cold: a live resolve the user waited on; refused: ended before the serve decision} and class_warm (the requester's sign-in warm state; \"none\" until #1265 P3). Refresher, seed, prewarm, demand revalidation, stale re-run, export pages and nested self-loopbacks are never counted. Zero cold navigation reads cold == 0. caller_class {browser: a signed human principal; machine: a signed agent, controller or service principal; unknown: no signed principal kind} is the verified token's principal claim and nothing else (#1725). #1265."))
	if err != nil {
		return err
	}
	cold, err := m.Int64ObservableCounter("snowplow_customer_serves_cold_total",
		metric.WithDescription("The cold serves of snowplow_customer_serves_total, by handler and cause {never_stored: no cell and no record of one leaving; declined: the resolve that would have stored it was refused by a Put gate; evicted: the store invalidated the cell (a DELETE of an input, an unrefreshable or stale-derived terminal, a rotated-key orphan drop); evicted_memory: the LRU capacity sweep removed it under memory pressure (#1724); stale_input_resolve: the cell was absent and the live resolve was served a stale input (D2); expired_ttl / evicted_maxage: the cell was past its TTL / the max entry age; ineligible_key: no servable key (\"\" BindingUID, no identity); dry_run: an inert request; cache_off: no resolved-output store}, and caller_class (#1725, as on snowplow_customer_serves_total). #1265."))
	if err != nil {
		return err
	}
	// #1725 — the cold serves whose resolve was refused a Put, by closed reason.
	declined, err := m.Int64ObservableCounter("snowplow_customer_serves_declined_total",
		metric.WithDescription("Cold customer serves whose resolve was refused a Put, by handler, caller_class and decline_reason {declared_write, external, stage_error, sensitive, class_drift, uaf_identity_free, access_identity_free, undeclared_extras, reads_clock (reserved until the Put gate declines on the clock), refresher_or_seed, unobserved, other}: this request's own decline, else, for a cold{declined}, the absence ledger's record of the decline that left the key empty. The live list is declared_write, sensitive and reads_clock. Closed labels only: never an identity or a resource name. #1725."))
	if err != nil {
		return err
	}
	// #1265 — the age of an expired cell, by cause and TTL class: a real histogram, fed
	// by the recorder below (dispatchers cannot import this package). Closed attributes
	// only: no key, no identity.
	ageAtExpiry, err := m.Int64Histogram("snowplow_customer_serves_cold_age_at_expiry_ms",
		metric.WithDescription("Age (ms) of the cell behind an expired_ttl / evicted_maxage cold serve when the store found it expired, by cause and ttl_class {store: the store TTL; uaf_override: the UAF_RESOLVED_TTL_SECONDS cap; other_override: any other shorter per-entry TTL}. #1265."),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(dispatchers.ColdAgeAtExpiryBoundsMS...))
	if err != nil {
		return err
	}
	dispatchers.SetColdAgeAtExpiryRecorder(func(cause, class string, ageMS int64) {
		ageAtExpiry.Record(context.Background(), ageMS, metric.WithAttributes(
			attribute.String("cause", cause), attribute.String("ttl_class", class)))
	})
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, c := range dispatchers.CustomerServesByCallerSnapshot() {
			o.ObserveInt64(serves, int64(c.Count), metric.WithAttributes(
				attribute.String("handler", c.Handler),
				attribute.String("outcome", c.Outcome),
				attribute.String("class_warm", c.ClassWarm),
				attribute.String("caller_class", c.CallerClass)))
		}
		for _, c := range dispatchers.CustomerColdServesByCallerSnapshot() {
			o.ObserveInt64(cold, int64(c.Count), metric.WithAttributes(
				attribute.String("handler", c.Handler),
				attribute.String("cause", c.Cause),
				attribute.String("caller_class", c.CallerClass)))
		}
		for _, c := range dispatchers.CustomerDeclinedServesSnapshot() {
			o.ObserveInt64(declined, int64(c.Count), metric.WithAttributes(
				attribute.String("handler", c.Handler),
				attribute.String("caller_class", c.CallerClass),
				attribute.String("decline_reason", c.DeclineReason)))
		}
		return nil
	}, serves, cold, declined)
	return err
}
