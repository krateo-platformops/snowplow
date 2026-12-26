package metrics

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/telemetry/rum"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// registerRUMIngestInstruments hand-wires #1015's browser RUM ingest counters
// onto OTLP (no expvar->OTLP bridge): each reads rum.Read, the accessor the
// snowplow_rum_ingest expvar key reads, so the two surfaces cannot diverge.
// The only attribute is the closed `outcome` enum (a key from the F8 closed set); no user, route or span name.
// Registered before the cache.Disabled() return: the ingest does not depend on
// the cache.
func registerRUMIngestInstruments(m metric.Meter) error {
	requests, err := m.Int64ObservableCounter("snowplow_rum_ingest_requests_total",
		metric.WithDescription("POST /telemetry/v1/traces requests (#1015) by outcome: accepted (decoded and filtered), dropped_auth (401), dropped_size (413), dropped_rate (429, per user), dropped_content_type (415), dropped_malformed (400), dropped_busy (429: every decode slot, across all users, in use)."))
	if err != nil {
		return err
	}
	spans, err := m.Int64ObservableCounter("snowplow_rum_ingest_spans_total",
		metric.WithDescription("Browser RUM spans (#1015) by outcome: accepted (passed the allowlist), dropped_service (resource service.name not krateo-frontend), dropped_name (span name not allowlisted), dropped_invalid (bad ids, times, kind or status), forwarded (collector 2xx), forward_failed (collector error or non-2xx), forward_overflow (forward queue full, dropped without blocking), forward_rate_limited (over the global spans/s cap into the collector; the request got 429)."))
	if err != nil {
		return err
	}
	attrs, err := m.Int64ObservableCounter("snowplow_rum_ingest_attributes_dropped_total",
		metric.WithDescription("Browser RUM span attributes (#1015) dropped by the per-span-name allowlist: any key other than http.route, http.request.method and http.response.status_code (every span but krateo.agentiko.claim.unbacked; only http.route on krateo.page.ready, krateo.widget.read.loop and krateo.live.list.dropped), krateo.interaction.abandoned (krateo.composition.open, krateo.form.submit, krateo.page.publish and krateo.page.ready only, #1060, #1833), krateo.navigation.type, krateo.page.widgets, krateo.page.widgets_errored and krateo.page.incomplete (krateo.page.ready only, #1833), krateo.page.app_start_ms, krateo.page.routes_ready_ms, krateo.page.signed_in_ms, krateo.page.program_bytes, krateo.page.program_cached and krateo.page.app_version (krateo.page.ready only, #2015), krateo.live.armed, krateo.live.subscribed and krateo.live.cause (krateo.live.list.dropped only, #2015), krateo.agentiko.claim.family and krateo.agentiko.claim.outcome (krateo.agentiko.claim.unbacked only) and krateo.a2a.method (krateo.agentiko.a2a only, #1398), krateo.widget.resource, krateo.widget.namespace and krateo.widget.name (krateo.widget.fetch and krateo.widget.read.loop only), krateo.read_loop.params and krateo.read_loop.changes (krateo.widget.read.loop only, #1913); one of those on a span that does not list it; or one with a value it does not allow (a query string, a token-shaped segment, a non-method, a non-status, an abandoned or incomplete flag that is not bool true, a navigation type other than hard or in-app, a krateo.page.ready widget count that is not an intValue from 0 to 10000, or a widget-count pair that is incomplete or has more errored than widgets (both counts dropped), a claim family or outcome that is not a lower-case token, a krateo.agentiko.a2a method that is not POST, an A2A method outside message/stream, message/send, tasks/get and tasks/resubscribe, a widget snowplow holds no informer entry for, a read-loop parameter list that is not a sorted list of at most 8 plain names, a read-loop change count that is not an intValue from 1 to 25, a page time that is not an intValue from 0 to 600000, a program size that is not an intValue from 0 to 100000000, a program_cached that is no bool, an app version that is not three numbers, a live-update count that is not an intValue from 0 to 100000, a cause outside bytes, entries and refused)."))
	if err != nil {
		return err
	}
	routes, err := m.Int64ObservableCounter("snowplow_rum_ingest_widget_routes_unregistered_total",
		metric.WithDescription("krateo.widget.fetch http.route values (#1020 F3) dropped because they are not one of snowplow's own registered routes; a subset of snowplow_rum_ingest_attributes_dropped_total. Non-zero means the frontend sends a path or a route snowplow does not serve."))
	if err != nil {
		return err
	}
	params, err := m.Int64ObservableCounter("snowplow_rum_ingest_read_loop_params_dropped_total",
		metric.WithDescription("krateo.read_loop.params lists (#1913) on krateo.widget.read.loop dropped whole because they break the contract: not a flat list of strings, more than 8, a name that is not plain, not sorted, or a name twice; a subset of snowplow_rum_ingest_attributes_dropped_total. Non-zero means the frontend sends a list its contract does not allow."))
	if err != nil {
		return err
	}
	_, err = m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		s := rum.Read()
		for outcome, n := range s.Requests {
			o.ObserveInt64(requests, int64(n), metric.WithAttributes(attribute.String("outcome", outcome)))
		}
		for outcome, n := range s.Spans {
			o.ObserveInt64(spans, int64(n), metric.WithAttributes(attribute.String("outcome", outcome)))
		}
		o.ObserveInt64(attrs, int64(s.Attributes))
		o.ObserveInt64(routes, int64(s.UnregisteredWidgetRoutes))
		o.ObserveInt64(params, int64(s.ReadLoopParams))
		return nil
	}, requests, spans, attrs, routes, params)
	return err
}
