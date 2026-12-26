// Package logging wires snowplow's OpenTelemetry Logs pipeline — the sink
// for the canonical, trace-correlated AuditEvent (D19a).
//
// COEXISTENCE CONTRACT (load-bearing): this package is ADDITIVE and is a
// SEPARATE signal from the existing stdout -> otel-daemonset filelog ->
// ClickHouse `otel_logs` per-call diagnostic log. That stdout pipeline is
// UNTOUCHED. The audit event is a FIRST-CLASS OTLP LogRecord emitted
// directly by the Logs SDK, stamped with trace_id/span_id from the active
// span so it joins the traces/logs it caused (otel_logs.idx_trace_id).
//
// WHERE THE RECORDS GO. The node-local daemonset agent (the general endpoint)
// stores audit records sent over OTLP logs from otel-collector-daemonset 0.1.13
// on, by default. With an older chart, leave the export off. An installation that runs a
// replicated audit collector can send them there instead, with
// OTEL_EXPORTER_OTLP_LOGS_ENDPOINT. The chart ships OTEL_LOGS_ENABLED="false"
// EXPLICITLY, even with the OTEL_ENABLED master on: without the explicit
// override the per-signal gate would default to the master.
//
// The stdout -> filelog path remains the whole platform's log route and
// is where snowplow's diagnostics actually land.
//
// GATING: Setup mirrors tracing.Setup exactly. It is a no-op unless the
// pipeline resolves to enabled. Logs are gated by OTEL_LOGS_ENABLED, which
// DEFAULTS to the value of the OTEL_ENABLED master switch when unset — so
// OTEL_ENABLED=true turns audit-log emission on, and a per-signal
// OTEL_LOGS_ENABLED still overrides. When the gate is off, Setup registers
// NOTHING (no LoggerProvider, no exporter) and returns a nil provider, so
// the emitter degrades to a zero-cost no-op and the off-path is
// byte-identical to the pre-OTel binary.
//
//	OTEL_ENABLED                master switch                (default false)
//	OTEL_LOGS_ENABLED           gate audit logs (default: value of OTEL_ENABLED)
//	OTEL_EXPORTER_OTLP_ENDPOINT collector OTLP/HTTP endpoint of all signals
//	OTEL_EXPORTER_OTLP_LOGS_ENDPOINT full URL for the logs alone; wins when set
package logging

import (
	"context"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/snowplow/internal/otelresource"

	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

const (
	// EnvEnabled is the master OTel switch (shared with tracing/metrics).
	EnvEnabled = "OTEL_ENABLED"

	// EnvLogsEnabled gates the audit-log pipeline. It DEFAULTS to the value
	// of EnvEnabled (OTEL_ENABLED) when unset; a per-signal value overrides
	// the master. Default (with the master unset) is false.
	EnvLogsEnabled = "OTEL_LOGS_ENABLED"

	// EnvOTLPEndpoint is the OTLP/HTTP collector endpoint, consumed via the
	// standard OTEL_EXPORTER_OTLP_ENDPOINT env contract.
	EnvOTLPEndpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"

	// EnvOTLPLogsEndpoint is the standard variable for the logs alone. It is a
	// full URL that is used as it is: no path is added.
	EnvOTLPLogsEndpoint = "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"
)

// ShutdownFunc flushes and stops the logs pipeline. Always non-nil so the
// caller can `defer shutdown(ctx)` unconditionally; it is a no-op when the
// pipeline was not enabled.
type ShutdownFunc func(context.Context) error

// logsEnabled resolves the logs gate from the canonical contract:
// OTEL_LOGS_ENABLED, defaulting to the value of the OTEL_ENABLED master when
// the per-signal var is unset.
func logsEnabled() bool {
	return env.Bool(EnvLogsEnabled, env.Bool(EnvEnabled, false))
}

// Enabled reports whether the audit-log pipeline resolves to enabled.
func Enabled() bool { return logsEnabled() }

// Setup wires an OTLP/HTTP log exporter and a LoggerProvider with the audit
// queue (queue.go), carrying the shared otelresource.Build resource (identical to the TracerProvider's
// and MeterProvider's, so logs, spans and metrics agree on service.version). It returns the
// provider — from which callers obtain a log.Logger for the audit emitter —
// and a shutdown that sends what waits, for as long as its context lasts, and
// counts the rest. Give it a deadline: without one it lasts as long as the
// collector is away.
//
// When the gate is off it returns (nil, no-op, nil): the caller gets a nil
// provider and the audit emitter is a no-op (off-path byte-identical).
func Setup(ctx context.Context, build string) (*sdklog.LoggerProvider, ShutdownFunc, error) {
	noop := func(context.Context) error { return nil }

	if !logsEnabled() {
		return nil, noop, nil
	}

	// otlploghttp reads the standard OTLP variables from the environment
	// itself, but an option beats them. So the general endpoint is given as an
	// option (SignalEndpointURL: a bare base gets /v1/logs, a full URL is kept),
	// except when the logs have an address of their own: then no option is
	// given and the exporter applies EnvOTLPLogsEndpoint as the OTLP spec says,
	// as it is ("/" when the URL has no path), http or https by its scheme.
	// Empty counts as not set, for the exporter too.
	//
	// The queue repeats a request that has to be repeated (queue.go), so the
	// exporter does not repeat it too.
	opts := []otlploghttp.Option{otlploghttp.WithRetry(otlploghttp.RetryConfig{Enabled: false})}
	if env.String(EnvOTLPLogsEndpoint, "") == "" {
		if ep := env.String(EnvOTLPEndpoint, ""); ep != "" {
			opts = append(opts, otlploghttp.WithEndpointURL(otelresource.SignalEndpointURL(ep, otelresource.LogsPath)))
		}
	}

	exp, err := otlploghttp.New(ctx, opts...)
	if err != nil {
		return nil, noop, err
	}

	// 1.12.4 — the shared resource (internal/otelresource), so the audit
	// LogRecord and the spans it correlates to carry byte-identical
	// resource attributes rather than two copies of one literal that
	// happen to agree.
	res, err := otelresource.Build(ctx, build, kubeutil.ServiceAccountNamespace)
	if err != nil {
		return nil, noop, err
	}

	lp := newProvider(exp, sdklog.WithResource(res))
	return lp, lp.Shutdown, nil
}
