package otelresource

import (
	"log/slog"
	"net/url"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"

	"github.com/krateo-platformops/snowplow/internal/redact"
)

// OTLP/HTTP per-signal paths (OTLP spec, "OTLP/HTTP Request").
const (
	TracesPath  = "/v1/traces"
	MetricsPath = "/v1/metrics"
	LogsPath    = "/v1/logs"
)

// SignalEndpointURL turns the shared OTEL_EXPORTER_OTLP_ENDPOINT base URL into
// the URL one signal's exporter must post to, for use with the exporters'
// WithEndpointURL option.
//
// WHY (#596). WithEndpointURL does NOT append the signal path, and since
// otlptracehttp v1.45.0 a URL with no path is taken literally: the exporter
// posts to "/". The chart's value is a bare base, http://$(HOST_IP):4318, so
// every span batch went to http://<node>:4318/ and the collector answered 404
// (reproduced against the shipped binary). The metrics exporter, still on
// v1.44.0, defaulted an empty path to /v1/metrics, which is why metrics
// arrived over the same endpoint while traces never did. The OTLP spec says a
// signal path is appended to the generic endpoint, so an empty or "/" path
// gets signalPath. An explicit non-root path is kept as-is, so an operator
// who already wrote the full signal URL is not double-suffixed.
//
// An unparseable value is returned unchanged; the exporter reports it.
func SignalEndpointURL(raw, signalPath string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = signalPath
	}
	return u.String()
}

// InstallErrorHandler routes OTel SDK/exporter errors (a rejected export, an
// unreachable collector) to log at WARN.
//
// WHY (#596). OTel's default handler calls log.Print. main routes the std
// "log" package through slog (slog.SetDefault), which emits log.Print at INFO,
// and the chart ships LOG_LEVEL=warn — so every export failure was discarded.
// That is why 7 days of a 404 on every span batch left zero log lines. An
// export failure is a failure, not work, so WARN is its level.
//
// The error's own text is not logged: the exporters copy the collector's answer
// into it (redact.ExportErr).
//
// The SDK's own logger goes the same way. Some losses reach only that one: a full
// queue of the SDK's (spans; the audit records have their own, logging/queue.go) drops its oldest records and says so as a warning, which the SDK's default
// logger never prints.
func InstallErrorHandler(log *slog.Logger) {
	if log == nil {
		return
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		// log-ctx-waiver: worker: the OTel SDK calls this from its export goroutines, with no context
		log.Warn("otel export/sdk error", redact.ExportErr(err))
	}))
	otel.SetLogger(logr.New(sdkLog{log}))
}

// sdkLog is the SDK's own logger: its warnings and errors at WARN, nothing below.
// The SDK's text is a constant and is logged, and so is a value that is a number.
// Any other value can be a name or a setting and is not.
type sdkLog struct{ log *slog.Logger }

// sdkWarning is the SDK's level of a warning; information and debug are above it.
const sdkWarning = 1

func (sdkLog) Init(logr.RuntimeInfo) {}

func (sdkLog) Enabled(level int) bool { return level <= sdkWarning }

func (l sdkLog) Info(_ int, msg string, keysAndValues ...any) {
	log := l.log.With(slog.String("what", msg))
	for i := 0; i+1 < len(keysAndValues); i += 2 {
		key, ok := keysAndValues[i].(string)
		if !ok {
			continue
		}
		switch n := keysAndValues[i+1].(type) {
		case int:
			log = log.With(slog.Int(key, n))
		case int64:
			log = log.With(slog.Int64(key, n))
		case uint64:
			log = log.With(slog.Uint64(key, n))
		}
	}
	// log-ctx-waiver: worker: the OTel SDK calls this from its export goroutines, with no context
	log.Warn("otel sdk warning")
}

func (l sdkLog) Error(err error, msg string, _ ...any) {
	// log-ctx-waiver: worker: the OTel SDK calls this from its export goroutines, with no context
	l.log.Warn("otel sdk error", slog.String("what", msg), redact.ExportErr(err))
}

func (l sdkLog) WithValues(...any) logr.LogSink { return l }

func (l sdkLog) WithName(string) logr.LogSink { return l }
