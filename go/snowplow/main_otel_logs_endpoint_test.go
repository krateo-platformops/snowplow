//go:build !(js && wasm)

package main

// main_otel_logs_endpoint_test.go — OTEL_EXPORTER_OTLP_LOGS_ENDPOINT gives the
// audit records an address of their own. Each arm runs the real Setup functions
// main calls against real local HTTP receivers and looks at what arrived where.
// RED before the change: the general endpoint, given as an option, beat the
// variable, so every arm that sets it found its records at the general address.

import (
	"context"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/logging"
	"github.com/krateo-platformops/snowplow/internal/metrics"
	"github.com/krateo-platformops/snowplow/internal/tracing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// pathReceiver accepts every request and records its path.
type pathReceiver struct {
	srv   *httptest.Server
	mu    sync.Mutex
	paths []string
}

func newPathReceiver(t *testing.T, start func(http.Handler) *httptest.Server) *pathReceiver {
	t.Helper()
	r := &pathReceiver{}
	r.srv = start(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.paths = append(r.paths, req.URL.Path)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// got returns the distinct paths requested, sorted.
func (r *pathReceiver) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := slices.Clone(r.paths)
	slices.Sort(out)
	return slices.Compact(out)
}

func (r *pathReceiver) want(t *testing.T, who string, paths ...string) {
	t.Helper()
	if got := r.got(); !slices.Equal(got, paths) {
		t.Errorf("the %s address got requests for %q, want %q", who, got, paths)
	}
}

// otelLogsOn clears every OTEL_ variable and turns the logs on.
func otelLogsOn(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "OTEL_") {
			t.Setenv(k, "") // restores the value after the test
			os.Unsetenv(k)
		}
	}
	t.Setenv(logging.EnvLogsEnabled, "true")
}

// sendOneLog sends one record through logging.Setup's provider.
func sendOneLog(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lp, shutdown, err := logging.Setup(ctx, "test")
	if err != nil || lp == nil {
		t.Fatalf("logging.Setup: provider %v, error %v", lp != nil, err)
	}
	var rec otellog.Record
	rec.SetBody(attribute.StringValue("logs-endpoint"))
	lp.Logger("logs-endpoint").Emit(ctx, rec)
	if err := shutdown(ctx); err != nil {
		t.Errorf("the record was not delivered: %v", err)
	}
}

func TestLogsEndpoint_OnlyTheGeneralAddress(t *testing.T) {
	for _, suffix := range []string{"", "/", "/v1/logs"} {
		t.Run("general"+suffix, func(t *testing.T) {
			otelLogsOn(t)
			general := newPathReceiver(t, httptest.NewServer)
			t.Setenv(logging.EnvOTLPEndpoint, general.srv.URL+suffix)
			sendOneLog(t)
			general.want(t, "general", "/v1/logs")
		})
	}
}

// Empty is not set. The general address has a trailing slash or a full path,
// where the exporter's own reading of it (//v1/logs, /v1/logs/v1/logs) differs
// from ours: the arm sees which of the two was used.
func TestLogsEndpoint_EmptyCountsAsNotSet(t *testing.T) {
	for _, suffix := range []string{"/", "/v1/logs"} {
		t.Run("general"+suffix, func(t *testing.T) {
			otelLogsOn(t)
			general := newPathReceiver(t, httptest.NewServer)
			t.Setenv(logging.EnvOTLPEndpoint, general.srv.URL+suffix)
			t.Setenv(logging.EnvOTLPLogsEndpoint, "")
			sendOneLog(t)
			general.want(t, "general", "/v1/logs")
		})
	}
}

// The logs address is used as it is: a URL without a path means "/", and no
// /v1/logs is added to any other.
func TestLogsEndpoint_ItsOwnAddressIsUsedAsItIs(t *testing.T) {
	for suffix, path := range map[string]string{
		"": "/", "/": "/", "/v1/logs": "/v1/logs", "/ingest/audit": "/ingest/audit", "/ingest/": "/ingest/",
	} {
		t.Run("logs"+suffix, func(t *testing.T) {
			otelLogsOn(t)
			general, own := newPathReceiver(t, httptest.NewServer), newPathReceiver(t, httptest.NewServer)
			t.Setenv(logging.EnvOTLPEndpoint, general.srv.URL)
			t.Setenv(logging.EnvOTLPLogsEndpoint, own.srv.URL+suffix)
			sendOneLog(t)
			own.want(t, "logs", path)
			general.want(t, "general")
		})
	}
}

// The scheme of the logs address decides about TLS, not the general one's.
func TestLogsEndpoint_HTTPSWithAGeneralHTTPAddress(t *testing.T) {
	otelLogsOn(t)
	general, own := newPathReceiver(t, httptest.NewServer), newPathReceiver(t, httptest.NewTLSServer)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: own.srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_CERTIFICATE", ca)
	t.Setenv(logging.EnvOTLPEndpoint, general.srv.URL)
	t.Setenv(logging.EnvOTLPLogsEndpoint, own.srv.URL+"/v1/logs")
	sendOneLog(t)
	own.want(t, "logs", "/v1/logs")
	general.want(t, "general")
}

func TestLogsEndpoint_TracesAndMetricsStayOnTheGeneralAddress(t *testing.T) {
	otelLogsOn(t)
	general, own := newPathReceiver(t, httptest.NewServer), newPathReceiver(t, httptest.NewServer)
	t.Setenv("OTEL_ENABLED", "true")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv(logging.EnvOTLPEndpoint, general.srv.URL)
	t.Setenv(logging.EnvOTLPLogsEndpoint, own.srv.URL+"/v1/logs")
	t.Cleanup(func() { // leave no SDK provider behind for other tests
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		tracing.SetActiveForTest(false)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stopTraces, err := tracing.Setup(ctx, "test")
	if err != nil {
		t.Fatalf("tracing.Setup: %v", err)
	}
	stopMetrics, err := metrics.Setup(ctx, "test")
	if err != nil {
		t.Fatalf("metrics.Setup: %v", err)
	}
	_, span := otel.Tracer("logs-endpoint").Start(ctx, "logs-endpoint")
	span.End()
	sendOneLog(t)
	if err := stopTraces(ctx); err != nil {
		t.Errorf("the span was not delivered: %v", err)
	}
	if err := stopMetrics(ctx); err != nil {
		t.Errorf("the metrics were not delivered: %v", err)
	}
	general.want(t, "general", "/v1/metrics", "/v1/traces")
	own.want(t, "logs", "/v1/logs")
}
