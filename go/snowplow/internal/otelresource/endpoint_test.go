package otelresource

import (
	"bytes"
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/stdr"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// restoreSDKLogger puts the SDK's own default back (internal/global: stdr over a
// stderr log.Logger).
func restoreSDKLogger(t *testing.T) {
	t.Helper()
	t.Cleanup(func() { otel.SetLogger(stdr.New(log.New(os.Stderr, "", log.LstdFlags|log.Lshortfile))) })
}

// heldExporter takes the first export and keeps it until held is closed.
type heldExporter struct {
	first    sync.Once
	exported chan struct{}
	held     chan struct{}
}

func (e *heldExporter) Export(context.Context, []sdklog.Record) error {
	e.first.Do(func() {
		close(e.exported)
		<-e.held
	})
	return nil
}
func (*heldExporter) Shutdown(context.Context) error   { return nil }
func (*heldExporter) ForceFlush(context.Context) error { return nil }

// TestInstallErrorHandler_DroppedRecordsAreSaid: a full queue drops its oldest
// records, and the SDK says so to its own logger only, as a warning. It must reach
// the log at the level the chart ships, with the number.
func TestInstallErrorHandler_DroppedRecordsAreSaid(t *testing.T) {
	prev := otel.GetErrorHandler()
	t.Cleanup(func() { otel.SetErrorHandler(prev) })
	restoreSDKLogger(t)
	var out bytes.Buffer // read after Shutdown only
	InstallErrorHandler(slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelWarn})))

	exp := &heldExporter{exported: make(chan struct{}), held: make(chan struct{})}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(exp,
		sdklog.WithMaxQueueSize(2), sdklog.WithExportMaxBatchSize(1), sdklog.WithExportInterval(time.Hour))))
	emit := func(n int) {
		for range n {
			lp.Logger("test").Emit(context.Background(), otellog.Record{})
		}
	}
	emit(1)
	<-exp.exported // the queue is empty, and nothing leaves it until held is closed
	emit(5)        // two wait, three are dropped
	close(exp.held)
	if err := lp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); strings.Count(got, "dropped log records") != 1 || !strings.Contains(got, `"level":"WARN","msg":"otel sdk warning","what":"dropped log records","dropped":3`) {
		t.Errorf("RED: three records were dropped, and the log says: %q", got)
	}
}

// TestSDKLog_SaysNoValueThatCanBeAName: of what the SDK adds to its texts, only
// numbers are logged; nothing below a warning is.
func TestSDKLog_SaysNoValueThatCanBeAName(t *testing.T) {
	var out bytes.Buffer
	l := logr.New(sdkLog{slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	l.V(4).Info("information", "count", 1)
	if out.Len() != 0 {
		t.Errorf("RED: information is logged: %s", out.String())
	}
	l.WithName("person-a").WithValues("name", "person-a").V(1).Info("a warning", "name", "person-a", "count", 7, "odd")
	l.Error(errors.New("cannot read person-a"), "an error", "value", "person-a")
	got := out.String()
	for _, want := range []string{`"what":"a warning","count":7`, `"what":"an error"`} {
		if !strings.Contains(got, want) {
			t.Errorf("RED: no %s in %s", want, got)
		}
	}
	if strings.Contains(got, "person-a") {
		t.Errorf("RED: a value of the SDK's is logged: %s", got)
	}
}

func TestSignalEndpointURL(t *testing.T) {
	cases := []struct {
		raw, path, want string
	}{
		// The chart's shape (#596): bare base → signal path appended.
		{"http://10.156.0.51:4318", TracesPath, "http://10.156.0.51:4318/v1/traces"},
		{"http://10.156.0.51:4318/", TracesPath, "http://10.156.0.51:4318/v1/traces"},
		{"http://10.156.0.51:4318", MetricsPath, "http://10.156.0.51:4318/v1/metrics"},
		{"http://10.156.0.51:4318", LogsPath, "http://10.156.0.51:4318/v1/logs"},
		{"https://otel.example:4318", TracesPath, "https://otel.example:4318/v1/traces"},
		// An explicit non-root path is the operator's choice — kept verbatim.
		{"http://c:4318/v1/traces", TracesPath, "http://c:4318/v1/traces"},
		{"http://c:4318/custom/ingest", TracesPath, "http://c:4318/custom/ingest"},
		// Not a URL with a host: unchanged, the exporter reports it.
		{"otel-collector:4318", TracesPath, "otel-collector:4318"},
		{"::bad", TracesPath, "::bad"},
	}
	for _, c := range cases {
		if got := SignalEndpointURL(c.raw, c.path); got != c.want {
			t.Errorf("SignalEndpointURL(%q, %q) = %q; want %q", c.raw, c.path, got, c.want)
		}
	}
}

// TestF596_ExportErrorsAreNotSwallowedAtWarn pins the second half of #596:
// seven days of a 404 on every span batch left ZERO log lines.
//
// Arm 1 (mechanism): OTel's default handler log.Print()s; once main routes the
// std log package through slog (slog.SetDefault) that becomes an INFO record,
// and at the chart's LOG_LEVEL=warn it is dropped.
// Arm 2 (fix): with InstallErrorHandler the same otel.Handle surfaces at WARN.
// Mutation: make InstallErrorHandler a no-op and arm 2 fails.
func TestF596_ExportErrorsAreNotSwallowedAtWarn(t *testing.T) {
	restoreSDKLogger(t)
	prevDefault := slog.Default()
	prevHandler := otel.GetErrorHandler()
	prevFlags, prevOut := log.Flags(), log.Writer()
	t.Cleanup(func() {
		slog.SetDefault(prevDefault)
		otel.SetErrorHandler(prevHandler)
		log.SetFlags(prevFlags)
		log.SetOutput(prevOut)
	})

	var buf bytes.Buffer
	warnLogger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	slog.SetDefault(warnLogger) // exactly what main does

	exportErr := errors.New("traces export: failed to send to http://h:4318/: 404 Not Found")

	// Arm 1: the std log path the default OTel handler uses is dropped.
	log.Print(exportErr)
	if buf.Len() != 0 {
		t.Fatalf("mechanism changed: a log.Print after slog.SetDefault reached a WARN handler: %s", buf.String())
	}

	// Arm 2: the installed handler surfaces it at WARN.
	InstallErrorHandler(warnLogger)
	otel.Handle(exportErr)
	out := buf.String()
	if !strings.Contains(out, `"level":"WARN"`) || !strings.Contains(out, "404 Not Found") {
		t.Fatalf("otel.Handle did not produce a WARN record carrying the export error; got: %q", out)
	}

	// Arm 3: the collector's answer, which can quote what was sent, stays out.
	buf.Reset()
	otel.Handle(errors.New("failed to send to http://h:4318/v1/logs: 400 Bad Request (body: cannot store person-a)"))
	if out := buf.String(); !strings.Contains(out, "answered 400 Bad Request") || strings.Contains(out, "person-a") {
		t.Fatalf("want the code and not the collector's text; got: %q", out)
	}
}
