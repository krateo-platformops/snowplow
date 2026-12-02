package tracing_test

// work_origin_1260_test.go — #1260: every record carries work_origin, the one
// closed-set value the driver's root stamped on the ctx (package workorigin),
// added by the decorator the way trace_id is. No call site names it.

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/tracing"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func origin1260(t *testing.T, log *slog.Logger, buf *bytes.Buffer, ctx context.Context) map[string]any {
	t.Helper()
	buf.Reset()
	log.WarnContext(ctx, "m", slog.String("k", "v"))
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("not one JSON object: %v: %s", err, buf.String())
	}
	return rec
}

func TestWorkOrigin1260_EveryOriginIsOnTheRecord(t *testing.T) {
	var buf bytes.Buffer
	base := slog.New(tracing.NewTraceCorrelationHandler(slog.NewJSONHandler(&buf, nil)))
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	spanCtx, span := tp.Tracer("t1260").Start(context.Background(), "s")
	t.Cleanup(func() { span.End() })

	loggers := map[string]*slog.Logger{
		"plain":   base,
		"with":    base.With("a", 1),
		"grouped": base.WithGroup("g").With("a", 1),
	}
	for _, o := range workorigin.All {
		for name, log := range loggers {
			for _, withSpan := range []bool{false, true} {
				ctx := context.Background()
				if withSpan {
					ctx = spanCtx
				}
				if o != workorigin.Unknown {
					ctx = workorigin.Stamp(ctx, o)
				}
				rec := origin1260(t, log, &buf, ctx)
				if rec["work_origin"] != o {
					t.Errorf("logger=%s span=%v: work_origin=%v, want %s (top level, even on a derived logger): %v", name, withSpan, rec["work_origin"], o, rec)
				}
			}
		}
	}
}

func TestWorkOrigin1260_AnUnmarkedRecordReadsUnknown(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(tracing.NewTraceCorrelationHandler(slog.NewJSONHandler(&buf, nil)))
	if rec := origin1260(t, log, &buf, context.Background()); rec["work_origin"] != "unknown" {
		t.Fatalf("work_origin=%v, want unknown: %v", rec["work_origin"], rec)
	}
	buf.Reset()
	log.Warn("no ctx at all")
	if !bytes.Contains(buf.Bytes(), []byte(`"work_origin":"unknown"`)) {
		t.Fatalf("a context-less line must read unknown: %s", buf.String())
	}
}

func TestWorkOrigin1260_TheFieldIsAClosedSetWithNoIdentity(t *testing.T) {
	want := []string{"unknown", "customer", "background", "prewarm-path", "refresher", "cohort-seed", "prewarm-engine-boot", "prewarm-reseed", "d2-stale-replace"}
	if !slices.Equal(workorigin.All[:], want) {
		t.Fatalf("the closed set changed: %v (a new origin is a docs + dashboard decision, edit this list with it)", workorigin.All)
	}
	// An origin outside the set (a name carrying an identity, say) is dropped,
	// never echoed into the log.
	ctx := workorigin.Stamp(context.Background(), "alice@example.com")
	if got := workorigin.From(ctx); got != workorigin.Unknown {
		t.Fatalf("a value outside the closed set reached the ctx: %q", got)
	}
}
