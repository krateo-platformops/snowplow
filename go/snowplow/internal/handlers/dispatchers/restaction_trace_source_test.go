package dispatchers

// restaction_trace_source_test.go — the real customer path marks its resolve as
// a customer's. snowplow.restaction.source reads "customer" only from the marker
// api.WithCustomerResolve, which the RESTAction and widgets /call handlers set;
// a handler that drops it makes its spans read "unknown". Driven through the REAL
// handlers on the #443 harness (as issue709_stage_upstream_status_test.go does),
// inside a recording server span.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"github.com/krateo-platformops/snowplow/internal/tracing"
)

// recordTracing installs a recording provider and the tracing gate, restoring both.
func recordTracing(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	restore := tracing.SetActiveForTest(true)
	t.Cleanup(func() {
		restore()
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})
	return sr
}

func resolveSource(t *testing.T, sr *tracetest.SpanRecorder) string {
	t.Helper()
	var got []string
	for _, s := range sr.Ended() {
		if s.Name() != api.SpanRestactionResolve {
			continue
		}
		for _, kv := range s.Attributes() {
			if kv.Key == attribute.Key("snowplow.restaction.source") {
				got = append(got, kv.Value.AsString())
			}
		}
	}
	if len(got) != 1 {
		t.Fatalf("want exactly one %s span with a source, got %v", api.SpanRestactionResolve, got)
	}
	return got[0]
}

func TestRestactionTraceSource_RESTActionCallHandlerIsCustomer(t *testing.T) {
	f := in443Setup(t)
	sr := recordTracing(t)
	ctx, server := otel.Tracer("test").Start(in443Ctx(f, psAlice), "server")
	serveStored(t, f, ctx, in443RA("trace-source", ".target", targetStage()))
	server.End()
	if got := resolveSource(t, sr); got != "customer" {
		t.Fatalf("the RESTAction /call handler's resolve reads source %q, want customer", got)
	}
}

func TestRestactionTraceSource_WidgetsCallHandlerIsCustomer(t *testing.T) {
	ra := &unstructured.Unstructured{Object: in443RA("trace-source", ".target", targetStage())}
	f := in443Setup(t, ra)
	i709SyncRESTActionInformer(t)
	sr := recordTracing(t)
	ctx, server := otel.Tracer("test").Start(in443Ctx(f, psAlice), "server")

	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version, "kind": "Panel",
			"metadata": map[string]any{"name": "trace-widget", "namespace": h1NS},
			"spec":     map[string]any{"apiRef": map[string]any{"name": "trace-source", "namespace": h1NS}},
		}}}
	})
	// The widget's apiRef resolve runs in process under the handler's ctx.
	r2 := setWidgetsResolveForTest(func(ctx context.Context, _ widgets.ResolveOptions) (*widgets.Widget, error) {
		_, err := apiref.Resolve(ctx, apiref.ResolveOptions{
			RC: &rest.Config{Host: f.srv.URL}, ApiRef: i431ApiRef("trace-source"), AuthnNS: psAuthnNS,
		})
		return nil, err
	})
	r3 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer func() { r3(); r2(); r1() }()
	(&widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: f.srv.URL}}).ServeHTTP(httptest.NewRecorder(),
		httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	server.End()
	if got := resolveSource(t, sr); got != "customer" {
		t.Fatalf("the widgets /call handler's apiRef resolve reads source %q, want customer", got)
	}
}
