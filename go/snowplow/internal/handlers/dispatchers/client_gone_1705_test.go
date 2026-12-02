package dispatchers

// client_gone_1705_test.go — #1705: a client that goes away mid-request is not
// a failure. Through the real Widgets() /call handler (the h1 harness, cache ON,
// a real watcher), wrapped in the real server tracing handler:
//
//   - the client cancels mid-resolve → 499, no ERROR/WARN line, one DEBUG line
//     with reason client_canceled, nothing in L1, and the server span carries
//     http.response.status_code=499 as an INT with status Unset;
//   - a real jq type error still logs its class with "(got …)" at ERROR and
//     answers 500 (span status Error);
//   - snowplow's own page-budget deadline still answers 504 (span Error).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itchyny/gojq"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// c1705Records collects every record a handler logs.
type c1705Records struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (c *c1705Records) Enabled(context.Context, slog.Level) bool { return true }
func (c *c1705Records) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recs = append(c.recs, r.Clone())
	return nil
}
func (c *c1705Records) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *c1705Records) WithGroup(string) slog.Handler      { return c }

// loud is every WARN-or-above line, rendered "LEVEL msg k=v ...".
func (c *c1705Records) loud() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, r := range c.recs {
		if r.Level < slog.LevelWarn {
			continue
		}
		var b strings.Builder
		b.WriteString(r.Level.String() + " " + r.Message)
		r.Attrs(func(a slog.Attr) bool { b.WriteString(" " + a.Key + "=" + a.Value.String()); return true })
		out = append(out, b.String())
	}
	return out
}

func (c *c1705Records) debugWithReason(reason string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, r := range c.recs {
		if r.Level != slog.LevelDebug {
			continue
		}
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "reason" && a.Value.String() == reason {
				n++
			}
			return true
		})
	}
	return n
}

// c1705RealTypeError is a real gojq runtime error (keys on a string).
func c1705RealTypeError(t *testing.T) error {
	t.Helper()
	q, err := gojq.Parse(`keys`)
	if err != nil {
		t.Fatal(err)
	}
	v, _ := q.Run("a-string-value").Next()
	e, ok := v.(error)
	if !ok {
		t.Fatal("expected a gojq runtime error")
	}
	return e
}

type c1705Result struct {
	code    int
	loud    []string
	debug   int
	cached  bool
	resolve int
	spans   []sdktrace.ReadOnlySpan
}

// c1705Serve runs one widget /call. resolve runs in place of widgets.Resolve
// and receives the request's cancel func; cancelled=true makes the client
// leave before it returns.
func c1705Serve(t *testing.T, resolve func(cancel context.CancelFunc) error) c1705Result {
	return c1705ServeWith(t, false, resolve)
}

// c1705ServeWith is c1705Serve; expired=true gives the request an already
// EXPIRED deadline instead of a cancel func (the request's own deadline is not
// a client leaving).
func c1705ServeWith(t *testing.T, expired bool, resolve func(cancel context.CancelFunc) error) c1705Result {
	t.Helper()
	h1BuildWatcher(t)
	rec := &c1705Records{}
	base := xcontext.BuildContext(h1ReqCtx(h1User), xcontext.WithLogger(slog.New(rec)))
	reqCtx, cancel := context.WithCancel(base)
	if expired {
		cancel() // release the unused cancel ctx, then use a deadline ctx instead
		reqCtx, cancel = context.WithDeadline(base, time.Now().Add(-time.Second))
	}
	defer cancel()

	cr := h1WidgetUnstructured(map[string]any{})
	key, handle, _ := a548WidgetKey(reqCtx, cr, nil)
	if handle == nil || key == "" {
		t.Fatalf("PRECONDITION: live widgets key/handle expected")
	}
	n := 0
	restore := installWidgetFakes(t, cr, func() bool { return true },
		func(context.Context, widgets.ResolveOptions) (*widgets.Widget, error) {
			n++
			if err := resolve(cancel); err != nil {
				return nil, err
			}
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "Panel", "metadata": map[string]any{"name": "w"}, "status": map[string]any{}}}, nil
		})
	defer restore()

	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	mux := http.NewServeMux()
	mux.Handle("GET /call", Widgets())
	srv := tracing.NewServerHandler(mux, mux)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(reqCtx))
	_, cached := handle.Get(key)
	return c1705Result{code: w.Code, loud: rec.loud(), debug: rec.debugWithReason("client_canceled"),
		cached: cached, resolve: n, spans: sr.Ended()}
}

func c1705StatusAttr(t *testing.T, s sdktrace.ReadOnlySpan) (attribute.Value, bool) {
	t.Helper()
	for _, a := range s.Attributes() {
		if string(a.Key) == "http.response.status_code" {
			return a.Value, true
		}
	}
	return attribute.Value{}, false
}

func TestIssue1705_ClientGoneMidResolve_Is499_NoFailureLines_NoPut(t *testing.T) {
	// A jq evaluation cut by the request's cancellation: what the resolver
	// returns, sanitized as widgetDataTemplate does.
	got := c1705Serve(t, func(cancel context.CancelFunc) error {
		cancel()
		return fmt.Errorf("unable to resolve widgetDataTemplate: %w", jqsupport.SanitizeError(context.Canceled))
	})
	if got.code != 499 {
		t.Fatalf("#1705 RED: a client-gone /call answered %d, want 499", got.code)
	}
	if len(got.loud) != 0 {
		t.Fatalf("#1705 RED: a cancelled request logged WARN/ERROR lines: %q", got.loud)
	}
	if got.debug != 1 {
		t.Fatalf("want exactly one DEBUG line with reason client_canceled, got %d", got.debug)
	}
	if got.cached {
		t.Fatalf("#1705 RED: a cancelled resolve was stored in L1")
	}
	if len(got.spans) != 1 {
		t.Fatalf("want one server span, got %d", len(got.spans))
	}
	sp := got.spans[0]
	v, ok := c1705StatusAttr(t, sp)
	if !ok || v.Type() != attribute.INT64 || v.AsInt64() != 499 {
		t.Fatalf("span http.response.status_code = %v (present=%v), want INT 499", v, ok)
	}
	if sp.Status().Code != codes.Unset {
		t.Fatalf("span status = %v, want Unset (4xx server span)", sp.Status().Code)
	}
}

// Even a resolve that answers without an error (the UAF cut by the cancel
// empties its list and carries on) must not reach a cache.
func TestIssue1705_ClientGoneButResolveSucceeded_NothingStored(t *testing.T) {
	got := c1705Serve(t, func(cancel context.CancelFunc) error { cancel(); return nil })
	if got.code != 499 || got.cached || len(got.loud) != 0 {
		t.Fatalf("code=%d cached=%v loud=%q, want 499, not cached, silent", got.code, got.cached, got.loud)
	}
}

// Control: the same harness, client present, a clean resolve is stored.
func TestIssue1705_Control_CleanResolveIsStored(t *testing.T) {
	got := c1705Serve(t, func(context.CancelFunc) error { return nil })
	if got.code != http.StatusOK || !got.cached {
		t.Fatalf("PRECONDITION: code=%d cached=%v, a clean resolve must be 200 and stored", got.code, got.cached)
	}
}

// A real jq type error is a failure: it logs its class with the jq types, at
// ERROR, and answers 500; the span ends in Error.
func TestIssue1705_RealJQTypeError_StillLoggedAndIs500(t *testing.T) {
	typeErr := c1705RealTypeError(t)
	got := c1705Serve(t, func(context.CancelFunc) error {
		return fmt.Errorf("unable to resolve widgetDataTemplate: %w", jqsupport.SanitizeError(typeErr))
	})
	if got.code != http.StatusInternalServerError {
		t.Fatalf("code=%d, want 500", got.code)
	}
	joined := strings.Join(got.loud, "\n")
	if !strings.Contains(joined, "ERROR unable to resolve widget") || !strings.Contains(joined, "(got string)") ||
		!strings.Contains(joined, "iteratorError") && !strings.Contains(joined, "funcTypeError") && !strings.Contains(joined, "TypeError") {
		t.Fatalf("the real type error must log its class with (got …) at ERROR, got %q", got.loud)
	}
	if strings.Contains(joined, "a-string-value") {
		t.Fatalf("the evaluated value reached the log: %q", got.loud)
	}
	if got.debug != 0 || got.cached {
		t.Fatalf("debug=%d cached=%v", got.debug, got.cached)
	}
	if len(got.spans) != 1 || got.spans[0].Status().Code != codes.Error {
		t.Fatalf("a 500 span must end in Error: %v", got.spans)
	}
}

// Snowplow's own deadline is not the client's cancel: the request context is
// alive, the failure is the typed 504 the page budget's exhaustion produces
// (credhttp.BudgetStatus, stage_failure.go), and it keeps that path; the span
// ends in Error.
func TestIssue1705_OwnPageBudgetDeadline_Stays504(t *testing.T) {
	own := i853StatusErr(http.StatusGatewayTimeout, "Timeout", "the page budget ended the exchange")
	got := c1705Serve(t, func(context.CancelFunc) error {
		return fmt.Errorf("resolve apiRef: %w", own)
	})
	if got.code != http.StatusGatewayTimeout {
		t.Fatalf("own deadline answered %d, want 504", got.code)
	}
	if got.debug != 0 {
		t.Fatalf("own deadline logged client_canceled")
	}
	v, ok := c1705StatusAttr(t, got.spans[0])
	if !ok || v.Type() != attribute.INT64 || v.AsInt64() != 504 || got.spans[0].Status().Code != codes.Error {
		t.Fatalf("span status_code=%v present=%v status=%v, want INT 504 and Error", v, ok, got.spans[0].Status().Code)
	}
}

// A page-budget exhaustion that is NOT a cancelled request is never taken for
// one by the classifier (it matches DeadlineExceeded, never Canceled).
func TestIssue1705_PageBudgetErrorIsNotAClientCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	be := fmt.Errorf("x: %w", &pagebudget.ExhaustedError{})
	if restactionsapi.ClientCanceled(ctx, be) {
		t.Fatalf("a page-budget exhaustion was classified as a client cancel")
	}
	if !restactionsapi.ClientCanceled(ctx, fmt.Errorf("y: %w", context.Canceled)) {
		t.Fatalf("a context.Canceled under a cancelled ctx must be a client cancel")
	}
	if restactionsapi.ClientCanceled(context.Background(), context.Canceled) {
		t.Fatalf("a context.Canceled under a live ctx is not this request's cancel")
	}
}

// Review B2: the request's own DEADLINE expiring is not a client leaving. A real
// error under an expired deadline is a failure: ERROR logged, 5xx, no 499, no
// client_canceled line (RequestCanceled must be context.Canceled, not any Err).
func TestIssue1705_ExpiredDeadlineIsNotAClientCancel(t *testing.T) {
	typeErr := c1705RealTypeError(t)
	got := c1705ServeWith(t, true, func(context.CancelFunc) error {
		return fmt.Errorf("unable to resolve widgetDataTemplate: %w", jqsupport.SanitizeError(typeErr))
	})
	if got.code == 499 || got.code < 500 {
		t.Fatalf("an expired deadline answered %d, want a 5xx and never 499", got.code)
	}
	if got.debug != 0 {
		t.Fatalf("an expired deadline logged client_canceled")
	}
	joined := strings.Join(got.loud, "\n")
	if !strings.Contains(joined, "ERROR unable to resolve widget") {
		t.Fatalf("a real error under an expired deadline must still log at ERROR, got %q", got.loud)
	}
	if len(got.spans) != 1 || got.spans[0].Status().Code != codes.Error {
		t.Fatalf("span must end in Error")
	}
	if got.cached {
		t.Fatalf("a failed resolve was cached")
	}
}

// The dispatched-CR read (fetchObjectFn) runs before the resolve: a read cut by
// the client leaving answers 499 with no ERROR line, on both handlers; with the
// client present the read's own error is answered as before.
func TestIssue1705_CRFetchCutByClientLeaving_Is499(t *testing.T) {
	for _, h := range []struct {
		name string
		mk   func() http.Handler
	}{{"widgets", Widgets}, {"restactions", RESTAction}} {
		for _, cancelled := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cancelled=%v", h.name, cancelled), func(t *testing.T) {
				h1BuildWatcher(t)
				rec := &c1705Records{}
				ctx := xcontext.BuildContext(h1ReqCtx(h1User), xcontext.WithLogger(slog.New(rec)))
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				if cancelled {
					cancel()
				}
				restore := setFetchObjectForTest(func(*http.Request) objects.Result {
					return objects.Result{Err: response.New(http.StatusInternalServerError, errors.New("read failed"))}
				})
				defer restore()
				w := httptest.NewRecorder()
				h.mk().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
				if cancelled {
					if w.Code != 499 || len(rec.loud()) != 0 || rec.debugWithReason("client_canceled") != 1 {
						t.Fatalf("code=%d loud=%q debug=%d, want 499, silent, one client_canceled", w.Code, rec.loud(), rec.debugWithReason("client_canceled"))
					}
					return
				}
				if w.Code != http.StatusInternalServerError {
					t.Fatalf("control: code=%d, want the read's own 500", w.Code)
				}
			})
		}
	}
}
