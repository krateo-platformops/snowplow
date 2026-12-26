package handlers

// plurals_client_left_2024_test.go — #2024: /api-info/names asks nothing for a
// caller that left before the kind is looked up. That is no failure of snowplow:
// 499 and no body as on /call, no WARN or ERROR line, and a server span that is
// not in error. Real handler, real discovery client, real server tracing handler.

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/tracing"
)

// lines2024 collects what the handler logs.
type lines2024 struct {
	mu             sync.Mutex
	loud, canceled int
}

func (l *lines2024) Enabled(context.Context, slog.Level) bool { return true }
func (l *lines2024) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *lines2024) WithGroup(string) slog.Handler            { return l }
func (l *lines2024) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.Level >= slog.LevelWarn {
		l.loud++
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "reason" && a.Value.String() == "client_canceled" {
			l.canceled++
		}
		return true
	})
	return nil
}

func TestIssue2024_Names_ACallerThatLeftIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name           string
		before, during bool // when the caller leaves
		discovery      int
		code, asked    int
		canceled       int
		span           codes.Code
	}{
		{"leaves before the lookup", true, false, http.StatusOK, 499, 0, 1, codes.Unset},
		{"leaves during a lookup that fails", false, true, http.StatusInternalServerError, 499, 1, 1, codes.Unset},
		{"CONTROL: stays, the lookup fails", false, false, http.StatusInternalServerError, http.StatusInternalServerError, 1, 0, codes.Error},
		{"CONTROL: stays", false, false, http.StatusOK, http.StatusOK, 1, 0, codes.Unset},
	} {
		t.Run(c.name, func(t *testing.T) {
			cache.ResetPluralsStoreForTest()
			t.Cleanup(cache.ResetPluralsStoreForTest)
			lines := &lines2024{}
			ctx, cancel := context.WithCancel(xcontext.BuildContext(context.Background(), xcontext.WithLogger(slog.New(lines))))
			defer cancel()
			var asked atomic.Int64
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				asked.Add(1)
				if c.during {
					cancel()
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(c.discovery)
				if c.discovery == http.StatusOK {
					_, _ = io.WriteString(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"example.io/v1",`+
						`"resources":[{"name":"gizmos","singularName":"gizmo","namespaced":true,"kind":"Gizmo","verbs":["get"]}]}`)
				}
			}))
			defer api.Close()
			defer credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: api.URL}, nil })()

			sr := tracetest.NewSpanRecorder()
			prev := otel.GetTracerProvider()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr)))
			defer otel.SetTracerProvider(prev)
			mux := http.NewServeMux()
			mux.Handle("GET /api-info/names", Plurals())

			if c.before {
				cancel()
			}
			w := httptest.NewRecorder()
			tracing.NewServerHandler(mux, mux).ServeHTTP(w,
				httptest.NewRequest(http.MethodGet, "/api-info/names?apiVersion=example.io/v1&kind=Gizmo", nil).WithContext(ctx))

			if w.Code != c.code || int(asked.Load()) != c.asked {
				t.Fatalf("#2024 RED: code=%d, %d lookups; want %d and %d: %s", w.Code, asked.Load(), c.code, c.asked, w.Body.String())
			}
			if c.code == 499 && w.Body.Len() != 0 {
				t.Fatalf("a caller that left gets no body: %s", w.Body.String())
			}
			if c.code == http.StatusOK && !strings.Contains(w.Body.String(), `"gizmos"`) {
				t.Fatalf("CONTROL: the names are missing: %s", w.Body.String())
			}
			if lines.canceled != c.canceled || c.code == 499 && lines.loud != 0 {
				t.Fatalf("RED: %d client_canceled lines (want %d), %d WARN/ERROR lines", lines.canceled, c.canceled, lines.loud)
			}
			if n := len(sr.Ended()); n != 1 || sr.Ended()[0].Status().Code != c.span {
				t.Fatalf("RED: want one server span with status %v, got %d: %v", c.span, n, sr.Ended())
			}
		})
	}
}
