package handlers

// call_caller_left_test.go: the plain /call, read and write, when its caller leaves
// while the API server holds the answer: 499 and no body, one DEBUG line and no
// failure line, as on the other routes. A failure that ends a call whose caller is
// still there is logged as before. A failure of the rule starts with "RED:".

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

func TestCall_ACallerThatLeftIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name, method, body string
		leaves             bool
		code               int
	}{
		{"a read", http.MethodGet, "", true, 499},
		{"a write", http.MethodPost, cmCreate443, true, 499},
		{"CONTROL: the budget of a read runs out", http.MethodGet, "", false, http.StatusGatewayTimeout},
		{"CONTROL: the budget of a write runs out", http.MethodPost, cmCreate443, false, http.StatusGatewayTimeout},
	} {
		t.Run(c.name, func(t *testing.T) {
			newFakeAPI443(t) // test mode
			arrived := make(chan struct{}, 4)
			srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				arrived <- struct{}{}
				<-r.Context().Done()
			}))
			defer srv.Close()
			defer srv.CloseClientConnections()

			left := pagebudget.PageMaxGoal
			if !c.leaves {
				left = 1500 * time.Millisecond
			}
			lines := &lines2024{}
			ctx, cancel := context.WithCancel(pagebudget.WithCustomer(context.Background(), time.Now().Add(left-pagebudget.PageMaxGoal)))
			defer cancel()
			req := withCaller443(httptest.NewRequest(c.method, "/call?"+cmQuery443, strings.NewReader(c.body)).WithContext(ctx),
				endpoints.Endpoint{ServerURL: srv.URL})
			req.Header.Set("Content-Type", "application/json")
			req = req.WithContext(xcontext.BuildContext(req.Context(), xcontext.WithLogger(slog.New(lines))))
			w := httptest.NewRecorder()
			done := make(chan struct{})
			go func() { defer close(done); Call().ServeHTTP(w, req) }()
			select {
			case <-arrived:
			case <-time.After(10 * time.Second):
				t.Fatal("SETUP: the call never reached the API server")
			}
			if c.leaves {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("RED: the call did not end")
			}
			if w.Code != c.code || c.leaves != (w.Body.Len() == 0) {
				t.Errorf("RED: %d %q, want %d and a body only for a caller that is there", w.Code, w.Body.String(), c.code)
			}
			if c.leaves && (lines.loud != 0 || lines.canceled != 1) {
				t.Errorf("RED: the caller left: %d WARN/ERROR lines and %d client_canceled lines, want 0 and 1", lines.loud, lines.canceled)
			}
			if !c.leaves && (lines.loud == 0 || lines.canceled != 0) {
				t.Errorf("RED: the budget ran out: %d WARN/ERROR lines and %d client_canceled lines, want its line and 0", lines.loud, lines.canceled)
			}
		})
	}
}
