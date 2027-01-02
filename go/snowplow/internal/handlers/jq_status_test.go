package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
)

// POST /jq answers 400 for what the caller sent and 500 for what is not the
// caller's, and says what it said before.
func TestJQStatus(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	late, cancel2 := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel2()

	for _, c := range []struct {
		name, body, has string
		ctx             context.Context
		code            int
	}{
		{name: "good", body: `{"query":".a","data":{"a":1}}`, has: "1", code: http.StatusOK},
		{name: "syntax error", body: `{"query":".a |","data":{}}`, has: "invalid jq query", code: http.StatusBadRequest},
		{name: "compile error", body: `{"query":"nosuch","data":{}}`, has: "unable to compile jq query", code: http.StatusBadRequest},
		{name: "error() of the query", body: `{"query":"error(\"zq-said\")","data":{}}`, has: "zq-said", code: http.StatusBadRequest},
		{name: "type error on the data", body: `{"query":".a | keys","data":{"a":"s"}}`, has: "keys", code: http.StatusBadRequest},
		{name: "empty body", body: ``, has: "EOF", code: http.StatusBadRequest},
		{name: "not JSON", body: `not json`, has: "invalid character", code: http.StatusBadRequest},
		{name: "cancelled", body: `{"query":"range(100000000)"}`, has: "context canceled", ctx: ended, code: http.StatusInternalServerError},
		{name: "out of time", body: `{"query":"range(100000000)"}`, has: "deadline exceeded", ctx: late, code: http.StatusInternalServerError},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := c.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			ctx = xcontext.BuildContext(ctx, xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://k8s.example", Token: "t"}))
			req := httptest.NewRequest(http.MethodPost, "/jq", strings.NewReader(c.body)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			JQ().ServeHTTP(rec, req)
			if rec.Code != c.code {
				t.Errorf("RED: answered %d, want %d: %.300s", rec.Code, c.code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), c.has) {
				t.Errorf("RED: the answer does not say %q: %.300s", c.has, rec.Body.String())
			}
		})
	}
}
