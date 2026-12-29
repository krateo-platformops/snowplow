package api

// binding_text_in_logs_test.go — a RESTAction stage that writes several role
// bindings: neither what it sends nor what the API server answers about it
// reaches a log line at any level or a span. The answer under errorKey keeps
// the API server's text, as before.

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/ptr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/client-go/rest"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func TestStage_ARoleBindingsNamesReachNoLogAndNoSpan(t *testing.T) {
	const (
		person = "zz-person-a"
		group  = "zz-group-b"
		role   = "zz-role-c"
		path   = "/apis/rbac.authorization.k8s.io/v1/namespaces/team-a/rolebindings"
		body   = `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"grant","namespace":"team-a"},` +
			`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"` + role + `"},` +
			`"subjects":[{"kind":"User","name":"` + person + `"},{"kind":"Group","name":"` + group + `"}]}`
		quoting = "admission webhook denied the request: " + person + " and " + group + " may not have " + role
	)
	for _, c := range []struct {
		name     string
		codes    []int // the answers, one per write
		goOn     bool  // continueOnError
		noJSON   bool
		wantLine string
	}{
		{"both written", []int{201, 201}, false, false, ""},
		{"one of two refused", []int{201, 403}, false, false, `"failed_items":1,"err":{"status":403`},
		{"one of two not valid", []int{422, 201}, false, false, `"failed_items":1,"err":{"status":422`},
		{"both refused", []int{403, 403}, false, false, `"failed_items":2,"err":{"status":403`},
		{"both refused, the stage goes on", []int{403, 403}, true, false, ""},
		{"the refusal is no JSON", []int{403, 403}, false, true, `"failed_items":2,"err":{"status":403`},
	} {
		t.Run(c.name, func(t *testing.T) {
			var writes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"metadata":{"name":"x"}}`)
					return
				}
				code := c.codes[(int(writes.Add(1))-1)%len(c.codes)]
				// Stored: an answer without a uid is of a create that stored nothing.
				answer := strings.Replace(body, `"namespace":"team-a"`, `"namespace":"team-a","uid":"u1","resourceVersion":"8"`, 1)
				if code >= 400 {
					reason := map[int]string{403: "Forbidden", 422: "Invalid"}[code]
					b, _ := json.Marshal(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
						"reason": reason, "message": quoting, "code": code})
					answer = string(b)
				}
				if c.noJSON {
					w.Header().Set("Content-Type", "text/plain")
					answer = quoting
				} else {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(code)
				_, _ = io.WriteString(w, answer)
			}))
			t.Cleanup(srv.Close)
			env410(t, srv.URL, srv.URL)
			t.Setenv("OTEL_ENABLED", "true") // the dial records a client span
			spans := withRecorder(t)
			log, logs := newLogger1708()
			rec := records410(t) // the records name them; the lines and spans of the same resolve don't
			prev := slog.Default()
			slog.SetDefault(log)
			t.Cleanup(func() { slog.SetDefault(prev) })

			write := stage410("grant", http.MethodPost, path)
			write.ContinueOnError = ptr.To(c.goOn)
			write.Payload = ptr.To(body)
			write.DependsOn = &templates.Dependency{Name: "first", Iterator: ptr.To(`["one","two"]`)}
			ctx := WithCustomerResolve(xcontext.BuildContext(ctxWithUser(user410, group410), xcontext.WithLogger(log)))
			// The spans of a resolve hang under the request's span and are not
			// started without one.
			ctx, server := otel.Tracer("test").Start(ctx, "server")
			dict := Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: srv.URL}, AuthnNS: raNS410,
				Items:               []*templates.API{stage410("first", http.MethodGet, "/api/v1/namespaces/team-a/configmaps/x"), write},
				RESTActionNamespace: raNS410, RESTActionName: raName410})
			server.End()

			if n := writes.Load(); n != 2 {
				t.Fatalf("SETUP: %d writes reached the API server, want 2", n)
			}
			if refused := c.codes[0] >= 400 || c.codes[1] >= 400; refused {
				answered, _ := json.Marshal(dict["grantErr"])
				if !strings.Contains(string(answered), role) {
					t.Errorf("RED: the answer under errorKey changed: %s", answered)
				}
			}
			records := attrs410(rec)
			for _, a := range records {
				if a["krateo.audit.access.role_name"] != role {
					t.Errorf("SETUP: a record does not name the role: %v", a)
				}
			}
			if len(records) == 0 {
				t.Error("SETUP: no record")
			}
			var b strings.Builder
			logs.mu.Lock()
			b.WriteString(logs.b.String())
			logs.mu.Unlock()
			stubs := tracetest.SpanStubsFromReadOnlySpans(spans.Ended())
			posts := 0
			for _, s := range stubs {
				if s.SpanKind == trace.SpanKindClient && strings.Contains(s.Name, http.MethodPost) {
					posts++
				}
			}
			if resolves, stages := len(spansNamed(spans, SpanRestactionResolve)), len(spansNamed(spans, SpanRestactionStage)); b.Len() == 0 || resolves != 1 || stages != 2 || posts != 2 {
				t.Fatalf("SETUP: captured %d bytes of log, %d resolve, %d stage and %d write spans, want some, 1, 2 and 2", b.Len(), resolves, stages, posts)
			}
			if !strings.Contains(b.String(), c.wantLine) {
				t.Errorf("RED: no line with %s:\n%s", c.wantLine, b.String())
			}
			for _, s := range stubs {
				b.WriteString("\nspan " + s.Name + " " + s.Status.Description)
				for _, kv := range s.Attributes {
					b.WriteString(" " + string(kv.Key) + "=" + kv.Value.Emit())
				}
				for _, e := range s.Events {
					b.WriteString(" event " + e.Name)
					for _, kv := range e.Attributes {
						b.WriteString(" " + string(kv.Key) + "=" + kv.Value.Emit())
					}
				}
			}
			for _, s := range []string{person, group, role} {
				if strings.Contains(b.String(), s) {
					t.Errorf("RED: %q reached a log line or a span:\n%s", s, b.String())
				}
			}
		})
	}
}
