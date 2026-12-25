package handlers

// binding_text_in_logs_test.go — a write of a role binding names people and a
// role, and the API server's answer can quote them. None of it reaches a log
// line at any level or a span, whatever the outcome; the caller's answer keeps
// the API server's text.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	bindingPerson = "zz-person-a"
	bindingGroup  = "zz-group-b"
	bindingRole   = "zz-role-c"
	bindingBody   = `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"grant","namespace":"team-a"},` +
		`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"` + bindingRole + `"},` +
		`"subjects":[{"kind":"User","name":"` + bindingPerson + `"},{"kind":"Group","name":"` + bindingGroup + `"}]}`
	bindingQuery = "apiVersion=rbac.authorization.k8s.io/v1&resource=rolebindings&namespace=team-a&name=grant"
)

// captureOutputs records every log line at DEBUG and every span until the test
// ends. The returned function gives all of it as one text.
func captureOutputs(t *testing.T) (*slog.Logger, trace.Tracer, func() string) {
	t.Helper()
	logs := &syncBuffer1333{}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	prevLog := slog.Default()
	slog.SetDefault(log)
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		slog.SetDefault(prevLog)
		otel.SetTracerProvider(prevTP)
		_ = tp.Shutdown(context.Background())
	})
	// A line at the lowest level through both loggers shows that the capture
	// works, also for a request that logs nothing.
	log.Debug("control")
	slog.Default().Debug("control")
	return log, tp.Tracer("test"), func() string {
		if strings.Count(logs.String(), `"msg":"control"`) != 2 || len(exp.GetSpans()) == 0 {
			t.Fatalf("SETUP: nothing captured (%d bytes of log, %d spans)", len(logs.String()), len(exp.GetSpans()))
		}
		var b strings.Builder
		b.WriteString(logs.String())
		for _, s := range exp.GetSpans() {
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
		return b.String()
	}
}

type brokenBody struct{ first io.Reader }

func (b *brokenBody) Read(p []byte) (int, error) {
	if n, err := b.first.Read(p); err == nil {
		return n, nil
	}
	return 0, errors.New("connection reset")
}

func TestCall_ARoleBindingsNamesReachNoLogAndNoSpan(t *testing.T) {
	quoting := "admission webhook denied the request: " + bindingPerson + " and " + bindingGroup + " may not have " + bindingRole
	status := func(code int, reason string) string {
		b, _ := json.Marshal(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
			"reason": reason, "message": quoting, "code": code})
		return string(b)
	}
	call := func() http.Handler { return Call() }
	for _, c := range []struct {
		name, method, target string
		handler              func() http.Handler
		body                 io.Reader
		answer               int
		answerBody           string
		sent                 bool // the write reached the API server
		line                 string
	}{
		{"created", http.MethodPost, "/call?", call, strings.NewReader(bindingBody), 201, bindingBody, true, "endpoint call done"},
		{"updated", http.MethodPut, "/call?", call, strings.NewReader(bindingBody), 200, bindingBody, true, "endpoint call done"},
		{"patched", http.MethodPatch, "/call?", call, strings.NewReader(bindingBody), 200, bindingBody, true, "endpoint call done"},
		{"withdrawn", http.MethodDelete, "/call?", call, http.NoBody, 200, bindingBody, true, "endpoint call done"},
		{"refused", http.MethodPost, "/call?", call, strings.NewReader(bindingBody), 403, status(403, "Forbidden"), true, "unable to call endpoint"},
		{"not valid", http.MethodPost, "/call?", call, strings.NewReader(bindingBody), 422, status(422, "Invalid"), true, "unable to call endpoint"},
		{"failed", http.MethodPost, "/call?", call, strings.NewReader(bindingBody), 500, status(500, "InternalError"), true, "unable to call endpoint"},
		{"answer is no JSON", http.MethodPost, "/call?", call, strings.NewReader(bindingBody), 403, quoting, true, "unable to call endpoint"},
		{"dry run", http.MethodPost, "/call/dry-run?", CallDryRun, strings.NewReader(bindingBody), 422, status(422, "Invalid"), true, "unable to call endpoint"},
		{"body is no JSON", http.MethodPost, "/call?", call, strings.NewReader(bindingBody[:len(bindingBody)-2]), 400, status(400, "BadRequest"), false, "unable to call endpoint"},
		{"body breaks off", http.MethodPost, "/call?", call, &brokenBody{strings.NewReader(bindingBody)}, 201, bindingBody, false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("CLIENT_MAX_RETRIES", "0")
			api, ep := newFakeAPI443(t)
			api.respond(c.answer, c.answerBody)
			log, tracer, outputs := captureOutputs(t)

			h := c.handler().(*callHandler)
			h.verbose = true // the wire dump is on
			req := withCaller443(httptest.NewRequest(c.method, c.target+bindingQuery, c.body), ep)
			req.Header.Set("Content-Type", "application/json")
			ctx, span := tracer.Start(req.Context(), "server", trace.WithSpanKind(trace.SpanKindServer))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req.WithContext(xcontext.BuildContext(ctx, xcontext.WithLogger(log))))
			span.End()

			if c.sent && c.answer >= 400 && (w.Code != c.answer || !bytes.Contains(w.Body.Bytes(), []byte(bindingRole))) {
				t.Errorf("RED: the caller's answer changed: %d %s", w.Code, w.Body)
			}
			if c.sent && c.answer < 300 && w.Code >= 300 {
				t.Errorf("SETUP: the write was not answered as sent: %d %s", w.Code, w.Body)
			}
			out := outputs()
			if c.line == "" {
				if w.Code != http.StatusBadRequest {
					t.Errorf("RED: a body that breaks off was answered %d, want 400", w.Code)
				}
			} else if !strings.Contains(out, `"msg":"`+c.line+`"`) {
				t.Errorf("SETUP: the write's own line %q was not captured:\n%s", c.line, out)
			}
			for _, s := range []string{bindingPerson, bindingGroup, bindingRole} {
				if strings.Contains(out, s) {
					t.Errorf("RED: %q reached a log line or a span:\n%s", s, out)
				}
			}
		})
	}
}

// The handler has no route (a reader of the code may wire it again), so its log
// is held to the same rule.
func TestConvert_LogsNoPartOfTheBody(t *testing.T) {
	logs := &syncBuffer1333{}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	for _, c := range []struct{ contentType, body string }{
		{"application/json", bindingBody},
		{"application/x-yaml", "subjects:\n- name: " + bindingPerson + "\n"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/convert", strings.NewReader(c.body))
		req.Header.Set("Content-Type", c.contentType)
		w := httptest.NewRecorder()
		Converter().ServeHTTP(w, req.WithContext(xcontext.BuildContext(req.Context(), xcontext.WithLogger(log))))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), bindingPerson) {
			t.Fatalf("SETUP: %s: %d %s", c.contentType, w.Code, w.Body)
		}
	}
	out := logs.String()
	if strings.Count(out, `"bytes":`) != 2 || strings.Count(out, `"digest":`) != 2 {
		t.Errorf("RED: want the length and the digest of both bodies: %s", out)
	}
	for _, s := range []string{bindingPerson, bindingGroup, bindingRole, "subjects"} {
		if strings.Contains(out, s) {
			t.Errorf("RED: a line carries %q of the body: %s", s, out)
		}
	}
}
