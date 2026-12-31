package tracing

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// The caller's address is not exported on Server spans; Client spans keep the
// address of the server snowplow called. Audit records are not spans.

var callerAddressKeys = []attribute.Key{"client.address", "network.peer.address", "network.peer.port"}

func attrLines(attrs []attribute.KeyValue) []string {
	var out []string
	for _, a := range attrs {
		out = append(out, string(a.Key)+" "+a.Value.Type().String()+" "+a.Value.Emit())
	}
	return out
}

// TestTraceAddress_ServerSpanHoldsNoCallerAddress drives NewServerHandler with
// the provider Setup uses. A recorder beside the redacting exporter stands for
// any other processor: it holds the very span the SDK handed out.
func TestTraceAddress_ServerSpanHoldsNoCallerAddress(t *testing.T) {
	const peer, forwarded = "198.51.100.9", "203.0.113.7"

	exp := tracetest.NewInMemoryExporter()
	rec := tracetest.NewSpanRecorder()
	tp := newTracerProvider(exp, sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})

	mux := http.NewServeMux()
	mux.Handle("GET /call", status(http.StatusOK))
	h := NewServerHandler(mux, mux)

	cases := []struct {
		name, forwardedFor, client string
	}{
		{"with X-Forwarded-For", forwarded + ", 10.1.1.1", forwarded},
		{"without X-Forwarded-For", "", peer},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/call?resource=widgets", nil)
		r.RemoteAddr = peer + ":43219"
		r.Header.Set("User-Agent", "trace-address-agent")
		if c.forwardedFor != "" {
			r.Header.Set("X-Forwarded-For", c.forwardedFor)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		_, _ = io.Copy(io.Discard, w.Body)
	}
	if err := tp.ForceFlush(context.Background()); err != nil {
		t.Fatalf("SETUP: flush: %v", err)
	}

	exported, seen := exp.GetSpans(), rec.Ended()
	if len(exported) != len(cases) || len(seen) != len(cases) {
		t.Fatalf("SETUP: %d spans exported and %d recorded for %d requests", len(exported), len(seen), len(cases))
	}
	for i, c := range cases {
		if seen[i].SpanContext().SpanID() != exported[i].SpanContext.SpanID() {
			t.Fatalf("SETUP: %s: the spans are not in the same order", c.name)
		}
		// Read AFTER the export: what another processor holds is untouched.
		own := map[attribute.Key]string{}
		for _, a := range seen[i].Attributes() {
			own[a.Key] = a.Value.Emit()
		}
		for k, want := range map[attribute.Key]string{
			"client.address": c.client, "network.peer.address": peer, "network.peer.port": "43219",
		} {
			if own[k] != want {
				t.Errorf("%s: the span other processors see has %s=%q, want %q", c.name, k, own[k], want)
			}
		}

		for _, a := range exported[i].Attributes {
			if slices.Contains(callerAddressKeys, a.Key) {
				t.Errorf("%s: Server span exports %s=%s", c.name, a.Key, a.Value.Emit())
			}
			if v := a.Value.Emit(); strings.Contains(v, peer) || strings.Contains(v, forwarded) {
				t.Errorf("%s: attribute %s carries the caller's address: %s", c.name, a.Key, v)
			}
		}

		// Every other attribute, in order, is as recorded. url.path is the
		// other key this request's span loses (#1013).
		var want []attribute.KeyValue
		for _, a := range seen[i].Attributes() {
			if !slices.Contains(callerAddressKeys, a.Key) && a.Key != "url.path" {
				want = append(want, a)
			}
		}
		if got, w := attrLines(exported[i].Attributes), attrLines(want); !slices.Equal(got, w) {
			t.Errorf("%s: exported attributes\n%q\nwant\n%q", c.name, got, w)
		}
		if v, _ := attr(exported[i], "user_agent.original"); v != "trace-address-agent" {
			t.Errorf("%s: NON-VACUITY: user_agent.original=%q", c.name, v)
		}
	}
}

// TestTraceAddress_ClientSpanKeepsItsPeer: a Client span's peer is the server
// that was called. otelhttp's transport names it in server.address and
// server.port; the network.peer keys are set here by hand, as an
// instrumentation that records them would.
func TestTraceAddress_ClientSpanKeepsItsPeer(t *testing.T) {
	spans := exportedSpans(t, "/x")
	if len(spans) != 1 || spans[0].SpanKind != trace.SpanKindClient {
		t.Fatalf("SETUP: want one Client span, got %d", len(spans))
	}
	full, _ := attr(spans[0], "url.full")
	u, err := url.Parse(full)
	if err != nil {
		t.Fatalf("SETUP: url.full %q: %v", full, err)
	}
	if v, _ := attr(spans[0], "server.address"); v == "" || v != u.Hostname() {
		t.Errorf("server.address=%q, want %q", v, u.Hostname())
	}
	if v, _ := attr(spans[0], "server.port"); v == "" || v != u.Port() {
		t.Errorf("server.port=%q, want %q", v, u.Port())
	}

	exp := tracetest.NewInMemoryExporter()
	tp := newTracerProvider(exp)
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	set := []attribute.KeyValue{
		attribute.String("client.address", "192.0.2.10"),
		attribute.String("network.peer.address", "192.0.2.10"),
		attribute.Int("network.peer.port", 6443),
	}
	_, span := tp.Tracer("t").Start(context.Background(), "client",
		trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(set...))
	span.End()
	if err := tp.ForceFlush(context.Background()); err != nil {
		t.Fatalf("SETUP: flush: %v", err)
	}
	got := exp.GetSpans()
	if len(got) != 1 {
		t.Fatalf("SETUP: exported %d spans, want 1", len(got))
	}
	if g, w := attrLines(got[0].Attributes), attrLines(set); !slices.Equal(g, w) {
		t.Errorf("the Client span exports %q, want %q", g, w)
	}
}
