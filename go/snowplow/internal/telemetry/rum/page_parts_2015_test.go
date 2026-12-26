package rum

// page_parts_2015_test.go — #2015: the browser RUM ingest forwards the six parts of a page's opening on
// krateo.page.ready, and the new span krateo.live.list.dropped with its four attributes. Each attribute stands alone: a
// bad one drops only itself, and no text of the sender's gets through except a route that passes the template check, a
// version of three numbers and one of three causes.
//
// Every arm posts through the real Ingest.ServeHTTP with the helpers of read_loop_1913_test.go, and reads the batch the
// collector would have received. Span names, keys and limits are literals, so a change to the package cannot move the arm
// with it. A failure of the rule starts with "RED:".

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const (
	liveList2015 = "krateo.live.list.dropped"
	appStart     = "krateo.page.app_start_ms"
	routesReady  = "krateo.page.routes_ready_ms"
	signedIn     = "krateo.page.signed_in_ms"
	programBytes = "krateo.page.program_bytes"
	programCache = "krateo.page.program_cached"
	appVersion15 = "krateo.page.app_version"
	liveArmed    = "krateo.live.armed"
	liveSubbed   = "krateo.live.subscribed"
	liveCause15  = "krateo.live.cause"
)

func parts2015() []map[string]any {
	return []map[string]any{int1833(appStart, 412), int1833(routesReady, 655), int1833(signedIn, 903),
		int1833(programBytes, 2_345_678), bool1833(programCache, false), str1833(appVersion15, "1.8.319")}
}

func live2015() []map[string]any {
	return []map[string]any{str1833("http.route", route1833), int1833(liveArmed, 700), int1833(liveSubbed, 512),
		str1833(liveCause15, "entries")}
}

// text2015 is a forwarded value, with its type.
func text2015(v *commonpb.AnyValue) string {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return fmt.Sprintf("string %s", x.StringValue)
	case *commonpb.AnyValue_IntValue:
		return fmt.Sprintf("int %d", x.IntValue)
	case *commonpb.AnyValue_BoolValue:
		return fmt.Sprintf("bool %v", x.BoolValue)
	}
	return fmt.Sprintf("%T", v.GetValue())
}

// send2015 posts one span per set of attributes, all named name, and requires every span forwarded.
func send2015(t *testing.T, name string, sets [][]map[string]any) ([]*tracepb.Span, uint64) {
	t.Helper()
	var spans []map[string]any
	for _, attrs := range sets {
		spans = append(spans, span1913(name, map[string]any{"code": 2}, attrs...))
	}
	out, d := post1913(t, oneWidget1913, spans...)
	if len(out) != len(sets) || d.accepted != uint64(len(sets)) {
		t.Fatalf("RED: %s: %d of %d spans forwarded", name, len(out), len(sets))
	}
	return out, d.attrs
}

// All twelve attributes of one page together, beside what the browser's own instrumentation adds, up to the limit of what
// one span may carry (64): the twelve get through, the others are dropped, and nothing costs an old key its place.
func TestS2015_AllPartsBesideTheExistingAttributes(t *testing.T) {
	want := map[string]string{
		appStart: "int 412", routesReady: "int 655", signedIn: "int 903", programBytes: "int 2345678",
		programCache: "bool false", appVersion15: "string 1.8.319",
		"http.route": "string " + route1833, "krateo.navigation.type": "string hard", "krateo.page.widgets": "int 12",
		"krateo.page.widgets_errored": "int 3", "krateo.page.incomplete": "bool true", "krateo.interaction.abandoned": "bool true",
	}
	if got := len(spanAllowlist["krateo.page.ready"]); got != len(want) {
		t.Errorf("RED: krateo.page.ready lists %d attributes, want %d", got, len(want))
	}
	for name, row := range spanAllowlist {
		if len(row) > 12 {
			t.Errorf("RED: %s lists %d attributes, the documented bound is 12", name, len(row))
		}
	}
	for order, attrs := range map[string][]map[string]any{
		"old first": append(everyAttr1833("hard", 12, 3), parts2015()...),
		"new first": append(parts2015(), everyAttr1833("hard", 12, 3)...),
	} {
		for i := 0; len(attrs) < 64; i++ {
			attrs = append([]map[string]any{str1833(fmt.Sprintf("browser.zq2015.%d", i), "x")}, attrs...)
		}
		out, dropped := send2015(t, "krateo.page.ready", [][]map[string]any{attrs})
		if dropped != 52 {
			t.Errorf("RED: %s: %d attributes dropped, want the 52 foreign ones", order, dropped)
		}
		if got := len(out[0].GetAttributes()); got != 12 {
			t.Errorf("RED: %s: %d attributes forwarded, want 12: %s", order, got, keys1833(out[0]))
		}
		for key, v := range want {
			if got := text2015(attr1833(out[0], key)); got != v {
				t.Errorf("RED: %s: %s forwarded as %s, want %s", order, key, got, v)
			}
		}
	}
}

// A page switch sends the version alone. No part depends on another one or on the navigation type.
func TestS2015_APageSwitchSendsTheVersion(t *testing.T) {
	sets := [][]map[string]any{{str1833("http.route", route1833), str1833("krateo.navigation.type", "in-app"),
		int1833("krateo.page.widgets", 7), int1833("krateo.page.widgets_errored", 0), str1833(appVersion15, "1.8.319")}}
	for _, p := range parts2015() {
		sets = append(sets, []map[string]any{p}) // each part alone
	}
	out, dropped := send2015(t, "krateo.page.ready", sets)
	if dropped != 0 {
		t.Errorf("RED: %d attributes dropped, want none", dropped)
	}
	if got := text2015(attr1833(out[0], appVersion15)); got != "string 1.8.319" || len(out[0].GetAttributes()) != 5 {
		t.Errorf("RED: a page switch: version %s, attributes [%s]", got, keys1833(out[0]))
	}
	for i, p := range parts2015() {
		if got := keys1833(out[i+1]); got != p["key"] {
			t.Errorf("RED: %v alone: forwards [%s]", p["key"], got)
		}
	}
}

// case2015 is one value of one key; want is "" when it must be dropped.
type case2015 struct {
	key   string
	value map[string]any
	want  string
}

// numbers2015 is a whole number at its limits, beyond them, and as every other type.
func numbers2015(key string, max int64) []case2015 {
	n := func(v any) map[string]any { return map[string]any{"intValue": v} }
	return []case2015{
		{key, n("0"), "int 0"},
		{key, n(0), "int 0"},
		{key, n(max), fmt.Sprintf("int %d", max)},
		{key, n(max + 1), ""},
		{key, n("9223372036854775807"), ""},
		{key, n(-1), ""},
		{key, n("-9223372036854775808"), ""},
		{key, map[string]any{"stringValue": "5"}, ""},
		{key, map[string]any{"stringValue": "zq2015-person"}, ""},
		{key, map[string]any{"doubleValue": 5.0}, ""},
		{key, map[string]any{"doubleValue": 5.5}, ""},
		{key, map[string]any{"boolValue": true}, ""},
		{key, map[string]any{"bytesValue": "enEyMDE1"}, ""},
		{key, map[string]any{"intValue": 5, "stringValue": "zq2015-person"}, ""},
		{key, map[string]any{"intValue": 5, "doubleValue": 5.0}, ""},
		{key, list1913(map[string]any{"intValue": 5}), ""},
		{key, map[string]any{}, ""},
	}
}

// check2015 sends each case on a span of its own beside a full set of good attributes that lacks the key, and requires
// that only the bad one is gone.
func check2015(t *testing.T, name string, good []map[string]any, cases []case2015) {
	t.Helper()
	for len(cases) > 0 { // one request holds the spans of a batch
		part := cases[:min(len(cases), 500)]
		cases = cases[len(part):]
		var sets [][]map[string]any
		wantDropped := uint64(0)
		for _, c := range part {
			attrs := []map[string]any{raw1833(c.key, c.value)}
			for _, g := range good {
				if g["key"] != c.key {
					attrs = append(attrs, g)
				}
			}
			if c.want == "" {
				wantDropped++
			}
			sets = append(sets, attrs)
		}
		out, dropped := send2015(t, name, sets)
		if dropped != wantDropped {
			t.Errorf("RED: %s: %d attributes dropped, want %d", name, dropped, wantDropped)
		}
		for i, s := range out {
			c := part[i]
			sent, _ := json.Marshal(c.value)
			got := ""
			if v := attr1833(s, c.key); v != nil {
				got = text2015(v)
			}
			if got != c.want {
				t.Errorf("RED: %s = %.80s: forwarded as %q, want %q", c.key, sent, got, c.want)
			}
			kept := len(sets[i])
			if c.want == "" {
				kept--
			}
			if len(s.GetAttributes()) != kept {
				t.Errorf("RED: %s = %.80s: %d attributes forwarded, want %d: a bad value drops only itself", c.key, sent, len(s.GetAttributes()), kept)
			}
		}
	}
}

func TestS2015_EachPartAtItsLimitsAndBeyond(t *testing.T) {
	var cases []case2015
	for _, key := range []string{appStart, routesReady, signedIn} {
		cases = append(cases, numbers2015(key, 600_000)...)
	}
	cases = append(cases, numbers2015(programBytes, 100_000_000)...)
	cases = append(cases,
		case2015{programCache, map[string]any{"boolValue": true}, "bool true"},
		case2015{programCache, map[string]any{"boolValue": false}, "bool false"},
		case2015{programCache, map[string]any{"stringValue": "true"}, ""},
		case2015{programCache, map[string]any{"intValue": 1}, ""},
		case2015{programCache, map[string]any{"boolValue": true, "stringValue": "zq2015-person"}, ""},
		case2015{programCache, map[string]any{}, ""},
	)
	for _, v := range []string{"0.0.0", "1.8.319", "9999.9999.9999", "0001.02.3"} {
		cases = append(cases, case2015{appVersion15, map[string]any{"stringValue": v}, "string " + v})
	}
	for _, v := range []string{"", "dev", "1", "1.8", "1.8.319.4", "1.8.", ".1.8", "1..8", "10000.1.1", "1.10000.1", "1.1.10000",
		"1.8.243-rc.1", "v1.8.319", " 1.8.319", "1.8.319 ", "1.8.319\n", "\n1.8.319", "1.8.319\nzq2015", "1,8,319", "-1.8.319",
		"1.8.319+zq2015", "１.８.３", "1.8.319?u=zq2015", strings.Repeat("1", 5000)} {
		cases = append(cases, case2015{appVersion15, map[string]any{"stringValue": v}, ""})
	}
	cases = append(cases,
		case2015{appVersion15, map[string]any{"intValue": 1}, ""},
		case2015{appVersion15, map[string]any{"doubleValue": 1.8}, ""},
		case2015{appVersion15, map[string]any{"stringValue": "1.8.319", "intValue": 1}, ""},
	)
	check2015(t, "krateo.page.ready", append(everyAttr1833("hard", 12, 3), parts2015()...), cases)
}

func TestS2015_EachAttributeOfADroppedLiveListAtItsLimitsAndBeyond(t *testing.T) {
	cases := append(numbers2015(liveArmed, 100_000), numbers2015(liveSubbed, 100_000)...)
	for _, v := range []string{"bytes", "entries", "refused"} {
		cases = append(cases, case2015{liveCause15, map[string]any{"stringValue": v}, "string " + v})
	}
	for _, v := range []string{"", "Bytes", "bytes ", "bytes\n", "entries,bytes", "timeout", "zq2015-person", "panels/demo/zq2015"} {
		cases = append(cases, case2015{liveCause15, map[string]any{"stringValue": v}, ""})
	}
	cases = append(cases,
		case2015{liveCause15, map[string]any{"intValue": 1}, ""},
		case2015{liveCause15, map[string]any{"stringValue": "bytes", "intValue": 1}, ""},
		case2015{liveCause15, strs1913("bytes"), ""},
		case2015{"http.route", map[string]any{"stringValue": "/"}, "string /"},
		case2015{"http.route", map[string]any{"stringValue": "/reports/:id"}, "string /reports/:id"},
	)
	// What the template check can see. A short, word-shaped name in a path (/users/zq/profile) it cannot: that the portal
	// sends the pattern and not the path is the portal's guarantee, as on the other page-level spans.
	for _, v := range []string{"", "zq2015", "/users/zq person", "/users/zq2015@example.org", "/users/zq%20person", "/users/zqé",
		"/reports?user=zq2015", "/reports#zq2015", "/reports/6f1c9a0e-4b7d-4c2f-9a1b-3c5d7e9f0a1b", "/reports/eyJhbGci.eyJzdWIi.c2ln",
		"https://portal.example/reports", "/" + strings.Repeat("a/", 200)} {
		cases = append(cases, case2015{"http.route", map[string]any{"stringValue": v}, ""})
	}
	check2015(t, liveList2015, live2015(), cases)
}

// The new span as the portal sends it: its four attributes, status ERROR, a trace of its own. Nothing else of what a
// sender can put on a span gets through: a fifth attribute, the status message, events, links, the trace state, the
// tracer's name and attributes, other resource attributes. The bytes for the collector are searched for the marker.
func TestS2015_NothingElseOfADroppedLiveListGetsThrough(t *testing.T) {
	const mark = "zq2015"
	sp := span1913(liveList2015, map[string]any{"code": 2, "message": mark + "-status"}, append(live2015(),
		str1833("krateo.live.entries", mark+"-fifth"), str1833(mark+".key", "x"), str1833("enduser.id", mark+"-person"),
		str1833(liveCause15, mark+"-second-cause"), str1833("krateo.widget.name", mark+"-widget"))...)
	sp["traceState"] = mark + "=1"
	sp["events"] = []map[string]any{{"name": mark + "-event", "timeUnixNano": "1", "attributes": []map[string]any{str1833("e", mark)}}}
	sp["links"] = []map[string]any{{"traceId": "0af7651916cd43dd8448eb211c80319c", "spanId": "00f067aa0ba902b7",
		"attributes": []map[string]any{str1833("l", mark)}}}
	body, err := json.Marshal(map[string]any{"resourceSpans": []map[string]any{{
		"resource": map[string]any{"attributes": []map[string]any{str1833("service.name", "krateo-frontend"),
			str1833("host.name", mark+"-host")}},
		"scopeSpans": []map[string]any{{
			"scope": map[string]any{"name": "krateo-live-list", "version": mark, "attributes": []map[string]any{str1833("s", mark)}},
			"spans": []map[string]any{sp},
		}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(body, []byte(mark)); n < 12 {
		t.Fatalf("SETUP: the marker is sent %d times", n)
	}
	fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces") // never started: the queued batch is read here
	before := Read()
	rec := httptest.NewRecorder()
	NewIngest(fwd, nil).ServeHTTP(rec, request1913("live-list-2015", string(body)))
	if rec.Code != http.StatusOK || len(fwd.queue) != 1 {
		t.Fatalf("RED: status %d (%s), %d batches queued; want 200 and the span forwarded", rec.Code, rec.Body, len(fwd.queue))
	}
	if d := Read().Attributes - before.Attributes; d != 5 {
		t.Errorf("RED: %d attributes dropped, want 5", d)
	}
	b := <-fwd.queue
	for _, text := range []string{mark, "krateo-live-list"} {
		if bytes.Contains(b.body, []byte(text)) || strings.Contains(rec.Body.String(), text) {
			t.Errorf("RED: %q of the sender's got through", text)
		}
	}

	// The same span through post1913, which decodes what the collector gets.
	out, _ := post1913(t, nil, sp)
	if len(out) != 1 {
		t.Fatalf("RED: %d spans forwarded, want 1", len(out))
	}
	s := out[0]
	if got, want := keys1833(s), "http.route,"+liveArmed+","+liveSubbed+","+liveCause15; got != want {
		t.Errorf("RED: forwards [%s], want [%s]", got, want)
	}
	if s.GetName() != liveList2015 || s.GetStatus().GetCode() != tracepb.Status_STATUS_CODE_ERROR || s.GetStatus().GetMessage() != "" {
		t.Errorf("RED: name %q, status %v; want ERROR with no message", s.GetName(), s.GetStatus())
	}
	if len(s.GetLinks()) != 0 || len(s.GetEvents()) != 0 || s.GetTraceState() != "" || len(s.GetParentSpanId()) != 0 {
		t.Errorf("RED: %d links, %d events, trace state %q, parent %x; want none", len(s.GetLinks()), len(s.GetEvents()), s.GetTraceState(), s.GetParentSpanId())
	}
}

// The new keys are valid on their own span only.
func TestS2015_TheNewKeysAreDroppedOnEveryOtherSpan(t *testing.T) {
	live := live2015()[1:] // without http.route, which other spans carry
	for name := range spanAllowlist {
		var attrs []map[string]any
		if name != "krateo.page.ready" {
			attrs = append(attrs, parts2015()...)
		}
		if name != liveList2015 {
			attrs = append(attrs, live...)
		}
		out, dropped := send2015(t, name, [][]map[string]any{attrs})
		if dropped != uint64(len(attrs)) || len(out[0].GetAttributes()) != 0 {
			t.Errorf("RED: %s: %d of %d new keys dropped, forwards [%s]", name, dropped, len(attrs), keys1833(out[0]))
		}
	}
	// A name that is only like the new one is no name of the list.
	for _, name := range []string{"krateo.live.list", "krateo.live.list.dropped ", "Krateo.live.list.dropped", "krateo.live.list.dropped.zq2015"} {
		if out, d := post1913(t, nil, span1913(name, nil, live2015()...)); len(out) != 0 || d.accepted != 0 {
			t.Errorf("RED: a span named %q was forwarded", name)
		}
	}
}

// The limits of a request hold for the new span as for every other: 64 attributes on a span, 512 spans, ten requests at
// once from one person.
func TestS2015_TheExistingLimitsHold(t *testing.T) {
	full := live2015()
	for i := 0; len(full) < 64; i++ {
		full = append(full, str1833(fmt.Sprintf("k%d", i), "x"))
	}
	many := func(n int) []map[string]any {
		spans := make([]map[string]any, n)
		for i := range spans {
			spans[i] = span1913(liveList2015, map[string]any{"code": 2}, live2015()...)
		}
		return spans
	}
	for name, c := range map[string]struct {
		spans []map[string]any
		code  int
	}{
		"64 attributes": {[]map[string]any{span1913(liveList2015, nil, full...)}, http.StatusOK},
		"65 attributes": {[]map[string]any{span1913(liveList2015, nil, append(full[:64:64], str1833("one-more", "x"))...)}, http.StatusRequestEntityTooLarge},
		"512 spans":     {many(512), http.StatusOK},
		"513 spans":     {many(513), http.StatusRequestEntityTooLarge},
	} {
		rec := httptest.NewRecorder()
		NewIngest(mustForwarder(t, "http://127.0.0.1:1/v1/traces"), nil).ServeHTTP(rec, request1913("limits-2015", body1913(t, c.spans...)))
		if rec.Code != c.code {
			t.Errorf("RED: %s: status %d, want %d", name, rec.Code, c.code)
		}
	}
	in := NewIngest(mustForwarder(t, "http://127.0.0.1:1/v1/traces"), nil)
	now := in.now()
	in.now = func() time.Time { return now }
	for i := 1; i <= 11; i++ {
		rec := httptest.NewRecorder()
		in.ServeHTTP(rec, request1913("flood-2015", body1913(t, many(1)...)))
		want := http.StatusOK
		if i == 11 {
			want = http.StatusTooManyRequests
		}
		if rec.Code != want {
			t.Errorf("RED: request %d of one person at one instant: status %d, want %d", i, rec.Code, want)
		}
	}
}
