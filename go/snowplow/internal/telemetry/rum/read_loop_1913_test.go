package rum

// read_loop_1913_test.go — #1913: the browser RUM ingest forwards krateo.widget.read.loop, the portal's mark for a
// widget it stopped because the widget kept changing its own read (contract final 2026-12-22, frontend main
// 6073ac138d95468e5d722c26a78260a599481831, ui/src/hooks/readLoopTelemetry.ts, the same in its release 1.8.244). It carries only
// http.route (a template), krateo.read_loop.params (one list of at most 8 plain names, sorted, each once, possibly
// empty), krateo.read_loop.changes (an intValue from 1 to 25) and the three krateo.widget.* keys, checked against the
// informers as on krateo.widget.fetch.
//
// Every arm posts through the real Ingest.ServeHTTP, as page_ready_1833_test.go does and with its helpers. Span names,
// keys and bounds are literals, so a change to the package cannot move the arm with it.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

const (
	readLoop1913 = "krateo.widget.read.loop"
	params1913   = "krateo.read_loop.params"
	changes1913  = "krateo.read_loop.changes"
	base1913     = "http.route," + changes1913
)

// strs1913 is the OTLP/JSON arrayValue of a list of strings.
func strs1913(names ...string) map[string]any {
	values := []any{}
	for _, n := range names {
		values = append(values, map[string]any{"stringValue": n})
	}
	return list1913(values...)
}

func list1913(values ...any) map[string]any {
	return map[string]any{"arrayValue": map[string]any{"values": values}}
}

func widget1913(resource, namespace, name string) []map[string]any {
	return []map[string]any{
		str1833("krateo.widget.resource", resource),
		str1833("krateo.widget.namespace", namespace),
		str1833("krateo.widget.name", name),
	}
}

// oneWidget1913 is an informer cache that holds the plural tables and the widget demo/t1.
func oneWidget1913(resource, namespace, name string) (known, exists bool) {
	return resource == "tables", resource == "tables" && namespace == "demo" && name == "t1"
}

// span1913 is one OTLP/JSON span; a nil status sends no status member.
func span1913(name string, status map[string]any, attrs ...map[string]any) map[string]any {
	sp := map[string]any{
		"traceId":           "0af7651916cd43dd8448eb211c80319c",
		"spanId":            "00f067aa0ba902b7",
		"name":              name,
		"kind":              1,
		"startTimeUnixNano": "1766400000000000000",
		"endTimeUnixNano":   "1766400000000000000",
		"attributes":        attrs,
	}
	if status != nil {
		sp["status"] = status
	}
	return sp
}

// loop1913 is a read-loop span with a route, a change count and extra.
func loop1913(extra ...map[string]any) map[string]any {
	return span1913(readLoop1913, map[string]any{"code": 2},
		append([]map[string]any{str1833("http.route", route1833), int1833(changes1913, 25)}, extra...)...)
}

func body1913(t *testing.T, spans ...map[string]any) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{"resourceSpans": []map[string]any{{
		"resource":   map[string]any{"attributes": []map[string]any{str1833("service.name", "krateo-frontend")}},
		"scopeSpans": []map[string]any{{"spans": spans}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func request1913(user, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req.WithContext(xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user})))
}

type deltas1913 struct{ accepted, invalid, attrs, params, routes uint64 }

// post1913 posts spans through an ingest whose informer lookup is widgets, requires 200, and returns what the
// collector would have received and what the counters moved by.
func post1913(t *testing.T, widgets WidgetSet, spans ...map[string]any) ([]*tracepb.Span, deltas1913) {
	t.Helper()
	fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces") // never started: the queued batch is read here
	in := NewIngest(fwd, nil).WithWidgets(widgets)
	before := Read()
	rec := httptest.NewRecorder()
	in.ServeHTTP(rec, request1913("read-loop-1913", body1913(t, spans...)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d (%s), want 200", rec.Code, rec.Body)
	}
	after := Read()
	d := deltas1913{
		accepted: after.Spans["accepted"] - before.Spans["accepted"],
		invalid:  after.Spans["dropped_invalid"] - before.Spans["dropped_invalid"],
		attrs:    after.Attributes - before.Attributes,
		params:   after.ReadLoopParams - before.ReadLoopParams,
		routes:   after.UnregisteredWidgetRoutes - before.UnregisteredWidgetRoutes,
	}
	select {
	case b := <-fwd.queue:
		var out collectortracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(b.body, &out); err != nil {
			t.Fatalf("queued batch: %v", err)
		}
		return out.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans(), d
	default:
		return nil, d
	}
}

// names1913 returns the forwarded parameter list, and false when the attribute is absent or is not an array of strings.
func names1913(s *tracepb.Span) ([]string, bool) {
	arr, ok := attr1833(s, params1913).GetValue().(*commonpb.AnyValue_ArrayValue)
	if !ok {
		return nil, false
	}
	names := []string{}
	for _, v := range arr.ArrayValue.GetValues() {
		sv, isString := v.GetValue().(*commonpb.AnyValue_StringValue)
		if !isString {
			return nil, false
		}
		names = append(names, sv.StringValue)
	}
	return names, true
}

// A span that keeps the contract is forwarded with every attribute it sent, the list as a list of strings in the order
// sent, an empty list as an empty list. The status is forwarded; its message, the events and the links are not forwarded.
//
// MUTATIONS (RED): the krateo.widget.read.loop row removed from spanAllowlist; the arrayValue not kept by
// keyValue; readLoopParams refusing an empty list; MaxListValues 7; maxParamNameLen 63; validParamName refusing an
// upper-case letter, a digit, '_', '.' or '-'; readLoopChanges starting at 2; MaxReadLoopChanges 24.
func TestS1913_ReadLoopForwardsTheContract(t *testing.T) {
	long := "Z" + strings.Repeat("9", 63) // 64 characters
	eight := []string{"A", long, "a", "b-c", "b.c", "b_c", "c", "month"}
	const all = base1913 + "," + params1913
	const widgetKeys = ",krateo.widget.resource,krateo.widget.namespace,krateo.widget.name"
	cases := []struct {
		name  string
		span  map[string]any
		keys  string
		names []string
	}{
		{"two names and the widget", loop1913(append([]map[string]any{raw1833(params1913, strs1913("month", "range"))},
			widget1913("tables", "demo", "t1")...)...), all + widgetKeys, []string{"month", "range"}},
		{"no widget", loop1913(raw1833(params1913, strs1913("status"))), all, []string{"status"}},
		{"eight names, the longest and every character class", loop1913(raw1833(params1913, strs1913(eight...))), all, eight},
		{"an empty list", loop1913(raw1833(params1913, strs1913())), all, []string{}},
		{"an empty list with values left out", loop1913(raw1833(params1913,
			map[string]any{"arrayValue": map[string]any{}})), all, []string{}},
		{"one change, sent as a number", span1913(readLoop1913,
			map[string]any{"code": 2, "message": "zq1913-message"},
			str1833("http.route", route1833), raw1833(changes1913, map[string]any{"intValue": 1}),
			raw1833(params1913, strs1913("month"))), all, []string{"month"}},
	}
	var spans []map[string]any
	for _, c := range cases {
		c.span["events"] = []map[string]any{{"name": "zq1913-event"}}
		c.span["links"] = []map[string]any{{"traceId": "0af7651916cd43dd8448eb211c80319c", "spanId": "00f067aa0ba902b7"}}
		spans = append(spans, c.span)
	}
	out, d := post1913(t, oneWidget1913, spans...)
	if want := (deltas1913{accepted: uint64(len(cases))}); d != want {
		t.Fatalf("counters moved by %+v, want %+v: nothing is dropped", d, want)
	}
	for i, s := range out {
		c := cases[i]
		if got := keys1833(s); got != c.keys {
			t.Errorf("%s: forwards [%s], want [%s]", c.name, got, c.keys)
		}
		if got, ok := names1913(s); !ok || fmt.Sprint(got) != fmt.Sprint(c.names) {
			t.Errorf("%s: %s forwarded as %v, want the list %v", c.name, params1913, attr1833(s, params1913), c.names)
		}
		want := int64(25)
		if i == len(cases)-1 {
			want = 1
		}
		if iv, ok := attr1833(s, changes1913).GetValue().(*commonpb.AnyValue_IntValue); !ok || iv.IntValue != want {
			t.Errorf("%s: %s forwarded as %v, want intValue %d", c.name, changes1913, attr1833(s, changes1913), want)
		}
		if s.GetStatus().GetCode() != tracepb.Status_STATUS_CODE_ERROR || s.GetStatus().GetMessage() != "" {
			t.Errorf("%s: status %v, want ERROR with no message", c.name, s.GetStatus())
		}
		if len(s.GetEvents()) != 0 || len(s.GetLinks()) != 0 {
			t.Errorf("%s: %d events and %d links forwarded, want none", c.name, len(s.GetEvents()), len(s.GetLinks()))
		}
	}
}

// A list that breaks the contract in any way is dropped WHOLE: counted once in attributes_dropped and once in
// read_loop_params_dropped, and no name of it is forwarded, the good ones included. The span keeps its other
// attributes, and the request is never refused because of a list.
//
// MUTATIONS (RED): MaxListValues 9; validParamName accepting a leading digit, a space or a non-ASCII letter;
// maxParamNameLen 65; the order check removed, or < for <= (a repeat); the one-member check removed; flatStrings
// keeping the good elements of a mixed list; flatStrings accepting an element with a second member; the
// read_loop_params_dropped count removed.
func TestS1913_AListThatBreaksTheContractIsDroppedWhole(t *testing.T) {
	nested := list1913(map[string]any{"stringValue": "month"}, strs1913("range"))
	cases := []struct {
		name  string
		value map[string]any
	}{
		{"nine names", strs1913("a", "b", "c", "d", "e", "f", "g", "h", "i")},
		{"not sorted", strs1913("range", "month")},
		{"sorted without regard to case", strs1913("a", "B")},
		{"a name twice", strs1913("month", "month")},
		{"an empty name", strs1913("", "month")},
		{"a leading digit", strs1913("1month", "range")},
		{"a leading underscore", strs1913("_month")},
		{"a leading dot", strs1913(".month")},
		{"65 characters", strs1913("a" + strings.Repeat("b", 64))},
		{"a name with its value", strs1913("month=2026-12", "range")},
		{"a space", strs1913("a month")},
		{"a slash", strs1913("a/b")},
		{"an address", strs1913("zq@example.org")},
		{"a non-ASCII letter", strs1913("mése")},
		{"a trailing newline", strs1913("month\n")},
		{"one string, no list", map[string]any{"stringValue": "month"}},
		{"an int", map[string]any{"intValue": "1"}},
		{"a kvlist", map[string]any{"kvlistValue": map[string]any{"values": []any{}}}},
		{"no value", map[string]any{}},
		{"a list beside a string", map[string]any{"arrayValue": strs1913("month")["arrayValue"], "stringValue": "month"}},
		{"a list beside a double", map[string]any{"arrayValue": strs1913("month")["arrayValue"], "doubleValue": 1.5}},
		{"a list in the list", nested},
		{"only a list in the list", list1913(strs1913("month"))},
		{"an int among the names", list1913(map[string]any{"stringValue": "month"}, map[string]any{"intValue": "1"})},
		{"a name beside an int", list1913(map[string]any{"stringValue": "month", "intValue": "1"})},
		{"an element with no value", list1913(map[string]any{})},
		{"a null element", list1913([]any{nil}...)},
		{"a bare string element", list1913("month")},
		{"a stringValue that is a number", list1913(map[string]any{"stringValue": 5})},
		{"values that are no list", map[string]any{"arrayValue": map[string]any{"values": "month"}}},
		{"an arrayValue that is no object", map[string]any{"arrayValue": []any{"month"}}},
	}
	var spans []map[string]any
	for _, c := range cases {
		spans = append(spans, loop1913(raw1833(params1913, c.value)))
	}
	out, d := post1913(t, oneWidget1913, spans...)
	n := uint64(len(cases))
	if want := (deltas1913{accepted: n, attrs: n, params: n}); d != want {
		t.Errorf("counters moved by %+v, want %+v", d, want)
	}
	for i, s := range out {
		if got := keys1833(s); got != base1913 {
			t.Errorf("%s: forwards [%s] (%v), want [%s]", cases[i].name, got, attr1833(s, params1913), base1913)
		}
	}
}

// Every other attribute that breaks the contract is dropped and counted, the list is kept, and
// read_loop_params_dropped does not move.
//
// MUTATIONS (RED): readLoopChanges without its lower bound, its ceiling or its one-member check; methodToken or
// statusCode listed on the span; registeredRoute in place of routeTemplate; validRoute without its token check; the
// read-loop count taken for any key.
func TestS1913_OtherBadAttributesAreDroppedAndCounted(t *testing.T) {
	route := str1833("http.route", route1833)
	list := raw1833(params1913, strs1913("month"))
	const kept = "http.route," + params1913
	cases := []struct {
		name  string
		attrs []map[string]any
		keys  string
	}{
		{"no change", []map[string]any{route, list, int1833(changes1913, 0)}, kept},
		{"a negative count", []map[string]any{route, list, int1833(changes1913, -1)}, kept},
		{"26 changes", []map[string]any{route, list, int1833(changes1913, 26)}, kept},
		{"changes as a string", []map[string]any{route, list, str1833(changes1913, "3")}, kept},
		{"changes as a double", []map[string]any{route, list, raw1833(changes1913, map[string]any{"doubleValue": 3.0})}, kept},
		{"changes beside a string", []map[string]any{route, list,
			raw1833(changes1913, map[string]any{"intValue": "3", "stringValue": "x"})}, kept},
		{"a path with a query", []map[string]any{str1833("http.route", "/reports?month=2026-12"), list}, params1913},
		// Paths a browser really shows: the last segment is an id, a key or a JWT, never part of a pattern.
		{"a path with a hex id", []map[string]any{
			str1833("http.route", "/reports/6f1c9a0e4b7d4c2f9a1b3c5d7e9f0a1b"), list}, params1913},
		{"a path with a UUID", []map[string]any{
			str1833("http.route", "/reports/6f1c9a0e-4b7d-4c2f-9a1b-3c5d7e9f0a1b"), list}, params1913},
		{"a path with a short dotted token", []map[string]any{
			str1833("http.route", "/reports/eyJhbGci.eyJzdWIi.c2ln"), list}, params1913},
		{"a method", []map[string]any{route, list, str1833("http.request.method", "GET")}, kept},
		{"a status code", []map[string]any{route, list, int1833("http.response.status_code", 200)}, kept},
		{"an abandoned mark", []map[string]any{route, list, bool1833("krateo.interaction.abandoned", true)}, kept},
		{"a page count", []map[string]any{route, list, int1833("krateo.page.widgets", 3)}, kept},
		{"the values", []map[string]any{route, list, raw1833("krateo.read_loop.values", strs1913("zq1913"))}, kept},
		{"an address", []map[string]any{route, list, str1833("url.full", "https://portal.example/reports")}, kept},
		{"a person", []map[string]any{route, list, str1833("enduser.id", "zq1913-person")}, kept},
		{"a key in another case", []map[string]any{route, list, int1833("Krateo.Read_Loop.Changes", 3)}, kept},
		{"the list twice", []map[string]any{route, list, raw1833(params1913, strs1913("range"))}, kept},
	}
	var spans []map[string]any
	for _, c := range cases {
		spans = append(spans, span1913(readLoop1913, map[string]any{"code": 2}, c.attrs...))
	}
	out, d := post1913(t, oneWidget1913, spans...)
	n := uint64(len(cases))
	if want := (deltas1913{accepted: n, attrs: n}); d != want {
		t.Errorf("counters moved by %+v, want %+v", d, want)
	}
	for i, s := range out {
		if got := keys1833(s); got != cases[i].keys {
			t.Errorf("%s: forwards [%s], want [%s]", cases[i].name, got, cases[i].keys)
		}
		if got, ok := names1913(s); !ok || fmt.Sprint(got) != "[month]" {
			t.Errorf("%s: the list was forwarded as %v, want [month]", cases[i].name, attr1833(s, params1913))
		}
	}
}

// The two read-loop keys are valid on krateo.widget.read.loop only. On every other forwarded span they are dropped and
// counted in attributes_dropped, never in read_loop_params_dropped.
//
// MUTATIONS (RED): either key added to another span's row; the span-name condition of the read-loop count removed.
func TestS1913_ReadLoopKeysAreDroppedOnEveryOtherSpan(t *testing.T) {
	names := []string{"krateo.widget.fetch", "krateo.page.load", "krateo.page.ready", "krateo.composition.open",
		"krateo.form.submit", "krateo.page.publish", "krateo.agentiko.claim.unbacked", "krateo.agentiko.a2a",
		"krateo.live.list.dropped"}
	if len(names)+1 != len(spanAllowlist) {
		t.Fatalf("this arm lists %d other spans, the allowlist has %d in all: add the new one here", len(names), len(spanAllowlist))
	}
	var spans []map[string]any
	for _, n := range names {
		spans = append(spans, span1913(n, nil, raw1833(params1913, strs1913("month")), int1833(changes1913, 3)))
	}
	out, d := post1913(t, oneWidget1913, spans...)
	n := uint64(len(names))
	if want := (deltas1913{accepted: n, attrs: 2 * n}); d != want {
		t.Errorf("counters moved by %+v, want %+v", d, want)
	}
	for i, s := range out {
		if got := keys1833(s); got != "" {
			t.Errorf("%s forwards [%s], want no attribute", names[i], got)
		}
	}
}

// The portal sends ERROR, and the ingest forwards whatever valid status the span has, or none, as on every span: a
// change of the portal's status must not make the reports disappear. A status that is not OTLP drops the span, as on
// every span.
//
// MUTATIONS (RED): a read-loop span refused unless its status is ERROR; its status set to ERROR.
func TestS1913_TheStatusIsForwardedAsSent(t *testing.T) {
	route := str1833("http.route", route1833)
	out, d := post1913(t, oneWidget1913,
		span1913(readLoop1913, nil, route),
		span1913(readLoop1913, map[string]any{"code": 0}, route),
		span1913(readLoop1913, map[string]any{"code": 1}, route),
		span1913(readLoop1913, map[string]any{"code": 2}, route),
		span1913(readLoop1913, map[string]any{"code": 3}, route),
	)
	if want := (deltas1913{accepted: 4, invalid: 1}); d != want {
		t.Errorf("counters moved by %+v, want %+v", d, want)
	}
	var got []int32
	for _, s := range out {
		got = append(got, int32(s.GetStatus().GetCode()))
	}
	if want := "[0 0 1 2]"; fmt.Sprint(got) != want {
		t.Errorf("forwarded the statuses %v, want %s", got, want)
	}
}

// The widget keys are checked as on krateo.widget.fetch: the shape first, then the informers, and with no informers
// all three are dropped.
//
// MUTATIONS (RED): boundWidgetAttrs applied to krateo.widget.fetch only; a widget key removed from the span's row.
func TestS1913_TheWidgetIsCheckedAgainstTheInformers(t *testing.T) {
	const res, ns, name = ",krateo.widget.resource", ",krateo.widget.namespace", ",krateo.widget.name"
	for _, c := range []struct {
		name    string
		widgets WidgetSet
		attrs   []map[string]any
		keys    string
		dropped uint64
	}{
		{"a widget snowplow holds", oneWidget1913, widget1913("tables", "demo", "t1"), base1913 + res + ns + name, 0},
		{"a widget that does not exist", oneWidget1913, widget1913("tables", "demo", "zq1913"), base1913 + res, 2},
		{"a plural nobody serves", oneWidget1913, widget1913("zq1913", "demo", "t1"), base1913, 3},
		{"a name that is no DNS name", oneWidget1913, widget1913("tables", "demo", "T 1"), base1913 + res, 2},
		{"no informers", nil, widget1913("tables", "demo", "t1"), base1913, 3},
	} {
		out, d := post1913(t, c.widgets, loop1913(c.attrs...))
		if want := (deltas1913{accepted: 1, attrs: c.dropped}); d != want {
			t.Errorf("%s: counters moved by %+v, want %+v", c.name, d, want)
		}
		if len(out) != 1 || keys1833(out[0]) != c.keys {
			t.Errorf("%s: forwards %v, want [%s]", c.name, out, c.keys)
		}
	}
}

// Neither the length nor the depth of a list sets what a request allocates, on the listed key and on a key nobody
// reads, and such a list never refuses the batch: until #1913 every list was scanned past.
//
// BOUND: 4 MiB per request, the bound TestS1015_DecodeAllocationIsBoundedByCaps holds for the same body cap.
//
// MUTATIONS (RED): flatStrings with no limit on the elements it builds.
func TestS1913_AHugeListIsNeitherBuiltNorRefused(t *testing.T) {
	const size = 500 << 10
	const element = `{"stringValue":"a"}`
	flat := `{"arrayValue":{"values":[` + strings.Repeat(element+",", size/(len(element)+1)-1) + element + `]}}`
	const open, shut = `{"arrayValue":{"values":[`, `]}}`
	deep := strings.Repeat(open, 3000) + element + strings.Repeat(shut, 3000) // under encoding/json's depth limit
	for _, c := range []struct{ name, key, value string }{
		{"a long list on the listed key", params1913, flat},
		{"a long list on a key nobody reads", "zq1913.list", flat},
		{"a deep list on the listed key", params1913, deep},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := strings.Replace(body1913(t, loop1913(raw1833(c.key, map[string]any{"stringValue": "ZQ1913"}))),
				`{"stringValue":"ZQ1913"}`, c.value, 1)
			if len(body) > MaxBodyBytes || !strings.Contains(body, `"arrayValue"`) {
				t.Fatalf("SETUP: the body has %d bytes and must carry the list", len(body))
			}
			const runs = 5
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := 0; i < runs; i++ {
				fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces")
				rec := httptest.NewRecorder()
				NewIngest(fwd, nil).ServeHTTP(rec, request1913("huge-1913", body))
				if rec.Code != http.StatusOK || len(fwd.queue) != 1 {
					t.Fatalf("status %d (%s), %d batches queued; want 200 and the span forwarded", rec.Code, rec.Body, len(fwd.queue))
				}
			}
			runtime.ReadMemStats(&after)
			if per := (after.TotalAlloc - before.TotalAlloc) / runs; per > 4<<20 {
				t.Fatalf("%.1f MiB allocated per request for a %d-byte body, bound 4 MiB", float64(per)/(1<<20), len(body))
			}
		})
	}
}

// Only the key that takes a list pays for walking one: a body full of small lists on other keys allocates what the same
// body allocates with a value nobody ever decodes in their place.
//
// BOUND: 1.5 times the control, the same body with kvlistValue for arrayValue. One JSON decoder per list alone more
// than doubles it.
//
// MUTATION (RED): every arrayValue walked while the body is decoded.
func TestS1913_SmallListsOnOtherKeysAreNotWalked(t *testing.T) {
	const spans, perSpan = 100, 64
	build := func(member string) string {
		attrs := make([]string, perSpan)
		for i := range attrs {
			attrs[i] = fmt.Sprintf(`{"key":"k%d","value":{%q:{"values":[{"stringValue":"a"}]}}}`, i, member)
		}
		span := fmt.Sprintf(`{"name":%q,"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"00f067aa0ba902b7",`+
			`"startTimeUnixNano":"1","endTimeUnixNano":"2","attributes":[%s]}`, readLoop1913, strings.Join(attrs, ","))
		return `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"krateo-frontend"}}]},` +
			`"scopeSpans":[{"spans":[` + strings.Repeat(span+",", spans-1) + span + `]}]}]}`
	}
	cost := func(member string) float64 {
		body := build(member)
		if len(body) > MaxBodyBytes {
			t.Fatalf("SETUP: %d bytes, over the body cap", len(body))
		}
		const runs = 5
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		for i := 0; i < runs; i++ {
			fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces")
			rec := httptest.NewRecorder()
			NewIngest(fwd, nil).ServeHTTP(rec, request1913("small-1913", body))
			if rec.Code != http.StatusOK || len(fwd.queue) != 1 {
				t.Fatalf("%s: status %d (%s), %d batches queued; want 200 and the spans forwarded", member, rec.Code, rec.Body, len(fwd.queue))
			}
		}
		runtime.ReadMemStats(&after)
		return float64(after.TotalAlloc-before.TotalAlloc) / runs
	}
	control, lists := cost("kvlistValue"), cost("arrayValue")
	t.Logf("%d lists: %.2f MiB per request, control %.2f MiB", spans*perSpan, lists/(1<<20), control/(1<<20))
	if lists > 1.5*control {
		t.Fatalf("%d small lists on keys nobody reads cost %.2f MiB per request, %.1f times the control", spans*perSpan, lists/(1<<20), lists/control)
	}
}

// The portal sends the span once per widget and page visit; a client that sends it by the thousand meets the limits
// every span meets. At one instant one user gets ten requests in, and all users together 2048 spans, which is four
// full batches: the fifth is refused 429 and not forwarded.
func TestS1913_AFloodMeetsTheExistingLimits(t *testing.T) {
	spans := make([]map[string]any, 512)
	for i := range spans {
		spans[i] = loop1913(raw1833(params1913, strs1913("month")))
	}
	body := body1913(t, spans...)
	if len(body) > MaxBodyBytes {
		t.Fatalf("SETUP: 512 read-loop spans take %d bytes, over the body cap", len(body))
	}
	fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces")
	in := NewIngest(fwd, nil)
	at := time.Unix(1766400000, 0)
	in.now = func() time.Time { return at }
	before := Read()
	var codes []int
	for i := 0; i < 12; i++ {
		rec := httptest.NewRecorder()
		in.ServeHTTP(rec, request1913("flood-1913", body))
		codes = append(codes, rec.Code)
	}
	after := Read()
	if want := "[200 200 200 200 429 429 429 429 429 429 429 429]"; fmt.Sprint(codes) != want {
		t.Errorf("answers %v, want %s", codes, want)
	}
	if n := len(fwd.queue); n != 4 {
		t.Errorf("%d batches queued for the collector, want 4 (2048 spans)", n)
	}
	if d := after.Spans["forward_rate_limited"] - before.Spans["forward_rate_limited"]; d != 6*512 {
		t.Errorf("forward_rate_limited moved by %d, want %d: requests 5 to 10 pass the user's limit, not the global one", d, 6*512)
	}
	if d := after.Requests["dropped_rate"] - before.Requests["dropped_rate"]; d != 2 {
		t.Errorf("dropped_rate moved by %d, want 2: requests 11 and 12 are over the user's burst", d)
	}
}
