package rum

// page_ready_1833_test.go — #1833: the browser RUM ingest forwards krateo.page.ready, the portal's page-speed span
// (frontend contract, frozen 2026-12-17; the count ceiling and the all-or-nothing pair added 2026-12-20): one per
// navigation, carrying only http.route (a template), krateo.navigation.type (hard or in-app), krateo.page.widgets and
// krateo.page.widgets_errored (intValues from 0 to 10000, forwarded together or not at all, and only when errored is
// at most widgets), krateo.page.incomplete and krateo.interaction.abandoned (bool true only). Any other key, or any
// value that fails its check, is dropped and counted in attributes_dropped; the span is still forwarded.
// krateo.page.load is unchanged.
//
// Each arm posts through the real Ingest.ServeHTTP (decode, filter, the attributes_dropped counter, the protobuf
// envelope) with a forwarder whose worker is never started, then reads the batch the handler queued: what the
// collector would have received. The counters are process-global, so every arm reads deltas; this package runs no
// arm in parallel. Each post uses its own user so no per-user limit applies. Span names and keys are literals, not
// the package's constants, so a change to the package cannot move the arm with it.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"

	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

const (
	pageReady1833 = "krateo.page.ready"
	route1833     = "/compositions/{namespace}/{name}"
)

type span1833 struct {
	name  string
	attrs []map[string]any
	// parent, when not nil, is sent as the span's parentSpanId; nil sends no parentSpanId member (a root span).
	parent any
}

func str1833(k, v string) map[string]any {
	return map[string]any{"key": k, "value": map[string]any{"stringValue": v}}
}

// int1833 encodes v as the proto3 JSON mapping of an int64 does: a decimal string.
func int1833(k string, v int64) map[string]any {
	return map[string]any{"key": k, "value": map[string]any{"intValue": strconv.FormatInt(v, 10)}}
}

func bool1833(k string, v bool) map[string]any {
	return map[string]any{"key": k, "value": map[string]any{"boolValue": v}}
}

func raw1833(k string, value map[string]any) map[string]any {
	return map[string]any{"key": k, "value": value}
}

// everyAttr1833 is a krateo.page.ready attribute set carrying every allowed key with a value that passes its check.
func everyAttr1833(navType string, widgets, errored int64) []map[string]any {
	return []map[string]any{
		str1833("http.route", route1833),
		str1833("krateo.navigation.type", navType),
		int1833("krateo.page.widgets", widgets),
		int1833("krateo.page.widgets_errored", errored),
		bool1833("krateo.page.incomplete", true),
		bool1833("krateo.interaction.abandoned", true),
	}
}

// serve1833 posts spans as user through Ingest.ServeHTTP and requires 200. It returns the forwarder (never started)
// and the counters before and after the request.
func serve1833(t *testing.T, user string, spans ...span1833) (*Forwarder, Snapshot, Snapshot) {
	t.Helper()
	var js []map[string]any
	for i, s := range spans {
		sp := map[string]any{
			"traceId":           "0af7651916cd43dd8448eb211c80319c",
			"spanId":            fmt.Sprintf("%016x", i+1),
			"name":              s.name,
			"kind":              1,
			"startTimeUnixNano": "1765958400000000000",
			"endTimeUnixNano":   "1765958401250000000",
			"attributes":        s.attrs,
		}
		if s.parent != nil {
			sp["parentSpanId"] = s.parent
		}
		js = append(js, sp)
	}
	body, err := json.Marshal(map[string]any{"resourceSpans": []map[string]any{{
		"resource":   map[string]any{"attributes": []map[string]any{str1833("service.name", ServiceName)}},
		"scopeSpans": []map[string]any{{"spans": js}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	fwd := mustForwarder(t, "http://127.0.0.1:1/v1/traces") // never started: the queued batch is read by the caller
	in := NewIngest(fwd, nil)
	req := httptest.NewRequest(http.MethodPost, Path, strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user})))
	before := Read()
	rec := httptest.NewRecorder()
	in.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d (%s), want 200", rec.Code, rec.Body)
	}
	return fwd, before, Read()
}

// post1833 posts spans as user through Ingest.ServeHTTP, requires 200 and every span forwarded, and returns the
// forwarded spans and the attributes_dropped delta.
func post1833(t *testing.T, user string, spans ...span1833) ([]*tracepb.Span, uint64) {
	t.Helper()
	fwd, before, after := serve1833(t, user, spans...)
	if d := after.Spans["accepted"] - before.Spans["accepted"]; d != uint64(len(spans)) {
		t.Fatalf("spans accepted delta %d, want %d: every span is forwarded", d, len(spans))
	}
	dropped := after.Attributes - before.Attributes
	var b batch
	select {
	case b = <-fwd.queue:
	default:
		t.Fatal("no batch queued for the collector")
	}
	var out collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(b.body, &out); err != nil {
		t.Fatalf("queued batch: %v", err)
	}
	got := out.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()
	if len(got) != len(spans) {
		t.Fatalf("forwarded %d spans, want %d", len(got), len(spans))
	}
	for i, s := range got {
		if s.GetName() != spans[i].name {
			t.Fatalf("span %d is %s, want %s", i, s.GetName(), spans[i].name)
		}
	}
	return got, dropped
}

func keys1833(s *tracepb.Span) string {
	var keys []string
	for _, a := range s.GetAttributes() {
		keys = append(keys, a.GetKey())
	}
	return strings.Join(keys, ",")
}

func attr1833(s *tracepb.Span, key string) *commonpb.AnyValue {
	for _, a := range s.GetAttributes() {
		if a.GetKey() == key {
			return a.GetValue()
		}
	}
	return nil
}

const allKeys1833 = "http.route,krateo.navigation.type,krateo.page.widgets,krateo.page.widgets_errored," +
	"krateo.page.incomplete,krateo.interaction.abandoned"

// A krateo.page.ready span carrying every allowed attribute is forwarded with all of them, each as its OTLP type:
// http.route and krateo.navigation.type strings, the two counts ints, the two marks bool true. Both navigation
// types pass, as do the bounds of the counts (0 widgets, errored equal to widgets, the ceiling 10000). incomplete and abandoned are
// forwarded together: the ingest adds no rule between them. Nothing is dropped.
//
// MUTATIONS (RED, shown in the PR): the krateo.page.ready row removed from spanAllowlist (the span is dropped by
// name); "in-app" missing from navigationTypes; the pair bound compared with < instead of <=; widgetCount refusing
// 0; widgetCount's ceiling one lower (< MaxPageWidgets).
func TestS1833_PageReadyForwardsEveryAttribute(t *testing.T) {
	cases := []struct {
		nav              string
		widgets, errored int64
	}{
		{"hard", 12, 3},
		{"in-app", 7, 0},
		{"hard", 0, 0},         // a route with no widget
		{"in-app", 5, 5},       // every widget errored: errored == widgets is allowed
		{"hard", 10000, 10000}, // the contract's ceiling (2026-12-20) is forwarded
	}
	var spans []span1833
	for _, c := range cases {
		spans = append(spans, span1833{name: pageReady1833, attrs: everyAttr1833(c.nav, c.widgets, c.errored)})
	}
	out, dropped := post1833(t, "page-ready-every-attr", spans...)
	if dropped != 0 {
		t.Errorf("attributes_dropped delta %d, want 0", dropped)
	}
	for i, s := range out {
		c := cases[i]
		if got := keys1833(s); got != allKeys1833 {
			t.Errorf("span %d forwards [%s], want [%s]", i, got, allKeys1833)
		}
		if v := attr1833(s, "http.route").GetStringValue(); v != route1833 {
			t.Errorf("span %d: http.route %q, want %q", i, v, route1833)
		}
		if v := attr1833(s, "krateo.navigation.type").GetStringValue(); v != c.nav {
			t.Errorf("span %d: krateo.navigation.type %q, want %q", i, v, c.nav)
		}
		for key, want := range map[string]int64{"krateo.page.widgets": c.widgets, "krateo.page.widgets_errored": c.errored} {
			iv, isInt := attr1833(s, key).GetValue().(*commonpb.AnyValue_IntValue)
			if !isInt || iv.IntValue != want {
				t.Errorf("span %d: %s forwarded as %v, want intValue %d", i, key, attr1833(s, key), want)
			}
		}
		for _, key := range []string{"krateo.page.incomplete", "krateo.interaction.abandoned"} {
			bv, isBool := attr1833(s, key).GetValue().(*commonpb.AnyValue_BoolValue)
			if !isBool || !bv.BoolValue {
				t.Errorf("span %d: %s forwarded as %v, want bool true", i, key, attr1833(s, key))
			}
		}
	}
}

// Each attribute that fails its check is dropped and counted, and the span is still forwarded with the attributes
// that pass: a navigation type outside the set, a negative count or one above 10000, a count sent as a string or a
// double (or with any other member beside its intValue), a false (or non-bool) mark, a page-level key the contract
// does not list on this span, an unknown key, an identity key and a concrete path with a query string. The two
// counts are a pair, forwarded all or nothing (frontend contract, 2026-12-20): when either fails its own check, when
// errored is above widgets, or when one is sent without the other, neither is forwarded, and each one sent is
// counted.
//
// MUTATIONS (RED, shown in the PR): boundCountPairs not called from buildSpan; boundCountPairs dropping only the
// errored count (widgets kept, the rule before 2026-12-20); widgetCount without the ceiling; widgetCount accepting
// a negative; widgetCount without the one-member check; navigationType accepting any string; http.request.method
// listed on the span.
func TestS1833_PageReadyBadValuesDroppedAndCounted(t *testing.T) {
	pair := []map[string]any{int1833("krateo.page.widgets", 4), int1833("krateo.page.widgets_errored", 1)}
	base := func(extra ...map[string]any) []map[string]any {
		return append(append([]map[string]any{str1833("http.route", route1833)}, pair...), extra...)
	}
	const baseKeys = "http.route,krateo.page.widgets,krateo.page.widgets_errored"
	counts := func(widgets, errored map[string]any) []map[string]any {
		attrs := []map[string]any{str1833("http.route", route1833)}
		for _, a := range []map[string]any{widgets, errored} {
			if a != nil {
				attrs = append(attrs, a)
			}
		}
		return attrs
	}
	w := func(v int64) map[string]any { return int1833("krateo.page.widgets", v) }
	e := func(v int64) map[string]any { return int1833("krateo.page.widgets_errored", v) }
	cases := []struct {
		name     string
		attrs    []map[string]any
		wantKeys string
		dropped  uint64
	}{
		{"navigation type soft", base(str1833("krateo.navigation.type", "soft")), baseKeys, 1},
		{"navigation type HARD", base(str1833("krateo.navigation.type", "HARD")), baseKeys, 1},
		{"navigation type in_app", base(str1833("krateo.navigation.type", "in_app")), baseKeys, 1},
		{"navigation type empty", base(str1833("krateo.navigation.type", "")), baseKeys, 1},
		{"navigation type as bool", base(bool1833("krateo.navigation.type", true)), baseKeys, 1},
		{"navigation type beside an int", base(raw1833("krateo.navigation.type",
			map[string]any{"stringValue": "hard", "intValue": "1"})), baseKeys, 1},

		// A widgets value that fails its own check: it is dropped, and the errored count goes with it.
		{"widgets negative", counts(w(-1), e(0)), "http.route", 2},
		{"widgets above the ceiling", counts(w(10001), e(0)), "http.route", 2},
		{"widgets as string", counts(str1833("krateo.page.widgets", "4"), e(1)), "http.route", 2},
		{"widgets as double", counts(raw1833("krateo.page.widgets", map[string]any{"doubleValue": 4.0}), e(1)),
			"http.route", 2},
		{"widgets beside a double", counts(raw1833("krateo.page.widgets",
			map[string]any{"intValue": "4", "doubleValue": 4.0}), e(1)), "http.route", 2},
		{"widgets as bool", counts(bool1833("krateo.page.widgets", true), e(1)), "http.route", 2},

		// An errored value that fails its own check: it is dropped, and the widgets count goes with it.
		{"errored negative", counts(w(4), e(-1)), "http.route", 2},
		{"errored above the ceiling", counts(w(10000), e(10001)), "http.route", 2},
		{"errored as string", counts(w(4), str1833("krateo.page.widgets_errored", "1")), "http.route", 2},
		{"errored as double", counts(w(4), raw1833("krateo.page.widgets_errored", map[string]any{"doubleValue": 1.0})),
			"http.route", 2},

		// The pair rule: errored above widgets, or one count without the other, drops what was sent.
		{"errored above widgets", counts(w(4), e(5)), "http.route", 2},
		{"errored above widgets, errored first", counts(e(5), w(4)), "http.route", 2},
		{"errored with no widgets", counts(nil, e(0)), "http.route", 1},
		{"widgets with no errored", counts(w(4), nil), "http.route", 1},

		{"incomplete false", base(bool1833("krateo.page.incomplete", false)), baseKeys, 1},
		{`incomplete "true"`, base(str1833("krateo.page.incomplete", "true")), baseKeys, 1},
		{"incomplete as int", base(int1833("krateo.page.incomplete", 1)), baseKeys, 1},
		{"abandoned false", base(bool1833("krateo.interaction.abandoned", false)), baseKeys, 1},
		{"abandoned beside a string", base(raw1833("krateo.interaction.abandoned",
			map[string]any{"boolValue": true, "stringValue": "x"})), baseKeys, 1},

		{"http.request.method", base(str1833("http.request.method", "GET")), baseKeys, 1},
		{"http.response.status_code", base(int1833("http.response.status_code", 200)), baseKeys, 1},
		{"unknown key", base(int1833("krateo.page.widgets_total", 4)), baseKeys, 1},
		{"identity key", base(str1833("enduser.id", "zq1833-person")), baseKeys, 1},
		{"key case variant", base(str1833("Krateo.Navigation.Type", "hard")), baseKeys, 1},
		{"route with a query string", append([]map[string]any{str1833("http.route", "/compositions?ns=team-a")},
			pair...), "krateo.page.widgets,krateo.page.widgets_errored", 1},
	}
	var spans []span1833
	var want uint64
	for _, c := range cases {
		spans = append(spans, span1833{name: pageReady1833, attrs: c.attrs})
		want += c.dropped
	}
	out, dropped := post1833(t, "page-ready-bad-values", spans...)
	if dropped != want {
		t.Errorf("attributes_dropped delta %d, want %d (one per failing attribute)", dropped, want)
	}
	for i, s := range out {
		if got := keys1833(s); got != cases[i].wantKeys {
			t.Errorf("%s: forwards [%s], want [%s]", cases[i].name, got, cases[i].wantKeys)
		}
	}
}

// The pair rule is per span and does not depend on the order of the attributes or on repeated keys:
//   - a valid pair on one span is not judged by another span's counts;
//   - errored above widgets drops both, whichever comes first;
//   - a repeated key: buildSpan keeps the first value that passes its check and drops (and counts) the others,
//     before the pair rule runs, so the pair is judged on those first valid values, deterministically.
//
// MUTATION (RED, shown in the PR): boundCountPairs dropping only the errored count.
func TestS1833_CountPairIsPerSpanAndAllOrNothing(t *testing.T) {
	w := func(v int64) map[string]any { return int1833("krateo.page.widgets", v) }
	e := func(v int64) map[string]any { return int1833("krateo.page.widgets_errored", v) }
	const both = "krateo.page.widgets,krateo.page.widgets_errored"
	cases := []struct {
		name             string
		attrs            []map[string]any
		wantKeys         string
		widgets, errored int64 // the forwarded values, when wantKeys carries them
		dropped          uint64
	}{
		{"valid pair", []map[string]any{w(100), e(0)}, both, 100, 0, 0},
		{"errored above widgets", []map[string]any{w(2), e(3)}, "", 0, 0, 2},
		{"valid pair, errored first", []map[string]any{e(1), w(2)}, "krateo.page.widgets_errored,krateo.page.widgets", 2, 1, 0},
		{"errored above widgets, errored first", []map[string]any{e(3), w(2)}, "", 0, 0, 2},
		// widgets 2 is kept, the repeat 9 dropped; then errored 3 > 2 drops the pair.
		{"repeated widgets, the first bounds", []map[string]any{w(2), w(9), e(3)}, "", 0, 0, 3},
		// the first widgets fails its check; the second (5) is the first valid value and bounds errored 3.
		{"repeated widgets, the first valid bounds", []map[string]any{
			str1833("krateo.page.widgets", "9"), w(5), e(3)}, both, 5, 3, 1},
		// errored 1 is kept, the repeat 9 dropped; the pair (2, 1) is forwarded.
		{"repeated errored, the first counts", []map[string]any{w(2), e(1), e(9)}, both, 2, 1, 1},
	}
	var spans []span1833
	var want uint64
	for _, c := range cases {
		spans = append(spans, span1833{name: pageReady1833, attrs: c.attrs})
		want += c.dropped
	}
	out, dropped := post1833(t, "page-ready-pair-scope", spans...)
	if dropped != want {
		t.Errorf("attributes_dropped delta %d, want %d", dropped, want)
	}
	for i, s := range out {
		c := cases[i]
		if got := keys1833(s); got != c.wantKeys {
			t.Errorf("%s: forwards [%s], want [%s]", c.name, got, c.wantKeys)
			continue
		}
		if c.wantKeys == "" {
			continue
		}
		if v := attr1833(s, "krateo.page.widgets").GetIntValue(); v != c.widgets {
			t.Errorf("%s: krateo.page.widgets=%d, want %d", c.name, v, c.widgets)
		}
		if v := attr1833(s, "krateo.page.widgets_errored").GetIntValue(); v != c.errored {
			t.Errorf("%s: krateo.page.widgets_errored=%d, want %d", c.name, v, c.errored)
		}
	}
}

// krateo.page.load is unchanged: it forwards http.route, http.request.method and http.response.status_code exactly
// as before, nothing is dropped from a span that sends only those, and the keys krateo.page.ready adds are not
// valid on it (dropped and counted, the span still forwarded).
//
// MUTATION (RED, shown in the PR): the krateo.page.ready keys added to the krateo.page.load row.
func TestS1833_PageLoadUnchanged(t *testing.T) {
	load := func(extra ...map[string]any) span1833 {
		return span1833{name: "krateo.page.load", attrs: append([]map[string]any{
			str1833("http.route", route1833),
			str1833("http.request.method", "GET"),
			int1833("http.response.status_code", 200),
		}, extra...)}
	}
	const loadKeys = "http.route,http.request.method,http.response.status_code"

	out, dropped := post1833(t, "page-load-as-before", load())
	if dropped != 0 {
		t.Errorf("attributes_dropped delta %d, want 0", dropped)
	}
	if got := keys1833(out[0]); got != loadKeys {
		t.Errorf("krateo.page.load forwards [%s], want [%s]", got, loadKeys)
	}
	if iv, ok := attr1833(out[0], "http.response.status_code").GetValue().(*commonpb.AnyValue_IntValue); !ok || iv.IntValue != 200 {
		t.Errorf("krateo.page.load http.response.status_code forwarded as %v, want intValue 200", attr1833(out[0], "http.response.status_code"))
	}

	out, dropped = post1833(t, "page-load-ready-keys", load(
		str1833("krateo.navigation.type", "hard"),
		int1833("krateo.page.widgets", 4),
		int1833("krateo.page.widgets_errored", 1),
		bool1833("krateo.page.incomplete", true),
		bool1833("krateo.interaction.abandoned", true),
	))
	if dropped != 5 {
		t.Errorf("attributes_dropped delta %d, want 5 (every krateo.page.ready key)", dropped)
	}
	if got := keys1833(out[0]); got != loadKeys {
		t.Errorf("krateo.page.load forwards [%s], want [%s]", got, loadKeys)
	}
}

// The four keys krateo.page.ready adds (krateo.navigation.type, krateo.page.widgets, krateo.page.widgets_errored,
// krateo.page.incomplete) are valid on krateo.page.ready only. On the three interaction spans and on
// krateo.widget.fetch each is dropped and counted, the span is still forwarded, and the span's own keys are kept
// as before. (krateo.page.load is covered by TestS1833_PageLoadUnchanged.)
//
// MUTATION (RED, shown in the PR): krateo.page.widgets and krateo.navigation.type added to the
// krateo.composition.open row of spanAllowlist (the review's surviving mutant).
func TestS1833_PageReadyKeysDroppedOnEveryOtherSpan(t *testing.T) {
	readyKeys := []map[string]any{
		str1833("krateo.navigation.type", "in-app"),
		int1833("krateo.page.widgets", 4),
		int1833("krateo.page.widgets_errored", 1),
		bool1833("krateo.page.incomplete", true),
	}
	interaction := func(name string) span1833 {
		return span1833{name: name, attrs: append([]map[string]any{
			str1833("http.route", route1833),
			str1833("http.request.method", "POST"),
			int1833("http.response.status_code", 201),
		}, readyKeys...)}
	}
	const httpKeys = "http.route,http.request.method,http.response.status_code"
	spans := []span1833{
		interaction("krateo.composition.open"),
		interaction("krateo.form.submit"),
		interaction("krateo.page.publish"),
		// krateo.widget.fetch's http.route must be one of snowplow's registered routes, which this ingest (no
		// RouteSet) has none of; the span is sent with the four keys only.
		{name: "krateo.widget.fetch", attrs: readyKeys},
	}
	want := []string{httpKeys, httpKeys, httpKeys, ""}
	out, dropped := post1833(t, "page-ready-keys-elsewhere", spans...)
	if dropped != 16 {
		t.Errorf("attributes_dropped delta %d, want 16 (the four krateo.page.ready keys on each of 4 spans)", dropped)
	}
	for i, s := range out {
		if got := keys1833(s); got != want[i] {
			t.Errorf("%s forwards [%s], want [%s]", spans[i].name, got, want[i])
		}
	}
}

// krateo.page.ready is a root span (the frontend sends it as its own trace, no parentSpanId, on hard loads and on
// in-app navigation). The ingest neither requires nor refuses a parent: buildSpan checks only the hex form of a
// parentSpanId that is present, for every span name alike. So a root page.ready (no parentSpanId member, or an
// empty one) is forwarded with no parent, and a child one is forwarded with its parent as sent. The spans carry
// the contract's shapes: complete, incomplete alone, abandoned alone.
//
// MUTATIONS (RED, shown in the PR): buildSpan refusing a span with no parentSpanId; buildSpan dropping the parent.
func TestS1833_PageReadyRootOrChildIsForwarded(t *testing.T) {
	const parentHex = "b7ad6b7169203331"
	attrs := func(nav string, widgets, errored int64, mark ...map[string]any) []map[string]any {
		return append([]map[string]any{
			str1833("http.route", route1833),
			str1833("krateo.navigation.type", nav),
			int1833("krateo.page.widgets", widgets),
			int1833("krateo.page.widgets_errored", errored),
		}, mark...)
	}
	cases := []struct {
		name       string
		span       span1833
		wantKeys   string
		wantParent string
	}{
		{"root, hard, complete, no parentSpanId member",
			span1833{name: pageReady1833, attrs: attrs("hard", 9, 0)},
			"http.route,krateo.navigation.type,krateo.page.widgets,krateo.page.widgets_errored", ""},
		{"root, in-app, incomplete, empty parentSpanId",
			span1833{name: pageReady1833, attrs: attrs("in-app", 6, 1, bool1833("krateo.page.incomplete", true)), parent: ""},
			"http.route,krateo.navigation.type,krateo.page.widgets,krateo.page.widgets_errored,krateo.page.incomplete", ""},
		{"root, in-app, abandoned",
			span1833{name: pageReady1833, attrs: attrs("in-app", 3, 0, bool1833("krateo.interaction.abandoned", true))},
			"http.route,krateo.navigation.type,krateo.page.widgets,krateo.page.widgets_errored,krateo.interaction.abandoned", ""},
		{"child, hard",
			span1833{name: pageReady1833, attrs: attrs("hard", 2, 2), parent: parentHex},
			"http.route,krateo.navigation.type,krateo.page.widgets,krateo.page.widgets_errored", parentHex},
	}
	var spans []span1833
	for _, c := range cases {
		spans = append(spans, c.span)
	}
	out, dropped := post1833(t, "page-ready-root-or-child", spans...)
	if dropped != 0 {
		t.Errorf("attributes_dropped delta %d, want 0", dropped)
	}
	for i, s := range out {
		c := cases[i]
		if got := keys1833(s); got != c.wantKeys {
			t.Errorf("%s: forwards [%s], want [%s]", c.name, got, c.wantKeys)
		}
		if got := fmt.Sprintf("%x", s.GetParentSpanId()); got != c.wantParent {
			t.Errorf("%s: forwarded parentSpanId %q, want %q", c.name, got, c.wantParent)
		}
	}
	for i, key := range map[int]string{1: "krateo.page.incomplete", 2: "krateo.interaction.abandoned"} {
		if bv, ok := attr1833(out[i], key).GetValue().(*commonpb.AnyValue_BoolValue); !ok || !bv.BoolValue {
			t.Errorf("%s: %s forwarded as %v, want bool true", cases[i].name, key, attr1833(out[i], key))
		}
	}

	// Control: the parent check is the id's form only, the same for every span name. A malformed parentSpanId
	// drops the whole span (dropped_invalid) on krateo.page.ready as on krateo.page.load, and nothing is accepted.
	fwd, before, after := serve1833(t, "page-ready-bad-parent",
		span1833{name: pageReady1833, attrs: attrs("hard", 1, 0), parent: "not-a-hex-span-id"},
		span1833{name: "krateo.page.load", attrs: []map[string]any{str1833("http.route", route1833)}, parent: "00"},
	)
	if d := after.Spans["dropped_invalid"] - before.Spans["dropped_invalid"]; d != 2 {
		t.Errorf("spans dropped_invalid delta %d, want 2 (a malformed parentSpanId, on either span name)", d)
	}
	if d := after.Spans["accepted"] - before.Spans["accepted"]; d != 0 {
		t.Errorf("spans accepted delta %d, want 0", d)
	}
	select {
	case <-fwd.queue:
		t.Error("a batch was queued for spans that are all invalid")
	default:
	}
}
