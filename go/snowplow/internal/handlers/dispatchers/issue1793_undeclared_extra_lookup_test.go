package dispatchers

// issue1793_undeclared_extra_lookup_test.go — #1793: the READ side of the F6
// quarantine. A widget whose widgetDataTemplate reads `.x` WITHOUT declaring x
// in spec.keyExtras: x drops from the lookup key (effectiveKeyExtras), so a
// request carrying x derives the SAME key as a request carrying none. The rule
// (Diego, 2026-12-10): such a request is a lookup MISS, with no Put, when the
// widget's templates can READ the extra; a widget that cannot read it keeps its
// hits.
//
// Every arm drives the REAL widgetsHandler.ServeHTTP and the REAL
// widgets.Resolve (only the object fetch and the coarse RBAC verdict are
// seamed, as in servehttp_orchestration_test.go; discovery + CRD come from a
// local fake). To tell a hit from a fresh resolve whose body happens to equal
// the stored one, a request first stores its cell, the cell's body is then
// REPLACED by a sentinel, and the arm reads which body request 2 was served:
// the sentinel is a hit, anything else a fresh resolve.

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	crdschema "github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	k1793Value    = "zz-extra-value-1793" // a request value that must never reach a log line or label
	k1793Sentinel = "CELL"
)

type k1793Env struct {
	t      *testing.T
	srvURL string
	logs   *bytes.Buffer
	log    *slog.Logger
}

func k1793Setup(t *testing.T) *k1793Env {
	t.Helper()
	h1BuildWatcher(t)
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	crdschema.InvalidateCRDSchemaMemo()
	t.Cleanup(crdschema.InvalidateCRDSchemaMemo)
	ResetUndeclaredExtraReadMissForTest()
	ResetWidgetExtrasReadMemoForTest()
	t.Cleanup(ResetUndeclaredExtraReadMissForTest)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if !h643ServeDiscovery(rw, r.URL.Path) {
			rw.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	logs := &bytes.Buffer{}
	return &k1793Env{t: t, srvURL: srv.URL, logs: logs,
		log: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}
}

// ctx is the requester as the auth middleware leaves one: identity plus the
// user's own endpoint (the resourcesRefs step reads it).
func (e *k1793Env) ctx() context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(e.log),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srvURL, Token: "tok"}))
}

// titleSpec is a widget whose title is the jq program (no keyExtras unless
// declared).
func titleSpec(expr string, declared ...string) map[string]any {
	spec := map[string]any{
		"widgetData": map[string]any{},
		"widgetDataTemplate": []any{
			map[string]any{"forPath": "title", "expression": expr},
		},
	}
	if len(declared) > 0 {
		ke := []any{}
		for _, d := range declared {
			ke = append(ke, d)
		}
		spec["keyExtras"] = ke
	}
	return spec
}

func (e *k1793Env) serve(spec map[string]any, query string) string {
	e.t.Helper()
	cr := h1WidgetUnstructured(spec)
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer func() { r2(); r1() }()
	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.srvURL}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call"+query, nil).WithContext(e.ctx()))
	if rec.Code != 200 {
		e.t.Fatalf("widgets /call%s: %d %s", query, rec.Code, psTrunc(rec.Body.String(), 300))
	}
	return rec.Body.String()
}

func extrasQuery(js string) string { return "?extras=" + url.QueryEscape(js) }

// poisonPerUserCell replaces the body of the no-extras per-user cell request 1
// stored with the sentinel, and fails the arm unless that is the very cell the
// extras request's lookup key addresses (the keys are frozen: they must agree).
func (e *k1793Env) poisonPerUserCell(spec map[string]any, reqExtras map[string]any) {
	e.t.Helper()
	cr := h1WidgetUnstructured(spec)
	key0, handle, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, nil))
	key1, _, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, reqExtras))
	if handle == nil || key0 == "" {
		e.t.Fatalf("PRECONDITION: a live handle and key")
	}
	entry, ok := handle.Get(key0)
	if !ok {
		e.t.Fatalf("PRECONDITION: request 1 must have stored its cell under %q", key0)
	}
	raw := bytes.Replace(entry.RawJSON, []byte(`"none"`), []byte(`"`+k1793Sentinel+`"`), 1)
	if bytes.Equal(raw, entry.RawJSON) && !bytes.Contains(raw, []byte(k1793Sentinel)) {
		e.t.Fatalf("PRECONDITION: request 1 body must carry the no-extras title: %s", psTrunc(string(entry.RawJSON), 3000))
	}
	putFixture(handle, key0, &cache.ResolvedEntry{RawJSON: raw, Inputs: entry.Inputs})
	if key1 != key0 {
		e.t.Fatalf("keys moved: the extras request must derive the SAME key as the bare one (frozen); %q vs %q", key1, key0)
	}
}

func (e *k1793Env) misses() map[[2]string]uint64 { return UndeclaredExtraReadMissSnapshot() }

func (e *k1793Env) gvr() string { return h1WidgetGVR.String() }

// ---------------------------------------------------------------------------
// the acceptance test (request 1 stores; request 2 carries an undeclared extra
// the template reads)
// ---------------------------------------------------------------------------

// TestWidgetLookup_UndeclaredExtraReadByTemplate_ServedFreshResolve is the
// CORRECT behaviour for #1793: request 2 (x=one) must not be served a body that
// ignores x.
func TestWidgetLookup_UndeclaredExtraReadByTemplate_ServedFreshResolve(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	body1 := e.serve(spec, "")
	t.Logf("request 1 (no extras) body: %s", psTrunc(body1, 600))
	if n := len(cache.ResolvedCache().KeysForTest()); n == 0 {
		t.Fatalf("PRECONDITION: request 1 must store a cell (keys=%d)", n)
	}
	body2 := e.serve(spec, extrasQuery(`{"x":"one"}`))
	t.Logf("request 2 (extras x=one) body: %s", psTrunc(body2, 600))
	if body2 == body1 {
		t.Errorf("#1793: request 2 carrying x was served request 1's cached body byte-for-byte")
	}
	if !strings.Contains(body2, `"title":"one"`) {
		t.Errorf("#1793: request 2's body does not reflect x=one (a fresh resolve would echo it)")
	}
}

// ---------------------------------------------------------------------------
// the rule, case by case
// ---------------------------------------------------------------------------

func TestWidgetLookup_UndeclaredExtraNotRead_StillAHit(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .y // "none" }`) // reads y, never x
	e.serve(spec, "")
	e.poisonPerUserCell(spec, map[string]any{"x": "one"})
	body := e.serve(spec, extrasQuery(`{"x":"one"}`))
	if !strings.Contains(body, `"`+k1793Sentinel+`"`) {
		t.Fatalf("an undeclared extra the widget cannot read must keep its hit; served %s", psTrunc(body, 300))
	}
	if n := len(e.misses()); n != 0 {
		t.Fatalf("no read miss may be counted for an unread extra: %v", e.misses())
	}
}

func TestWidgetLookup_UndeclaredExtraReadWholeInput_IsAMiss(t *testing.T) {
	for name, expr := range map[string]string{
		"dot":        `${ . | tojson | if length > 0 then "none" else "none" end }`,
		"to_entries": `${ to_entries | map(.key) | join(",") | if . == "x" then "x-seen" else "none" end }`,
		"keys":       `${ keys | length | tostring | if . == "1" then "none" else "none" end }`,
	} {
		t.Run(name, func(t *testing.T) {
			e := k1793Setup(t)
			spec := titleSpec(expr)
			e.serve(spec, "")
			e.poisonPerUserCell(spec, map[string]any{"x": "one"})
			body := e.serve(spec, extrasQuery(`{"x":"one"}`))
			if strings.Contains(body, `"`+k1793Sentinel+`"`) {
				t.Fatalf("a whole-input read cannot be proven not to read x: it must be a miss, served the cell: %s", psTrunc(body, 300))
			}
			if got := e.misses()[[2]string{e.gvr(), unanalysableExtraKey}]; got != 1 {
				t.Fatalf("the unprovable read must count once under %q, got %v", unanalysableExtraKey, e.misses())
			}
		})
	}
}

// A dynamic key and an unparsable program count as read.
func TestWidgetLookup_UndeclaredExtraDynamicKeyOrParseFailure_IsAMiss(t *testing.T) {
	for name, expr := range map[string]string{
		"dynamic_key": `${ .["x"] as $k | (.[$k] // "none") }`,
		"unparsable":  `${ .x | | }`,
	} {
		t.Run(name, func(t *testing.T) {
			e := k1793Setup(t)
			spec := titleSpec(expr)
			// An unparsable program fails the resolve itself; the lookup decision
			// is what is under test, so read it directly.
			read, unprovable := undeclaredReadExtras(e.ctx(), e.gvr(), h1NS, h1WName,
				h1WidgetUnstructured(spec).Object, map[string]any{"x": "one"})
			if len(read)+len(unprovable) != 1 {
				t.Fatalf("%s must count as read: read=%v unprovable=%v", name, read, unprovable)
			}
		})
	}
}

// A template that reads x only through a resourcesRefsTemplate ITERATOR.
func TestWidgetLookup_UndeclaredExtraReadOnlyByResourcesRefsIterator_IsAMiss(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ "none" }`)
	spec["resourcesRefsTemplate"] = []any{map[string]any{
		"iterator": `${ .x // [] }`,
		"template": map[string]any{"id": "c", "apiVersion": "v1", "resource": "configmaps", "namespace": "ns", "name": `${ . }`, "verb": "GET"},
	}}
	e.serve(spec, "")
	e.poisonPerUserCell(spec, map[string]any{"x": []any{}})
	body := e.serve(spec, extrasQuery(`{"x":[]}`))
	if strings.Contains(body, `"`+k1793Sentinel+`"`) {
		t.Fatalf("an extra read only by a resourcesRefsTemplate iterator must be a miss, served the cell: %s", psTrunc(body, 300))
	}
	if got := e.misses()[[2]string{e.gvr(), "x"}]; got != 1 {
		t.Fatalf("the miss must be counted under the key x: %v", e.misses())
	}
	// And the same widget: an extra the iterator does not read keeps its hit.
	e.poisonPerUserCell(spec, map[string]any{"z": "one"})
	if body := e.serve(spec, extrasQuery(`{"z":"one"}`)); !strings.Contains(body, `"`+k1793Sentinel+`"`) {
		t.Fatalf("an extra no template reads must keep its hit: %s", psTrunc(body, 300))
	}
}

// A DECLARED extra is unchanged: it partitions the key (fresh cell), and no read
// miss is counted.
func TestWidgetLookup_DeclaredExtra_Unchanged(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`, "x")
	body1 := e.serve(spec, "")
	body2 := e.serve(spec, extrasQuery(`{"x":"one"}`))
	if body2 == body1 || !strings.Contains(body2, `"title":"one"`) || !strings.Contains(body1, `"title":"none"`) {
		t.Fatalf("control: a DECLARED extra must yield its own fresh body echoing x")
	}
	// And its own cell is a hit the second time.
	e.serve(spec, extrasQuery(`{"x":"one"}`))
	if n := len(e.misses()); n != 0 {
		t.Fatalf("a declared extra is never a read miss: %v", e.misses())
	}
}

// The content-cell lookup (the identity-free shared cell the F2 walker fills): a
// request carrying a read undeclared extra must not be served it; one carrying an
// unread extra still is.
func TestWidgetLookup_UndeclaredExtra_ContentCellLookup(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	cr := h1WidgetUnstructured(spec)
	body1 := e.serve(spec, "")
	contentKey, h, in := dispatchWidgetContentKey(e.ctx(), h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, nil))
	if h == nil || contentKey == "" {
		t.Fatalf("PRECONDITION: a content handle and key")
	}
	sentinel := strings.Replace(body1, `"title":"none"`, `"title":"`+k1793Sentinel+`"`, 1)
	if sentinel == body1 {
		t.Fatalf("PRECONDITION: the body carries the no-extras title")
	}
	put := func() {
		putFixture(h, contentKey, &cache.ResolvedEntry{RawJSON: []byte(sentinel), Inputs: in})
		// the per-user cell must not answer in place of the content cell
		k, ph, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
			h1WidgetGVR.Resource, h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, nil))
		if ph != nil {
			if ent, ok := ph.Get(k); ok {
				putFixture(ph, k, &cache.ResolvedEntry{RawJSON: []byte(strings.Replace(body1, `"title":"none"`, `"title":"PERUSER"`, 1)), Inputs: ent.Inputs})
			}
		}
	}
	put()
	// unread extra → the content cell still answers.
	if body := e.serve(titleSpec(`${ .x // "none" }`), extrasQuery(`{"y":"one"}`)); !strings.Contains(body, `"`+k1793Sentinel+`"`) {
		t.Fatalf("control: an unread extra must still be served the content cell: %s", psTrunc(body, 300))
	}
	// read extra → neither cell.
	body := e.serve(spec, extrasQuery(`{"x":"one"}`))
	if strings.Contains(body, k1793Sentinel) || strings.Contains(body, "PERUSER") {
		t.Fatalf("#1793 content path: a read undeclared extra was served a stored cell: %s", psTrunc(body, 300))
	}
	if !strings.Contains(body, `"title":"one"`) {
		t.Fatalf("a read undeclared extra must be served a fresh resolve echoing it: %s", psTrunc(body, 300))
	}
}

// The counter is labelled by GVR and key name; the WARN fires once per widget
// and names the GVR and key; neither carries a value or an identity.
func TestWidgetLookup_UndeclaredExtraRead_CounterAndWarn_NoValues(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ .x // "none" }`)
	e.serve(spec, "")
	for i := 0; i < 3; i++ {
		e.serve(spec, extrasQuery(`{"x":"`+k1793Value+`"}`))
	}
	if got := e.misses()[[2]string{e.gvr(), "x"}]; got != 3 {
		t.Fatalf("counter {gvr,x} want 3, got %v", e.misses())
	}
	out := e.logs.String()
	if n := strings.Count(out, "spec.keyExtras; serving a fresh resolve"); n != 1 {
		t.Fatalf("want exactly one WARN per widget, got %d", n)
	}
	for _, want := range []string{"WARN", e.gvr(), "keys=[x]", h1WName} {
		if !strings.Contains(out, want) {
			t.Errorf("the WARN must name %q: %s", want, psTrunc(out, 600))
		}
	}
	for _, leak := range []string{k1793Value, h1User, "tok"} {
		if strings.Contains(out, leak) {
			t.Errorf("the WARN leaked %q", leak)
		}
		for k := range e.misses() {
			if strings.Contains(k[0]+k[1], leak) {
				t.Errorf("a counter label leaked %q", leak)
			}
		}
	}
}

// A client-chosen key name never becomes a label: an unprovable read counts under
// the constant.
func TestWidgetLookup_UnprovableRead_LabelIsAConstant(t *testing.T) {
	e := k1793Setup(t)
	spec := titleSpec(`${ . | tojson | if length > 0 then "none" else "none" end }`)
	e.serve(spec, "")
	e.serve(spec, extrasQuery(`{"`+k1793Value+`":"v"}`))
	for k := range e.misses() {
		if strings.Contains(k[1], k1793Value) {
			t.Fatalf("a client key leaked into a label: %v", e.misses())
		}
	}
	if e.misses()[[2]string{e.gvr(), unanalysableExtraKey}] != 1 {
		t.Fatalf("want one unanalysable miss: %v", e.misses())
	}
}

// ---------------------------------------------------------------------------
// #777 b′: an extras-free widget comes out the same
// ---------------------------------------------------------------------------

// For every spec the #777 exemption admits (WidgetReadsNoRequestExtras), the read
// analysis ALONE, with the exemption short-cut bypassed, reports no read and no
// apiRef: the two never disagree, so the exemption cannot hide a read.
func TestWidgetLookup_ExtrasFreeWidget_AnalysisAgreesWithExemption(t *testing.T) {
	free := []map[string]any{
		{},
		{"widgetData": map[string]any{"title": "t"}},
		{"widgetData": map[string]any{}, "resourcesRefs": map[string]any{"items": []any{}}},
		{"keyExtras": []any{"a"}, "resourcesRefs": map[string]any{"items": []any{}}, "widgetData": map[string]any{}},
	}
	for i, spec := range free {
		cr := h1WidgetUnstructured(spec).Object
		if !widgets.WidgetReadsNoRequestExtras(cr) {
			t.Fatalf("spec %d: precondition: the exemption must admit it", i)
		}
		s := analyzeWidgetSelfExtrasRead(cr)
		if s.read.All || len(s.read.Keys) != 0 || s.hasRef || s.apiRefErr {
			t.Fatalf("spec %d: an extras-free widget must have an empty read set, got %+v", i, s)
		}
	}
	// And at the handler: an extras-free widget keeps its hit with an undeclared extra.
	e := k1793Setup(t)
	spec := map[string]any{"widgetData": map[string]any{"title": "none"}}
	e.serve(spec, "")
	e.poisonPerUserCell(spec, map[string]any{"x": "one"})
	if body := e.serve(spec, extrasQuery(`{"x":"one"}`)); !strings.Contains(body, k1793Sentinel) {
		t.Fatalf("an extras-free widget must keep its hit: %s", psTrunc(body, 300))
	}
	if n := len(e.misses()); n != 0 {
		t.Fatalf("no read miss for an extras-free widget: %v", e.misses())
	}
}

// The identity axis and tz are stripped from the resolve input when undeclared:
// never a read.
func TestWidgetLookup_IdentityKeysAreNeverARead(t *testing.T) {
	e := k1793Setup(t)
	cr := h1WidgetUnstructured(titleSpec(`${ . | tojson | if length > 0 then "none" else "none" end }`)).Object
	read, unprovable := undeclaredReadExtras(e.ctx(), e.gvr(), h1NS, h1WName, cr,
		map[string]any{"username": "u", "groups": []any{"g"}, "displayName": "d"})
	if len(read)+len(unprovable) != 0 {
		t.Fatalf("identity keys must not count as read: %v %v", read, unprovable)
	}
}

// ---------------------------------------------------------------------------
// the analysis runs once per widget version
// ---------------------------------------------------------------------------

func TestWidgetLookup_ReadAnalysisIsMemoisedPerResourceVersion(t *testing.T) {
	ResetWidgetExtrasReadMemoForTest()
	mk := func(expr, rv string) map[string]any {
		cr := h1WidgetUnstructured(titleSpec(expr)).Object
		cr["metadata"].(map[string]any)["resourceVersion"] = rv
		return cr
	}
	a := widgetSelfRead("g", "ns", "w", mk(`${ .x }`, "1"))
	if !a.read.Reads("x") {
		t.Fatalf("setup: x is read")
	}
	// Same resourceVersion, different spec: the memo answers (no re-analysis).
	b := widgetSelfRead("g", "ns", "w", mk(`${ .y }`, "1"))
	if !b.read.Reads("x") || b.read.Reads("y") {
		t.Fatalf("the analysis must be reused for an unchanged resourceVersion, got %+v", b.read)
	}
	// A new resourceVersion re-analyses.
	c := widgetSelfRead("g", "ns", "w", mk(`${ .y }`, "2"))
	if c.read.Reads("x") || !c.read.Reads("y") {
		t.Fatalf("a new resourceVersion must re-analyse, got %+v", c.read)
	}
}
