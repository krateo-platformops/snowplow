package dispatchers

// issue1699_reads_clock_test.go — #1699 on the customer /call path, through the
// REAL widgets handler, the REAL key derivation, the REAL L1 and the REAL jq
// evaluators (widgetdatatemplate.Resolve, the api resolver's stage filter).
//
//   C1  a widget whose widgetDataTemplate is `(now|todate)` is never stored and
//       two reads one second apart return different values. (The sleep is the
//       subject: the clock must move between the reads.)
//   C2  control: a filter without now is stored, the second read is a hit (one
//       resolve), and the decline counter does not move.
//   C3  now only in an untaken branch still declines (conservative, AST).
//   C4  an external-TTL widget with a third-party touch AND a clock read is not
//       stored (the opt-in does not win), and two reads differ. Control: without
//       the clock read the same widget IS stored with the external TTL.
//   C5  a RESTAction resolved under the widget's resolve (nested, on a CHILD
//       Put-gate sink as apiref installs) carries its mark to the widget's cell:
//       the widget's own filters never read the clock.
//   C6  the decline is counted by reason, with the resolve latency.
//
// Mutants (run, then reverted; see the PR): drop the AST detection → C1/C3/C4
// RED; drop the propagation → C5 RED; skip the verdict at one Put site → the
// store-level arm in internal/cache RED.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/widgetdatatemplate"
	"k8s.io/client-go/rest"
)

// c1699Harness installs a widgets resolve that evaluates `expression` through the
// production widgetDataTemplate evaluator under the dispatcher's ctx (and so its
// Put-gate sinks), optionally after resolving a nested RESTAction whose stage
// filter is nestedFilter. calls counts resolves.
type c1699Harness struct {
	*k547Harness
	calls atomic.Int64
}

func newC1699(t *testing.T, expression, nestedFilter string) *c1699Harness {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	h := &c1699Harness{k547Harness: newK547Harness(t, k547DenyBackground)}
	var up *httptest.Server
	if nestedFilter != "" {
		up = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		t.Cleanup(up.Close)
	}
	inner := h.resolve
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, opts widgets.ResolveOptions) (*widgets.Widget, error) {
		h.calls.Add(1)
		w, err := inner(ctx, opts)
		if err != nil {
			return nil, err
		}
		if nestedFilter != "" {
			// the way apiref resolves an RA under a widget: on a CHILD set of Put-gate
			// sinks that forward to the widget's
			cctx, _ := cache.WithChildPutGateSinks(ctx)
			rctx := cache.WithInternalEndpoint(cctx, &endpoints.Endpoint{ServerURL: up.URL})
			stage := &templates.API{Name: "s", Path: "/ok", Filter: ptr.To(nestedFilter)}
			if _, rerr := restactionsapi.ResolveWithFailure(rctx, restactionsapi.ResolveOptions{
				RC: &rest.Config{Host: up.URL}, Items: []*templates.API{stage},
				RESTActionNamespace: k547WNS, RESTActionName: "ra-1699",
			}); rerr != nil {
				return nil, fmt.Errorf("nested RA failed at stage %s", rerr.Stage)
			}
		}
		res, err := widgetdatatemplate.Resolve(ctx, widgetdatatemplate.ResolveOptions{
			Items:      []templates.WidgetDataTemplate{{ForPath: "t", Expression: expression}},
			DataSource: map[string]any{},
		})
		if err != nil {
			return nil, err
		}
		wd, _ := w.Object["status"].(map[string]any)["widgetData"].(map[string]any)
		for _, r := range res {
			wd[r.Path] = r.Value
		}
		return w, nil
	}))
	return h
}

// stamp is the widget's `t` for one customer /call.
func (h *c1699Harness) stamp() any {
	h.t.Helper()
	ex, _ := json.Marshal(k547Extras(0))
	u := "/call?apiVersion=" + url.QueryEscape(k547WidgetGVR.Group+"/"+k547WidgetGVR.Version) +
		"&resource=" + k547WidgetGVR.Resource + "&name=" + k547WName + "&namespace=" + k547WNS +
		"&extras=" + url.QueryEscape(string(ex))
	rec := httptest.NewRecorder()
	Widgets().ServeHTTP(rec, httptest.NewRequest("GET", u, nil).WithContext(k547ReqCtx(0)))
	if rec.Code != http.StatusOK {
		h.t.Fatalf("/call: status %d: %s", rec.Code, rec.Body.String())
	}
	var obj map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		h.t.Fatalf("body: %v", err)
	}
	st, _ := obj["status"].(map[string]any)
	wd, _ := st["widgetData"].(map[string]any)
	return wd["t"]
}

func (h *c1699Harness) resident() (*cache.ResolvedEntry, bool) {
	return cache.ResolvedCache().GetNoTouch(h.key(0, 0))
}

func TestIssue1699_C1_ANowWidgetIsFreshOnEveryRead(t *testing.T) {
	h := newC1699(t, `${ (now|todate) }`, "")
	d0 := cache.PutDeclineCountForTest(cache.PutReasonReadsClock)
	first := h.stamp()
	time.Sleep(1100 * time.Millisecond) // the clock must move between the two reads
	second := h.stamp()
	if first == nil || second == nil || first == second {
		t.Fatalf("#1699 RED: two reads one second apart returned %v and %v — the second is a frozen copy of the first", first, second)
	}
	if _, ok := h.resident(); ok {
		t.Fatal("#1699 RED: a widget whose filter reads the clock is resident in L1")
	}
	if n := h.calls.Load(); n != 2 {
		t.Fatalf("resolves = %d, want 2 (every read resolves)", n)
	}
	// C6 — counted by reason
	if d := cache.PutDeclineCountForTest(cache.PutReasonReadsClock) - d0; d != 2 {
		t.Fatalf("reads_clock declines = %d, want 2", d)
	}
}

func TestIssue1699_C2_AFilterWithoutNowIsStillCached(t *testing.T) {
	h := newC1699(t, `${ "static" }`, "")
	d0 := cache.PutDeclineCountForTest(cache.PutReasonReadsClock)
	if v := h.stamp(); v != "static" {
		t.Fatalf("t = %v", v)
	}
	if v := h.stamp(); v != "static" {
		t.Fatalf("t = %v", v)
	}
	if _, ok := h.resident(); !ok {
		t.Fatal("regression: a widget whose filters never read the clock is no longer stored")
	}
	if n := h.calls.Load(); n != 1 {
		t.Fatalf("resolves = %d, want 1 (the second read is an L1 hit)", n)
	}
	if d := cache.PutDeclineCountForTest(cache.PutReasonReadsClock) - d0; d != 0 {
		t.Fatalf("reads_clock declines moved by %d for a filter without now", d)
	}
}

func TestIssue1699_C3_NowInAnUntakenBranchStillDeclines(t *testing.T) {
	h := newC1699(t, `${ if false then (now|todate) else "x" end }`, "")
	if v := h.stamp(); v != "x" {
		t.Fatalf("t = %v", v)
	}
	if _, ok := h.resident(); ok {
		t.Fatal("#1699 RED: a filter that calls now only in an untaken branch was stored (the rule is on the AST, conservative)")
	}
}

func TestIssue1699_C4_ExternalTTLWidgetDoesNotStoreAClockRead(t *testing.T) {
	// control: the annotated widget, a third-party touch, no clock → stored with the external TTL
	ctl := newC1699(t, `${ "static" }`, "")
	ctl.widgetU.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "300"})
	ctl.external.Store(true)
	ctl.stamp()
	if e, ok := ctl.resident(); !ok || !e.ExternalTTL {
		t.Fatalf("PRE (control): the external-TTL opt-in did not store a third-party touch (resident=%v) — C4 would be vacuous", ok)
	}
}

func TestIssue1699_C4b_ExternalTTLWidgetWithAClockReadIsNotStored(t *testing.T) {
	h := newC1699(t, `${ (now|todate) }`, "")
	h.widgetU.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "300"})
	h.external.Store(true) // a genuine third-party external touch, every resolve
	first := h.stamp()
	time.Sleep(1100 * time.Millisecond)
	second := h.stamp()
	if _, ok := h.resident(); ok {
		t.Fatal("#1699 RED: an external-TTL widget stored a resolve whose filter reads the clock")
	}
	if first == nil || second == nil || first == second {
		t.Fatalf("#1699 RED: external-TTL widget, two reads a second apart: %v then %v", first, second)
	}
}

func TestIssue1699_C5_ANestedRESTActionCarriesItsMarkToTheCellThatEmbedsIt(t *testing.T) {
	// The nested RA dials an httptest upstream, which the resolve counts as an
	// external touch, so the widget is declined either way; the decline REASON is
	// what shows the mark arrived (reads_clock beats external_touched). The
	// widget's own filter never reads the clock.
	d0 := cache.PutDeclineCountForTest(cache.PutReasonReadsClock)
	e0 := cache.PutDeclineCountForTest(cache.PutReasonExternal)
	h := newC1699(t, `${ "static" }`, `{ at: (now|todate) }`)
	h.stamp()
	if _, ok := h.resident(); ok {
		t.Fatal("#1699 RED: a widget embedding a RESTAction whose filter reads the clock was stored")
	}
	if d := cache.PutDeclineCountForTest(cache.PutReasonReadsClock) - d0; d != 1 {
		t.Fatalf("#1699 RED: reads_clock declines = %d, want 1 — the nested RESTAction's mark did not reach the widget's verdict", d)
	}
	if d := cache.PutDeclineCountForTest(cache.PutReasonExternal) - e0; d != 0 {
		t.Fatalf("the decline was counted as external_touched (%d), want reads_clock", d)
	}
	// control: the same nesting without now is declined for its external touch,
	// never for the clock — the counter is the reason, not an accident of the harness
	c := newC1699(t, `${ "static" }`, `{ at: "fixed" }`)
	d1 := cache.PutDeclineCountForTest(cache.PutReasonReadsClock)
	e1 := cache.PutDeclineCountForTest(cache.PutReasonExternal)
	c.stamp()
	if cache.PutDeclineCountForTest(cache.PutReasonReadsClock) != d1 || cache.PutDeclineCountForTest(cache.PutReasonExternal)-e1 != 1 {
		t.Fatal("PRE (control): the nested RESTAction without now was not declined as external_touched — C5 would be vacuous")
	}
}
