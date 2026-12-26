package dispatchers

// client_left_widget_2024_test.go — #2024 for a widget: the client leaves while its
// apiRef RESTAction is in the final filter. The widget is finished from memory and
// stored, and only then. Real widgetsHandler, widgets.Resolve, apiref, RESTAction
// resolver, key derivation and L1 (the #1319 harness); the status check is the seam
// the harness stubs.
//
//   WF  leaves during the RESTAction's final filter, page budget long spent: 499,
//       no body, silent, no serve; stored with an ordinary call's edges; the next
//       call is a hit with an undisturbed call's bytes. Unpaginated and paginated.
//       (RED before #2024)
//   WT  two widgets on one RESTAction, both left: both next calls are hits. (RED)
//   WL  leaves at each later step that needs no read: stored, same bytes. (RED)
//   WP  leaves before the RESTAction's last read has ended: nothing stored.
//   WN  a later step needs the network (the kind of a reference, an inline child,
//       an informer that does not run): it is not asked, nothing is stored.
//   WE  a step fails after the leaving: nothing stored.
//   WI  a person with other permissions gets nothing from the stored widget.
//   WS  the store's rules stay: a failed stage is not stored.
//
// Every place has a control in which the client stays and the answer is stored.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

func (c *c1705Records) count2024(msg string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, r := range c.recs {
		if r.Message == msg {
			n++
		}
	}
	return n
}

type w2024Env struct {
	*w1319Env
	url string // where the caller's own reads go
	// inTime: the page budget of a client that leaves still has time, so only the
	// leaving can keep a request from being sent.
	inTime bool
}

// w2024Setup is a RESTAction with stages and filter, read by the widget e.widget.
func w2024Setup(t *testing.T, filter string, stages ...any) *w2024Env {
	t.Helper()
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	e := &w2024Env{w1319Env: w1319SetupRA(t, ra1902(c681RA, map[string]any{"filter": filter, "api": stages}))}
	e.url = e.user.URL
	// The informer of the widget's own type runs, as in a pod that has served one.
	if _, ch := e.rw.EnsureResourceType(h1WidgetGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("SETUP: the widgets informer did not sync")
		}
	}
	spec := e.widget.Object["spec"].(map[string]any)
	spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "cm", "expression": "${ .cm }"}}
	return e
}

const w2024Filter = `{cm: .cm.data.v, list: ["a","b","c"]}`

func w2024Ref(id, apiVersion, resource, ns, name string) map[string]any {
	return map[string]any{"id": id, "apiVersion": apiVersion, "resource": resource, "namespace": ns, "name": name, "verb": "GET"}
}

// withRefs gives the widget one static reference and three from its template, all
// of a type known without discovery and whose informer runs.
func (e *w2024Env) withRefs(items ...any) *w2024Env {
	spec := e.widget.Object["spec"].(map[string]any)
	spec["resourcesRefs"] = map[string]any{"items": append([]any{w2024Ref("static", "v1", "configmaps", "pub", "p")}, items...)}
	spec["resourcesRefsTemplate"] = []any{map[string]any{"iterator": "${ .list }",
		"template": w2024Ref(`${ "t-" + . }`, "v1", "configmaps", "pub", "p")}}
	return e
}

// serve is one /call of the widget by id under ctx, answered whatever its status.
func (e *w2024Env) serve(ctx context.Context, id ident681, query string, on map[string]func(context.Context)) (*httptest.ResponseRecorder, *c1705Records) {
	recs := &c1705Records{}
	ctx = xcontext.BuildContext(ctx,
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.url, Token: id.token()}),
		xcontext.WithLogger(slog.New(onLine2024{recs, on})))
	h := &widgetsHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/call"+query, nil).WithContext(ctx))
	return w, recs
}

func (e *w2024Env) stay(t *testing.T, id ident681, query string) (*httptest.ResponseRecorder, *c1705Records) {
	t.Helper()
	w, recs := e.serve(context.Background(), id, query, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("a client that stays must be answered: code=%d body=%s", w.Code, s425Trunc(w.Body.Bytes()))
	}
	return w, recs
}

// leave is one /call whose client leaves when message is logged for the nth time.
// Its page budget ran out long before, as after a long filter, unless e.inTime.
func (e *w2024Env) leave(t *testing.T, id ident681, query, message string, nth int64) (*httptest.ResponseRecorder, *c1705Records) {
	t.Helper()
	arrived := time.Now()
	if !e.inTime {
		arrived = arrived.Add(-3 * pagebudget.PageMaxGoal)
	}
	ctx, cancel := context.WithCancel(pagebudget.WithCustomer(context.Background(), arrived))
	defer cancel()
	var seen atomic.Int64
	w, recs := e.serve(ctx, id, query, map[string]func(context.Context){message: func(context.Context) {
		if seen.Add(1) == nth {
			cancel()
		}
	}})
	if ctx.Err() == nil {
		t.Fatalf("PRE: %q was logged %d times, so nobody left", message, seen.Load())
	}
	if w.Code != 499 || w.Body.Len() != 0 || w.Header().Get(ServeOutcomeHeader) != "" {
		t.Fatalf("a client that left must get 499, no body and no outcome header: code=%d body=%q outcome=%q",
			w.Code, w.Body.String(), w.Header().Get(ServeOutcomeHeader))
	}
	return w, recs
}

func (e *w2024Env) key(id ident681, perPage, page int) string {
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}))
	k, _, _ := dispatchCacheLookupKey(ctx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource,
		h1NS, e.widget.GetName(), perPage, page, effectiveKeyExtras(ctx, e.widget.Object, nil))
	return k
}

func (e *w2024Env) stored(id ident681) (*cache.ResolvedEntry, bool) {
	return cache.ResolvedCache().GetNoTouch(e.key(id, -1, -1))
}

// hit requires that the next call finds a cell, resolves nothing, and has want's bytes.
func (e *w2024Env) hit(t *testing.T, id ident681, query string, want []byte) {
	t.Helper()
	w, recs := e.stay(t, id, query)
	if n := recs.count2024(beforeFilter2024); n != 0 || w.Header().Get(ServeOutcomeHeader) != "fresh" {
		t.Fatalf("#2024 RED: the next call must be a hit: outcome=%q, RESTAction resolves=%d", w.Header().Get(ServeOutcomeHeader), n)
	}
	if w.Body.String() != string(want) {
		t.Fatalf("RED: the stored answer differs from an undisturbed one:\n%s\n%s", s425Trunc(w.Body.Bytes()), s425Trunc(want))
	}
}

// undisturbed is the answer of a call nobody leaves, on an empty store, and its
// dependency records. It leaves the store empty.
func (e *w2024Env) undisturbed(t *testing.T, id ident681, query string, perPage, page int) ([]byte, []string) {
	t.Helper()
	cache.ResetResolvedCacheForTest()
	w, _ := e.stay(t, id, query)
	if !strings.Contains(w.Body.String(), data1902) {
		t.Fatalf("PRE: the widget does not show its RESTAction's data: %s", s425Trunc(w.Body.Bytes()))
	}
	key := e.key(id, perPage, page)
	if _, ok := cache.ResolvedCache().GetNoTouch(key); !ok {
		t.Fatal("CONTROL: the answer of a client that stayed was not stored")
	}
	edges := edges2024(key)
	cache.ResetResolvedCacheForTest()
	return w.Body.Bytes(), edges
}

func (e *w2024Env) nothingStored(t *testing.T, id ident681) {
	t.Helper()
	if c, ok := e.stored(id); ok {
		t.Fatalf("RED: an answer that is not proven complete was stored: %s", s425Trunc(c.RawJSON))
	}
}

func TestIssue2024_WF_WidgetLeftDuringItsRESTActionsFilter_NextCallIsAHit(t *testing.T) {
	for _, c := range []struct {
		name, query   string
		perPage, page int
	}{
		{"unpaginated", "", -1, -1},
		{"paginated", "?perPage=2&page=1", 2, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
			before := s1265Snap(t)
			_, recs := e.leave(t, c681A, c.query, beforeFilter2024, 1)
			if l := recs.loud(); len(l) != 0 {
				t.Fatalf("a client that left is no failure, got %q", l)
			}
			if n := recs.count2024(beforeFilter2024); n != 1 {
				t.Fatalf("RED: %d resolves of the RESTAction for a client that left during the first", n)
			}
			s1265AssertDelta(t, "the call of a client that left", before, map[string]uint64{})
			key := e.key(c681A, c.perPage, c.page)
			cell, ok := cache.ResolvedCache().GetNoTouch(key)
			if !ok {
				t.Fatal("#2024 RED: every read had ended when the client left, and the widget was thrown away")
			}
			if n := recs.count2024(storeLine2024); n != 1 {
				t.Fatalf("want one line about the stored answer, got %d", n)
			}
			got, edges := slices.Clone(cell.RawJSON), edges2024(key)
			if n := strings.Count(string(got), `"path"`); n < 4 {
				t.Fatalf("RED: the stored widget has %d of its 4 references: %s", n, s425Trunc(got))
			}
			e.hit(t, c681A, c.query, got)

			want, wantEdges := e.undisturbed(t, c681A, c.query, c.perPage, c.page)
			if string(got) != string(want) {
				t.Fatalf("RED: the stored widget differs from an undisturbed one:\n%s\n%s", s425Trunc(got), s425Trunc(want))
			}
			if c.page < 0 && (len(wantEdges) == 0 || !slices.Equal(edges, wantEdges)) {
				t.Fatalf("RED: the stored widget's dependency records differ from an ordinary call's:\n%q\n%q", edges, wantEdges)
			}
		})
	}
}

func TestIssue2024_WT_TwoWidgetsOnOneRESTAction_BothLeft_BothHit(t *testing.T) {
	e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
	first := e.widget
	second := first.DeepCopy()
	second.SetName("second-2024")
	second.Object["spec"].(map[string]any)["widgetDataTemplate"] = []any{
		map[string]any{"forPath": "other", "expression": "${ {cm: .cm, n: (.list | length)} }"}}
	both := []*unstructured.Unstructured{first, second}

	var want [2][]byte
	for i, w := range both {
		e.widget = w
		want[i], _ = e.undisturbed(t, c681A, "", -1, -1)
	}
	if string(want[0]) == string(want[1]) {
		t.Fatal("PRE: the two widgets must differ")
	}
	for _, w := range both {
		e.widget = w
		if _, recs := e.leave(t, c681A, "", beforeFilter2024, 1); recs.count2024(beforeFilter2024) != 1 {
			t.Fatal("PRE: each widget resolves the RESTAction once")
		}
	}
	for i, w := range both {
		e.widget = w
		e.hit(t, c681A, "", want[i])
	}
}

func TestIssue2024_WL_LeftAtALaterStepThatReadsNothing_Stored(t *testing.T) {
	for _, c := range []struct{ name, line string }{
		{"after the widget's template, before the references' one", "widgetDataTemplate JQ evaluation results"},
		{"before the first permission check", "resolving resource ref"},
		{"after the first permission check", "resource ref successfully resolved"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
			want, _ := e.undisturbed(t, c681A, "", -1, -1)
			e.leave(t, c681A, "", c.line, 1)
			e.hit(t, c681A, "", want)
		})
	}
	t.Run("during the status check", func(t *testing.T) {
		e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
		want, _ := e.undisturbed(t, c681A, "", -1, -1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		restore := widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { cancel(); return nil })
		w, _ := e.serve(ctx, c681A, "", nil)
		restore()
		if ctx.Err() == nil || w.Code != 499 {
			t.Fatalf("PRE: the client must leave (%v): code=%d", ctx.Err(), w.Code)
		}
		e.hit(t, c681A, "", want)
	})
}

func TestIssue2024_WP_LeftBeforeTheLastReadEnded_NothingStored(t *testing.T) {
	for _, c := range []struct {
		name string
		cut  bool
	}{{"the read still ends whole", false}, {"the read is cut", true}} {
		t.Run(c.name, func(t *testing.T) {
			nested := nestedStage1902("cm")
			nested["continueOnError"] = true
			e := w2024Setup(t, w2024Filter, cmStage1902(""), nested).withRefs()
			e.create(t, h1RAGVR, ra1902(inner1902, map[string]any{}))
			e.waitRA(t, inner1902)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var leaving atomic.Bool
			leaving.Store(true)
			restactionsapi.RegisterNestedCallResolver(func(context.Context, templatesv1.ObjectReference, int, int, map[string]any) ([]byte, error) {
				if leaving.Load() {
					cancel()
					if c.cut {
						return nil, fmt.Errorf("nested resolve: %w", context.Canceled)
					}
				}
				return []byte(`{"v":"one"}`), nil
			})
			t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
			w, _ := e.serve(ctx, c681A, "", nil)
			if ctx.Err() == nil || w.Code != 499 || w.Body.Len() != 0 {
				t.Fatalf("PRE: the client must leave (%v): code=%d body=%q", ctx.Err(), w.Code, w.Body.String())
			}
			e.nothingStored(t, c681A)
			leaving.Store(false)
			e.undisturbed(t, c681A, "", -1, -1) // CONTROL
		})
	}
}

func (e *w2024Env) waitRA(t *testing.T, name string) {
	t.Helper()
	if !k547WaitFor(t, 5*time.Second, "the RESTAction "+name, func() bool {
		_, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, name)
		return ok
	}) {
		t.Fatalf("SETUP: the RESTAction %s never reached the informer", name)
	}
}

// discovery2024 answers discovery for the gizmos and restactions types and counts
// every request it gets.
func (e *w2024Env) discovery2024(t *testing.T) *atomic.Int64 {
	t.Helper()
	n := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.Header().Set("Content-Type", "application/json")
		for gv, res := range map[string]string{
			c1080Gizmos.GroupVersion().String(): `{"name":"gizmos","singularName":"gizmo","namespaced":true,"kind":"Gizmo","verbs":["get","list"]}`,
			h1RAGVR.GroupVersion().String():     `{"name":"restactions","singularName":"restaction","namespaced":true,"kind":"RESTAction","verbs":["get","list"]}`,
		} {
			if r.URL.Path == "/apis/"+gv {
				_, _ = fmt.Fprintf(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":%q,"resources":[%s]}`, gv, res)
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	e.url, e.inTime = srv.URL, true
	return n
}

func TestIssue2024_WN_ALaterStepThatNeedsTheNetwork_NothingAskedNothingStored(t *testing.T) {
	gizmo := w2024Ref("gizmo", c1080Gizmos.GroupVersion().String(), c1080Gizmos.Resource, "pub", "g")

	t.Run("the kind of a reference is not known", func(t *testing.T) {
		e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs(gizmo)
		asked := e.discovery2024(t)
		_, recs := e.leave(t, c681A, "", beforeFilter2024, 1)
		if n := asked.Load(); n != 0 {
			t.Fatalf("RED: %d request(s) were sent for a client that had left", n)
		}
		if l := recs.loud(); len(l) != 0 {
			t.Fatalf("a client that left is no failure of a reference, got %q", l)
		}
		e.nothingStored(t, c681A)
		// CONTROL
		if body, _ := e.undisturbed(t, c681A, "", -1, -1); asked.Load() != 1 || !strings.Contains(string(body), `"gizmo"`) {
			t.Fatalf("CONTROL: a client that stays must ask once (%d) and get the reference: %s", asked.Load(), s425Trunc(body))
		}
	})

	t.Run("the informer of a reference's type does not run", func(t *testing.T) {
		e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs(gizmo)
		e.discovery2024(t)
		if _, err := cache.KindForGVR(context.Background(), c1080Gizmos, &rest.Config{Host: e.url}); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		if e.rw.IsRegistered(c1080Gizmos) {
			t.Fatal("PRE: the informer must not run yet")
		}
		e.leave(t, c681A, "", beforeFilter2024, 1)
		if e.rw.IsRegistered(c1080Gizmos) {
			t.Fatal("RED: an informer was started for a client that had left")
		}
		e.nothingStored(t, c681A)
		e.undisturbed(t, c681A, "", -1, -1) // CONTROL
	})

	t.Run("an inline child", func(t *testing.T) {
		const child = "child-2024"
		ref := w2024Ref("child", h1RAGVR.GroupVersion().String(), h1RAGVR.Resource, h1NS, child)
		ref["inline"] = true
		e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs(ref)
		e.create(t, h1RAGVR, ra1902(child, map[string]any{"filter": `{child: "here"}`}))
		e.waitRA(t, child)
		e.discovery2024(t)
		if _, err := cache.KindForGVR(context.Background(), h1RAGVR, &rest.Config{Host: e.url}); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		if _, recs := e.leave(t, c681A, "", beforeFilter2024, 1); recs.count2024(beforeFilter2024) != 1 {
			t.Fatalf("RED: the child was resolved for a client that had left (%d resolves)", recs.count2024(beforeFilter2024))
		}
		e.nothingStored(t, c681A)
		e.leave(t, c681A, "", beforeFilter2024, 2) // during the child
		e.nothingStored(t, c681A)
		// CONTROL
		if body, _ := e.undisturbed(t, c681A, "", -1, -1); !strings.Contains(string(body), `"child":"here"`) {
			t.Fatalf("CONTROL: the child is not embedded: %s", s425Trunc(body))
		}
	})
}

func TestIssue2024_WE_AStepFailsAfterTheLeaving_NothingStored(t *testing.T) {
	e := w2024Setup(t, w2024Filter, cmStage1902("")).withRefs()
	var left atomic.Bool
	restore := widgets.SetValidateObjectStatusForTest(func(ctx context.Context, _ *rest.Config, _ map[string]any) error {
		if err := ctx.Err(); err != nil {
			left.Store(true)
			return fmt.Errorf("crd schema: %w", err)
		}
		return nil
	})
	defer restore()
	_, recs := e.leave(t, c681A, "", beforeFilter2024, 1)
	if !left.Load() {
		t.Fatal("RED: the status check must see that the caller has left, so that it starts no read")
	}
	if l := recs.loud(); len(l) != 0 {
		t.Fatalf("a client that left is no failure, got %q", l)
	}
	e.nothingStored(t, c681A)
	e.undisturbed(t, c681A, "", -1, -1) // CONTROL
}

func TestIssue2024_WI_APersonWithOtherPermissionsGetsNothingFromIt(t *testing.T) {
	secret := stage1902("secret", "", map[string]any{"path": "/api/v1/namespaces/x/configmaps/y", "continueOnError": true, "errorKey": "secretErr"})
	e := w2024Setup(t, `{cm: ((.secret.data.v // "NONE") + " " + .cm.data.v), list: ["a"]}`, cmStage1902(""), secret)
	spec := e.widget.Object["spec"].(map[string]any)
	spec["resourcesRefs"] = map[string]any{"items": []any{w2024Ref("y", "v1", "configmaps", "x", "y")}}
	if e.key(c681A, -1, -1) == e.key(c681B, -1, -1) {
		t.Fatal("PRE: B must have another key")
	}
	e.leave(t, c681B, "", beforeFilter2024, 1) // B may read x/y, A may not
	b, ok := e.stored(c681B)
	if !ok || !strings.Contains(string(b.RawJSON), c681SecretY) || !allowed2024(t, b.RawJSON, "y") {
		t.Fatalf("#2024 RED: B's complete widget was not stored (%v)", ok)
	}
	e.nothingStored(t, c681A)
	w, _ := e.stay(t, c681A, "")
	if strings.Contains(w.Body.String(), c681SecretY) || !strings.Contains(w.Body.String(), data1902) || allowed2024(t, w.Body.Bytes(), "y") {
		t.Fatalf("RED: A must get A's own widget: %s", s425Trunc(w.Body.Bytes()))
	}
}

// allowed2024 is the `allowed` of the reference id in a widget body.
func allowed2024(t *testing.T, body []byte, id string) bool {
	t.Helper()
	var w struct {
		Status struct {
			ResourcesRefs struct {
				Items []struct {
					ID      string `json:"id"`
					Allowed bool   `json:"allowed"`
				} `json:"items"`
			} `json:"resourcesRefs"`
		} `json:"status"`
	}
	if err := json.Unmarshal(body, &w); err != nil {
		t.Fatal(err)
	}
	for _, it := range w.Status.ResourcesRefs.Items {
		if it.ID == id {
			return it.Allowed
		}
	}
	t.Fatalf("no reference %q in %s", id, s425Trunc(body))
	return false
}

func TestIssue2024_WS_TheStoreRulesStay(t *testing.T) {
	// pub/boom answers 500, which is never stored.
	boom := stage1902("boom", "", map[string]any{"path": "/api/v1/namespaces/pub/configmaps/boom", "continueOnError": true, "errorKey": "boomErr"})
	e := w2024Setup(t, w2024Filter, cmStage1902(""), boom)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, recs := e.serve(ctx, c681A, "", map[string]func(context.Context){beforeFilter2024: func(context.Context) { cancel() }})
	if ctx.Err() == nil || w.Code != 499 || recs.count2024(storeLine2024) != 1 {
		t.Fatalf("PRE: the client must leave (%v), and the answer must reach the store's rules (%d): code=%d",
			ctx.Err(), recs.count2024(storeLine2024), w.Code)
	}
	e.nothingStored(t, c681A)
	e.stay(t, c681A, "")
	e.nothingStored(t, c681A) // the same rule for a client that stays
}
