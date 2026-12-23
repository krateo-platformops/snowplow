package dispatchers

// first_login_lane_restaction_child_1850_test.go — #1850: a RESTAction a page
// declares in its resourcesRefs (a form's option source) is not a widget.
//
// THE DEFECT (run35e; code at b9159eba). The walk descended into every GET
// child with a path, whatever served it, harvested a RESTAction child as a nav
// widget and resolved it with widgets.Resolve. That resolve fails for a
// RESTAction on every walk (phase1.walk.child_resolve_failed), so the walk never
// recorded the child's nav fact (NavKnown=false) and every page listing it was
// an UNKNOWN subtree. The first-login lane built it as a widget unit that always
// failed (unit_error) and handed every class back.
//
// THE RULE. A child is classified by the handler that serves its /call path:
// templatesv1.RouteKey, the routing the /call dispatcher applies. A child the RESTAction
// handler serves is a known leaf of the declared tree and is built through the
// RESTAction seed, under the class's identity, at the pagination its path
// carries: the cell the RESTAction handler serves the browser's call from.
//
//	R1 (real path) a page's RESTAction children reached through the real
//	   descent (descendChildren, an informer-served cluster): no
//	   child_resolve_failed, not a widget unit, a known leaf; a new class's lane
//	   completes with no unit_error and no hand-back, and each RESTAction cell
//	   is stored under the class identity with the key the browser's /call
//	   derives (the handler's own pagination and extras derivation), one cell
//	   per child, paginated child included. The paginated child's body is the
//	   window its key folds (its filter returns .slice): #966's failure class,
//	   a paginated key holding another window's body, fails here.
//	R2 a widget child whose resolve genuinely fails still has an unknown
//	   boundary: the page is unknown and the class is handed back.
//	R3 the classification is the dispatcher's routing (RouteKey over All()).
//
// Everything below the resolver edges is real: the RBAC and Secrets informers,
// the learned registry and its first-login hook, the walker's descent and its
// objects.Get, the lane, the RESTAction seed (key mint, skip, admission,
// resolve and Put through the production tail) and the RESTAction fetch from
// the informer. The widgets resolve is stubbed for widgets only (no cluster);
// anything else reaches the real widgets.Resolve, as it does in production.

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	s1850RA        = "s1850-options"       // an unpaginated RESTAction child
	s1850RAPaged   = "s1850-paged-opts"    // one whose ref declares a slice
	s1850Failing   = "s1850-broken-widget" // a widget child whose resolve fails
	s1850PageName  = "pb"                  // the home page of the l1646 fixture
	s1850Walker    = "s1850-walker"
	s1850NewcomerA = "s1850-newcomer"
)

func s1850RAObj(name string) *unstructured.Unstructured {
	return s1850RAObjSpec(name, map[string]any{"api": []any{}, "filter": `"` + name + `"`})
}

// s1850PagedRAObj is a RESTAction whose body depends on the pagination it is
// resolved at: one api stage (an informer-served LIST the class may read), so
// the resolve reaches the dict that carries .slice, and a filter that returns
// .slice. Resolved at the pagination its key folds, the body is that slice;
// resolved unpaginated, it is null (#966: a paginated key holding another
// window's body).
func s1850PagedRAObj(name string) *unstructured.Unstructured {
	return s1850RAObjSpec(name, map[string]any{
		"api": []any{map[string]any{
			"name": "list-ras",
			"path": "/apis/" + h1RAGVR.Group + "/" + h1RAGVR.Version + "/namespaces/" + h1NS + "/" + h1RAGVR.Resource,
			"verb": "GET",
		}},
		"filter": ".slice",
	})
}

func s1850RAObjSpec(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": name, "namespace": h1NS},
		"spec":       spec,
	}}
}

// s1850RAPath is the /call path the page's resolved ref carries for a
// RESTAction (resourcesrefs buildPath's shape, a declared slice included).
func s1850RAPath(name, window string) string {
	return "/call?apiVersion=templates.krateo.io%2Fv1&name=" + name + "&namespace=" + h1NS + window + "&resource=restactions"
}

func s1850WidgetPath(name string) string {
	return "/call?apiVersion=" + h1WidgetGVR.Group + "%2F" + h1WidgetGVR.Version + "&name=" + name + "&namespace=" + h1NS + "&resource=" + h1WidgetGVR.Resource
}

type s1850Env struct {
	*l1646Env
	logs *syncBuffer
}

// s1850Setup is l1646Setup over a cluster whose informers also serve the
// RESTAction children (and, for R2, a widget child), with the page's declared
// children reached through the REAL descent.
func s1850Setup(t *testing.T, children []navChildRef, extra ...runtime.Object) *s1850Env {
	t.Helper()
	logs := captureDefaultSlogForTest(t, slog.LevelDebug)
	objs := append([]runtime.Object{s1850RAObj(s1850RA), s1850PagedRAObj(s1850RAPaged)}, extra...)
	env := &l1646Env{l262Env: l262Setup(t, l262Opts{extraUsers: []string{s1850NewcomerA}, extraObjs: objs})}
	env.rw.EnsureResourceType(h1RAGVR)
	env.rw.EnsureResourceType(h1WidgetGVR)
	sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	if err := env.rw.WaitForCacheSync(sctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	l262Stubs(t, l262StubOpts{})
	// The RESTAction seed reads the RESTAction from the informer, as in production.
	prevGet := seedObjectsGetFn
	seedObjectsGetFn = objects.Get
	t.Cleanup(func() { seedObjectsGetFn = prevGet })

	env.nav = l1646Declared(l1646Id)
	env.deps.navHarv = env.nav
	// The engine's service-account endpoint, as production wires it: the
	// RESTAction resolve needs a rest.Config to start its api stages. The
	// address is unreachable; the stage is served from the informer.
	env.deps.saEP = endpoints.Endpoint{ServerURL: "http://127.0.0.1:1"}
	env.deps.saRC = &rest.Config{Host: "http://127.0.0.1:1"}
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return l1646StdMenu(), nil })

	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	resetFirstLoginLaneMetricsForTest()
	t.Cleanup(resetFirstLoginLaneMetricsForTest)
	// A widget resolves (no cluster to resolve it against); anything the widgets
	// handler does not serve reaches the REAL widgets.Resolve, as it would in
	// production.
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		if o.In.GroupVersionKind().Group != h1WidgetGVR.Group {
			return widgets.Resolve(ctx, o)
		}
		env.countResolve(o.In.GetName())
		return h1WidgetUnstructured(map[string]any{}), nil
	}))

	// The walk reaches the home page's declared children through the real
	// descent, informer-served, under an identity that may read them.
	walkCtx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://kube.invalid"}),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: s1850Walker, Groups: []string{l262Group}}))
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(env.nav))
	_ = w.descendChildren(walkCtx, h1WidgetGVR, l1646Widget(s1850PageName), 2, children)

	lctx, lcancel := context.WithCancel(context.Background())
	env.cancel = lcancel
	t.Cleanup(func() {
		lcancel()
		deadline := time.Now().Add(15 * time.Second)
		for {
			env.lane.mu.Lock()
			idle := env.lane.workers == 0
			env.lane.mu.Unlock()
			if idle || time.Now().After(deadline) {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	})
	env.lane = newFirstLoginLane(lctx, env.deps)
	env.lane.ready = func() bool { return true }
	env.lane.admit = func() (int64, int64, int64) { return 1 << 40, 1 << 30, 1 << 10 }
	cache.RegisterFirstLoginHook(env.lane.onFirstLogin)
	return &s1850Env{l1646Env: env, logs: logs}
}

func (e *s1850Env) loginAndWait(t *testing.T, user string) {
	t.Helper()
	if _, err := e.kube.CoreV1().Secrets(l262AuthnNS).Create(context.Background(), l1646Cfg(t, user, "1"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	l1646WaitFor(t, "the lane run", func() bool {
		return laneCompleted.Load()+laneHandedBack.Load() == 1 && laneRunning.Load() == 0
	})
}

// s1850BrowserKey is the key the RESTAction handler derives for the browser's
// /call of path under the user's identity: the handler's own pagination
// (paginationInfo) and extras (util.ParseExtras) derivations over the request.
func s1850BrowserKey(t *testing.T, user, path string) (string, cacheHandle) {
	t.Helper()
	req := httptest.NewRequest("GET", path, nil).WithContext(l262CustomerCtx(user, []string{l262Group}))
	perPage, page := paginationInfo(slog.Default(), req)
	extras, err := util.ParseExtras(req)
	if err != nil {
		t.Fatalf("ParseExtras: %v", err)
	}
	ref, ok := objects.ParseCallPathToObjectRef(path)
	if !ok {
		t.Fatalf("not a /call path: %s", path)
	}
	k, h, in := dispatchCacheLookupKey(req.Context(), "restactions", h1RAGVR.Group, h1RAGVR.Version, ref.Resource,
		ref.Namespace, ref.Name, perPage, page, extras)
	if h == nil || k == "" || in == nil || in.BindingUID == "" {
		t.Fatalf("PRECONDITION: a restactions key with a BindingUID for %s", ref.Name)
	}
	return k, h
}

func s1850Count(logs *syncBuffer, msg, name string) int {
	n := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"msg":"`+msg+`"`) && (name == "" || strings.Contains(line, name)) {
			n++
		}
	}
	return n
}

// ── R1 ───────────────────────────────────────────────────────────────────────

func TestR1_1850_ARESTActionChild_IsAKnownLeaf_BuiltThroughTheRESTActionSeed_WithTheBrowsersKey(t *testing.T) {
	env := s1850Setup(t, []navChildRef{
		{ID: "opts", Path: s1850RAPath(s1850RA, ""), Verb: "GET", Allowed: true},
		{ID: "opts-paged", Path: s1850RAPath(s1850RAPaged, "&page=1&perPage=5"), Verb: "GET", Allowed: true},
	})

	// Observe the whole signature first (a failing run reports all of it), then
	// assert.
	walkFailed := s1850Count(env.logs, "phase1.walk.child_resolve_failed", s1850RA) +
		s1850Count(env.logs, "phase1.walk.child_resolve_failed", s1850RAPaged)
	raWidgetUnits := 0
	for _, e := range env.nav.snapshot() {
		if e.GVR == h1RAGVR {
			raWidgetUnits++
		}
	}
	tree := newLandingTree(env.nav.declaredSnapshot())
	units, unknown := tree.subtree(navWidgetCoordKey(h1WidgetGVR, h1NS, s1850PageName))
	got := map[string]navWidgetEntry{}
	for _, u := range units {
		got[u.Name] = u
	}
	env.loginAndWait(t, s1850NewcomerA)
	unitErrors := s1850Count(env.logs, "prewarm.first_login_lane.unit_error", "")
	landing, _, _ := landingSetFor(context.Background(), env.deps, cache.LearnedIdentity{Username: s1850NewcomerA, Groups: []string{l262Group}})
	widgetUnits, raUnits := 0, 0
	for _, u := range landing {
		if u.RESTAction {
			raUnits++
		} else {
			widgetUnits++
		}
	}
	claimed := cache.FirstLoginLaneStatsSnapshot().UnitsClaimed
	t.Logf("walk: child_resolve_failed(RESTAction children)=%d widget_units(RESTAction)=%d page_unknown=%v navKnown=%v; "+
		"lane: completed=%d handed_back=%d nav_unknown=%d unit_error=%d landing(widgets=%d restactions=%d) claimed=%d",
		walkFailed, raWidgetUnits, unknown, got[s1850RA].NavKnown,
		laneCompleted.Load(), laneHandedBack.Load(), laneNavUnknown.Load(), unitErrors, widgetUnits, raUnits, claimed)

	// The walk: no widget resolve of a RESTAction, no widget unit for it.
	if walkFailed != 0 {
		t.Fatalf("the walk resolved a RESTAction child as a widget and failed (%d child_resolve_failed)", walkFailed)
	}
	if raWidgetUnits != 0 {
		t.Fatalf("a RESTAction child was harvested as a widget unit (%d): every widget seed loop would build it", raWidgetUnits)
	}
	// It is a known leaf of the declared tree: the home page is a known subtree.
	if unknown {
		t.Fatalf("the page listing RESTAction children has an unknown boundary: %v", l1646Names(units))
	}
	for _, name := range []string{s1850RA, s1850RAPaged} {
		if u, ok := got[name]; !ok || !u.RESTAction || !u.NavKnown || u.DeclaresNav || u.GVR != h1RAGVR {
			t.Fatalf("RESTAction child %s in the page subtree = %+v (present=%v), want a known RESTAction leaf", name, u, ok)
		}
	}
	if pg := got[s1850RAPaged].Pagination; pg != (prewarmPagination{PerPage: 5, Page: 1}) {
		t.Fatalf("the paginated child carries its path's pagination, got %+v", pg)
	}
	// A new class's lane completes: nothing unknown, no failing unit, no hand-back.
	if laneCompleted.Load() != 1 || laneHandedBack.Load() != 0 || laneNavUnknown.Load() != 0 || laneHomeUnresolved.Load() != 0 {
		t.Fatalf("lane: completed=%d handed_back=%d nav_unknown=%d home_unresolved=%d, want 1/0/0/0",
			laneCompleted.Load(), laneHandedBack.Load(), laneNavUnknown.Load(), laneHomeUnresolved.Load())
	}
	if unitErrors != 0 {
		t.Fatalf("the lane logged %d unit_error lines", unitErrors)
	}
	// A lane claim is a widget key: a RESTAction child is never claimed as one.
	if raUnits != 2 || claimed > uint64(widgetUnits) {
		t.Fatalf("landing set holds %d RESTAction children (want 2); %d claims for %d widget units", raUnits, claimed, widgetUnits)
	}

	// Each RESTAction cell is stored under the class identity, with the key the
	// browser's /call derives for that path: exactly one cell per child, and it
	// IS that key (keys are frozen: the seed mints no other).
	store := cache.ResolvedCache()
	for _, c := range []struct{ name, path string }{
		{s1850RA, s1850RAPath(s1850RA, "")},
		{s1850RAPaged, s1850RAPath(s1850RAPaged, "&page=1&perPage=5")},
	} {
		want, h := s1850BrowserKey(t, s1850NewcomerA, c.path)
		cell, ok := h.GetNoTouch(want)
		if !ok {
			t.Fatalf("no cell for %s under the key the browser's /call derives", c.name)
		}
		// #966: the paginated cell holds the body of the window its key folds.
		// The RESTAction's filter returns .slice, so a resolve at any other
		// pagination (unpaginated: null) stores another window's body under
		// this key.
		if c.name == s1850RAPaged {
			var body struct {
				Status map[string]any `json:"status"`
			}
			if err := json.Unmarshal(cell.RawJSON, &body); err != nil {
				t.Fatalf("paginated cell body: %v", err)
			}
			wantSlice := map[string]any{"page": float64(1), "perPage": float64(5), "offset": float64(0)}
			if !reflect.DeepEqual(body.Status, wantSlice) {
				t.Fatalf("the paginated cell holds the body of another window: status=%v, want %v (the slice its key folds)", body.Status, wantSlice)
			}
		}
		var held []string
		for _, k := range store.KeysForTest() {
			e, ok := store.Get(k)
			if !ok || e == nil || e.Inputs == nil || e.Inputs.CacheEntryClass != "restactions" || e.Inputs.Name != c.name {
				continue
			}
			held = append(held, k)
		}
		if len(held) != 1 || held[0] != want {
			t.Fatalf("restactions cells for %s: %d, want exactly the browser's key (equal=%v)", c.name, len(held), len(held) == 1 && held[0] == want)
		}
	}
}

// ── R2 ───────────────────────────────────────────────────────────────────────

func TestR2_1850_AWidgetChildWhoseResolveFails_StaysUnknown_AndTheClassIsHandedBack(t *testing.T) {
	// The widget's resolve fails at validation (a widget whose status the CRD
	// schema rejects); its apiRef resolves to nothing (no cluster).
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		return map[string]any{}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error {
		return errS1850Invalid
	}))
	broken := l1646Widget(s1850Failing)
	env := s1850Setup(t, []navChildRef{
		{ID: "opts", Path: s1850RAPath(s1850RA, ""), Verb: "GET", Allowed: true},
		{ID: "broken", Path: s1850WidgetPath(s1850Failing), Verb: "GET", Allowed: true},
	}, broken)

	if n := s1850Count(env.logs, "phase1.walk.child_resolve_failed", s1850Failing); n != 1 {
		t.Fatalf("PRECONDITION: the widget child's walk resolve fails once, got %d", n)
	}
	u := l1646Unit(t, env.nav, s1850Failing)
	if u.NavKnown {
		t.Fatal("a widget whose resolve failed must keep an unknown nav boundary")
	}
	tree := newLandingTree(env.nav.declaredSnapshot())
	if _, unknown := tree.subtree(navWidgetCoordKey(h1WidgetGVR, h1NS, s1850PageName)); !unknown {
		t.Fatal("the page listing a widget the walk could not resolve must be unknown")
	}
	env.loginAndWait(t, s1850NewcomerA)
	if laneHandedBack.Load() != 1 || laneNavUnknown.Load() != 1 || laneCompleted.Load() != 0 {
		t.Fatalf("lane: handed_back=%d nav_unknown=%d completed=%d, want 1/1/0",
			laneHandedBack.Load(), laneNavUnknown.Load(), laneCompleted.Load())
	}
}

var errS1850Invalid = errors.New("status.widgetData does not match the widget schema")

// ── R3 ───────────────────────────────────────────────────────────────────────

// The classification is the dispatcher's routing: RouteKey over All()'s keys.
func TestR3_1850_TheChildClassificationIsTheDispatchersRouting(t *testing.T) {
	all := All()
	for _, c := range []struct {
		path string
		want string // "" = no resolve handler (raw passthrough)
	}{
		{s1850RAPath("x", ""), templatesv1.RouteRESTActions},
		{s1850WidgetPath("x"), templatesv1.RouteWidgets},
		{"/call?apiVersion=v1&name=x&namespace=n&resource=configmaps", ""},
	} {
		ref, ok := objects.ParseCallPathToObjectRef(c.path)
		if !ok {
			t.Fatalf("not a /call path: %s", c.path)
		}
		gv, _ := schema.ParseGroupVersion(ref.APIVersion)
		k := templatesv1.RouteKey(gv.WithResource(ref.Resource))
		_, served := all[k]
		if c.want == "" {
			if served {
				t.Fatalf("%s: routed to %q, want the passthrough", c.path, k)
			}
			continue
		}
		if k != c.want || !served {
			t.Fatalf("%s: routed to %q (served=%v), want %q", c.path, k, served, c.want)
		}
	}
	// The walk takes exactly the children the RESTAction handler serves.
	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h1NS, withNavWidgetHarvester(h))
	for _, c := range []struct {
		path string
		take bool
	}{{s1850RAPath("x", ""), true}, {s1850WidgetPath("y"), false}} {
		ref, _ := objects.ParseCallPathToObjectRef(c.path)
		if got := w.takeRESTActionChild(context.Background(), navChildRef{Path: c.path, Verb: "GET"}, ref); got != c.take {
			t.Fatalf("takeRESTActionChild(%s) = %v, want %v", c.path, got, c.take)
		}
	}
}
