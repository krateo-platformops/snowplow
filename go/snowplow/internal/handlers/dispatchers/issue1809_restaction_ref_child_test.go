package dispatchers

// issue1809_restaction_ref_child_test.go — #1809: a RESTAction reached through a
// widget's resourcesRefs is resolved by the RESTAction path and warmed under the
// key its live `/call` looks up; a widget child keeps the widget path.
//
// THE DEFECT (origin/main): the walk handed every resourcesRefs child to
// widgets.Resolve. For a RESTAction child that validates status.widgetData
// against the RESTAction CRD, which has no widgetData, so the resolve failed on
// every pass (phase1.walk.child_resolve_failed), the child was harvested as a
// WIDGET seed unit (prewarm.engine.seed.operational_failure on every seed pass)
// and its `/call` cell was never warmed.
//
// REAL, end to end, on the shared #643 harness with the walk on: the engine's
// boot pass (rePrewarmBoot → the walk's REAL widgets.Resolve, whose CRD-status
// validation is answered by the harness's discovery + CRD endpoint, including
// the RESTAction CRD with no widgetData) → seedScopeYielding → seedOneRestaction
// (real key, real restactions.Resolve, real userAccessFilter narrowing, real
// L1 Put). The customer `/call` is the REAL RESTAction().ServeHTTP, with the
// real fetch and the real RBAC gate, for a group member who is not the cohort
// representative the seed resolved as.
//
// Not t.Parallel(): reassigns package vars.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	r1809Root   = "r1809-root"
	r1809Child  = "r1809-child"
	r1809Opts   = "r1809-opts" // the RESTAction reached through the root's resourcesRefs
	r1809Member = "r1809-member"
)

// r1809Ref is a static GET resourcesRefs item pointing at (gvr, name).
func r1809Ref(gvr schema.GroupVersionResource, name string) map[string]any {
	return map[string]any{
		"id": "ref-" + name, "apiVersion": gvr.Group + "/" + gvr.Version,
		"resource": gvr.Resource, "name": name, "namespace": h643NS, "verb": "GET",
	}
}

// r1809OptsRA is an options source shaped like a form's option RESTAction: one
// stage listing objects with a static userAccessFilter, and a filter projecting
// [{label, value}]. Its result is per-requester (the filter narrows the rows by
// what the requester may list), so it is seeded per target identity.
func r1809OptsRA() *unstructured.Unstructured {
	ra := h643RA(r1809Opts, "")
	ra.Object["spec"] = map[string]any{
		"api": []any{map[string]any{
			"name": "things", "verb": "GET",
			"path": "/apis/" + h643ThingsGVR.Group + "/" + h643ThingsGVR.Version + "/namespaces/" + h643NS + "/" + h643ThingsGVR.Resource,
			"userAccessFilter": map[string]any{
				"verb": "list", "group": h643WidgetGVR.Group, "resource": h643WidgetGVR.Resource,
				"namespaceFrom": ".metadata.namespace",
			},
		}},
		"filter": `[(.things.items // [])[] | .metadata.name | {label: ., value: .}]`,
	}
	return ra
}

// r1809Setup builds root → {RESTAction r1809-opts, panel r1809-child} and points
// the engine's boot pass at the root.
func r1809Setup(t *testing.T) *h643Env {
	t.Helper()
	root := b2Panel(r1809Root, r1809Root+"-ra", nil, "")
	root.Object["spec"].(map[string]any)["resourcesRefs"] = map[string]any{"items": []any{
		r1809Ref(h643RAGVR, r1809Opts),
		r1809Ref(h643WidgetGVR, r1809Child),
	}}
	tree := &b2Tree{objs: []*unstructured.Unstructured{
		b2IntRA(r1809Root + "-ra"), root,
		b2IntRA(r1809Child + "-ra"), b2Panel(r1809Child, r1809Child+"-ra", nil, ""),
		r1809OptsRA(),
	}}
	env := b2Setup(t, h643K, r1809Root, tree)
	// A userAccessFilter stage dials snowplow's own ServiceAccount endpoint (the
	// in-cluster SA); here that is the harness endpoint, as the seed's is.
	t.Cleanup(restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		ep := env.deps.saEP
		return &ep, nil
	}))
	return env
}

// r1809OptsCall is the `/call` URL the browser requests for the RESTAction
// child — the path resourcesrefs.buildPath gives the ref.
func r1809OptsCall() string {
	q := url.Values{}
	q.Set("resource", h643RAGVR.Resource)
	q.Set("apiVersion", h643RAGVR.Group+"/"+h643RAGVR.Version)
	q.Set("namespace", h643NS)
	q.Set("name", r1809Opts)
	return "/call?" + q.Encode()
}

// r1809MemberCtx is a customer request context: a group member who is NOT the
// cohort representative the seed resolved as.
func r1809MemberCtx(env *h643Env) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: env.ep.srv.URL}),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: r1809Member, Groups: []string{"h643-g0"}}))
}

// r1809Serve runs the REAL RESTAction handler for the member and returns the
// response plus how many times the RESTAction resolver ran (0 = an L1 hit).
func r1809Serve(t *testing.T, env *h643Env) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	var resolves atomic.Int64
	restore := setRestactionsResolveForTest(func(ctx context.Context, opts restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
		resolves.Add(1)
		return restactions.Resolve(ctx, opts)
	})
	defer restore()
	rec := httptest.NewRecorder()
	RESTAction().ServeHTTP(rec, httptest.NewRequest("GET", r1809OptsCall(), nil).WithContext(r1809MemberCtx(env)))
	return rec, resolves.Load()
}

// r1809Lines returns the captured log lines carrying msg that name needle.
func r1809Lines(buf *syncBuffer, msg, needle string) []string {
	var out []string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, `"msg":"`+msg+`"`) && strings.Contains(l, needle) {
			out = append(out, l)
		}
	}
	return out
}

// TestIssue1809_RESTActionRefChild_WarmedUnderItsCallKey — the acceptance arm.
//
// RED on origin/main (run there, see the PR): the boot pass logs
// phase1.walk.child_resolve_failed for the RESTAction (the widget-status
// validation against its CRD: "schema OpenAPI v3 not found for version: v1"),
// the RESTAction is harvested as a WIDGET seed unit and is not a harvested
// RESTAction unit, so the RBAC-shift reseed — whose domain is the harvested
// units — never re-warms its cell: after an RBAC shift the member's first
// `/call` is cold.
//
// NOT RED on origin/main, and asserted anyway because it is the contract: right
// after the boot pass the member's cell is warm, through the proactive
// RESTAction seed (unionProactiveRARefs, every RBAC-reachable RESTAction in the
// informer), which reaches the RESTAction independently of the walk.
func TestIssue1809_RESTActionRefChild_WarmedUnderItsCallKey(t *testing.T) {
	env := r1809Setup(t)
	if got := h643Cohorts(); got != h643K {
		t.Fatalf("fixture precondition: %d cohorts, want %d", got, h643K)
	}
	t.Cleanup(restactionsapi.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: env.ep.srv.URL}, nil
	}))
	// The rbac-shift handler drains the PROCESS engine's accumulator and
	// re-enqueues on the process queue: leave both clean (as F9 does).
	single := prewarmEngineSingleton()
	drainSingleton := func() {
		single.rbacShift.Drain()
		for single.queue.Len() > 0 {
			it, _ := single.queue.Get()
			single.queue.Forget(it)
			single.queue.Done(it)
		}
	}
	drainSingleton()
	t.Cleanup(drainSingleton)
	cache.ResetRBACShiftHooksForTest()
	t.Cleanup(cache.ResetRBACShiftHooksForTest)
	var rotated cache.RotatedSubjectSet
	cache.RegisterRBACShiftHook(func(r cache.RotatedSubjectSet) { rotated = r })
	logs := captureDefaultSlogForTest(t, -8) // every level

	// ── the boot pass: walk + seed ──
	env.pass(prewarmScope{kind: scopeKindBoot})

	if got := b2WalkObs(r1809Root); got != 1 {
		t.Fatalf("precondition: the boot walk did not resolve the root (observations=%d)", got)
	}
	if l := r1809Lines(logs, "phase1.walk.child_resolve_failed", r1809Opts); len(l) != 0 {
		t.Fatalf("#1809 RED: the walk resolved the RESTAction child as a widget and failed:\n%s", strings.Join(l, "\n"))
	}
	if l := r1809Lines(logs, "prewarm.engine.seed.operational_failure", r1809Opts); len(l) != 0 {
		t.Fatalf("#1809 RED: the seed treated the RESTAction child as a widget unit and failed:\n%s", strings.Join(l, "\n"))
	}
	for _, e := range env.deps.navHarv.snapshot() {
		if isRESTActionGVR(e.GVR) {
			t.Fatalf("#1809 RED: the RESTAction child was harvested as a widget seed unit: %+v", e)
		}
	}
	harvestedRA := false
	for _, u := range enumerateResident(context.Background(), env.deps, false) {
		if !u.isWidget && u.ra.Namespace == h643NS && u.ra.Name == r1809Opts && u.harvested && len(u.targets) > 0 {
			harvestedRA = true
		}
	}
	if !harvestedRA {
		t.Fatal("#1809 RED: the RESTAction child is not a harvested RESTAction seed unit with targets")
	}

	// The member's live key — derived exactly as the handler derives it.
	mctx := r1809MemberCtx(env)
	key, handle, inputs := dispatchCacheLookupKey(mctx, "restactions",
		h643RAGVR.Group, h643RAGVR.Version, h643RAGVR.Resource, h643NS, r1809Opts, -1, -1, nil)
	if handle == nil || key == "" || inputs == nil || inputs.BindingUID == "" {
		t.Fatalf("precondition: the member must derive a live, cacheable key; key=%q inputs=%+v", key, inputs)
	}
	if _, warm := handle.GetNoTouch(key); !warm {
		t.Fatalf("after the boot pass the RESTAction child's /call cell is cold for a cohort member (key %q)", key)
	}

	// ── an RBAC shift: the reseed re-warms the rotated identities' units ──
	cache.ResolvedCache().DeleteForTest(key)
	subjects := make([]cache.RotatedSubject, 0, h643K)
	for i := 0; i < h643K; i++ {
		subjects = append(subjects, cache.RotatedSubject{Kind: "Group", Name: "h643-g" + itoaLine(i)})
	}
	cache.NotifyRBACShiftForTest(subjects)
	if rotated.Len() != h643K {
		t.Fatalf("precondition: rotated set has %d subjects, want %d", rotated.Len(), h643K)
	}
	single.rbacShift.Merge(rotated)
	env.pass(prewarmScope{kind: scopeKindRBACShift})

	if l := r1809Lines(logs, "prewarm.engine.reseed.target_error", r1809Opts); len(l) != 0 {
		t.Fatalf("#1809 RED: the rbac-shift reseed failed on the RESTAction child:\n%s", strings.Join(l, "\n"))
	}
	reseeded, warm := handle.GetNoTouch(key)
	if !warm {
		t.Fatalf("#1809 RED: after the rbac-shift reseed the RESTAction child's /call cell is cold for a cohort member (key %q)", key)
	}
	if reseeded.Inputs == nil || !reseeded.Inputs.HasUAF {
		t.Fatalf("the reseeded cell must carry HasUAF (its rows are narrowed per requester, so the short UAF TTL caps it); Inputs=%+v", reseeded.Inputs)
	}

	// ── the first live /call is a hit… ──
	hit, resolves := r1809Serve(t, env)
	if hit.Code != http.StatusOK {
		t.Fatalf("first /call: status %d body=%s", hit.Code, hit.Body.String())
	}
	if resolves != 0 {
		t.Fatalf("#1809: the first /call resolved %d times; want an L1 hit (0)", resolves)
	}
	if hit.Body.String() != string(reseeded.RawJSON) {
		t.Fatalf("the hit did not serve the reseeded cell's bytes\nserved: %s\ncell:   %s", hit.Body.String(), reseeded.RawJSON)
	}
	if !strings.Contains(hit.Body.String(), "thing-0") {
		t.Fatalf("the served body does not carry the RESTAction's rows: %s", hit.Body.String())
	}

	// …byte-identical to a cold resolve of the same /call.
	cache.ResolvedCache().DeleteForTest(key)
	if _, still := handle.GetNoTouch(key); still {
		t.Fatal("precondition: the cell must be gone before the cold control")
	}
	cold, coldResolves := r1809Serve(t, env)
	if cold.Code != http.StatusOK || coldResolves != 1 {
		t.Fatalf("cold control: status %d, %d resolves (want 200, 1) body=%s", cold.Code, coldResolves, cold.Body.String())
	}
	if hit.Body.String() != cold.Body.String() {
		t.Fatalf("#1809: the prewarmed body differs from a cold resolve\nprewarmed: %s\ncold:      %s", hit.Body.String(), cold.Body.String())
	}
}

// TestIssue1809_WidgetRefChild_Unchanged — a widget child keeps the widget
// path: the walk resolves it (its content cell is written), it is harvested as
// a widget seed unit, and the seed warms its per-user widgets cell. Passes on
// origin/main too (the control that the dispatch does not move widgets).
func TestIssue1809_WidgetRefChild_Unchanged(t *testing.T) {
	env := r1809Setup(t)
	logs := captureDefaultSlogForTest(t, -8)

	env.pass(prewarmScope{kind: scopeKindBoot})

	if got := b2WalkObs(r1809Child); got != 1 {
		t.Fatalf("the walk did not resolve the widget child (observations=%d)", got)
	}
	if l := r1809Lines(logs, "phase1.walk.child_resolve_failed", r1809Child); len(l) != 0 {
		t.Fatalf("the widget child failed to resolve:\n%s", strings.Join(l, "\n"))
	}
	if _, ok := cache.ResolvedCache().GetNoTouch(b2WCKey(r1809Child)); !ok {
		t.Fatal("the walk did not write the widget child's content cell")
	}
	harvested := false
	for _, e := range env.deps.navHarv.snapshot() {
		if e.GVR == h643WidgetGVR && e.Name == r1809Child {
			harvested = true
		}
	}
	if !harvested {
		t.Fatal("the widget child is not a widget seed unit")
	}
	key, handle, _ := dispatchCacheLookupKey(h643CohortCtx(env), "widgets",
		h643WidgetGVR.Group, h643WidgetGVR.Version, h643WidgetGVR.Resource, h643NS, r1809Child, -1, -1, nil)
	if _, ok := handle.GetNoTouch(key); !ok {
		t.Fatal("the seed did not warm the widget child's per-user widgets cell")
	}
}

// TestIssue1809_RESTActionChild_NotSeededWhenItsCallAddressesAnotherCell — the
// RESTAction seed keys a RESTAction unpaginated with no request extras, so a
// child whose /call carries either is not recorded (it would warm a cell the
// request never reads).
func TestIssue1809_RESTActionChild_NotSeededWhenItsCallAddressesAnotherCell(t *testing.T) {
	for name, path := range map[string]string{
		"plain":     r1809OptsCall(),
		"paginated": r1809OptsCall() + "&page=1&perPage=5",
		"extras":    r1809OptsCall() + "&extras=" + url.QueryEscape(`{"k":"v"}`),
	} {
		h := newNavWidgetHarvester()
		w := newPhase1Walker(nil, h643AuthnNS, withNavWidgetHarvester(h))
		w.reachRESTActionChild(context.Background(), navChildRef{Path: path, Verb: "GET"})
		got := h.restActionChildren()
		if want := name == "plain"; (len(got) == 1) != want {
			t.Fatalf("%s: recorded %v; want recorded=%v", name, got, want)
		}
		if name == "plain" && (got[0].Name != r1809Opts || got[0].Namespace != h643NS ||
			got[0].Resource != h643RAGVR.Resource || got[0].APIVersion != h643RAGVR.Group+"/"+h643RAGVR.Version) {
			t.Fatalf("recorded %+v; want the coordinates the /call URL names", got[0])
		}
		if len(h.snapshot()) != 0 {
			t.Fatalf("%s: a RESTAction child must never be a widget seed unit", name)
		}
	}
}

// TestIssue1809_RESTActionChild_ForgottenOnGone — a GONE verdict for the
// RESTAction drops it from the seed set, through the harvester's one removal
// path; a verdict for a widget of the same name does not.
func TestIssue1809_RESTActionChild_ForgottenOnGone(t *testing.T) {
	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h643AuthnNS, withNavWidgetHarvester(h))
	w.reachRESTActionChild(context.Background(), navChildRef{Path: r1809OptsCall(), Verb: "GET"})
	if got := h.forgetCoordinate(h643WidgetGVR, h643NS, r1809Opts); got != 0 || len(h.restActionChildren()) != 1 {
		t.Fatalf("a widget verdict dropped the RESTAction child (dropped=%d)", got)
	}
	if got := h.forgetCoordinate(h643RAGVR, h643NS, r1809Opts); got != 1 || len(h.restActionChildren()) != 0 {
		t.Fatalf("the RESTAction's GONE verdict did not drop it (dropped=%d, left=%v)", got, h.restActionChildren())
	}
	if refs := liveRestActionRefsWalk(h, peekLiveWidgetOK, nil); len(refs) != 0 {
		t.Fatalf("a forgotten RESTAction child is still seeded: %v", refs)
	}
}
