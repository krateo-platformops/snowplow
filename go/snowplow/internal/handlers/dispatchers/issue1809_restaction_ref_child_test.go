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
	"github.com/krateo-platformops/snowplow/internal/objects"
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
	return r1809SetupRefs(t, r1809Ref(h643RAGVR, r1809Opts), r1809Ref(h643WidgetGVR, r1809Child))
}

// r1809SetupRefs is r1809Setup with the root's resourcesRefs items given.
func r1809SetupRefs(t *testing.T, items ...any) *h643Env {
	t.Helper()
	root := b2Panel(r1809Root, r1809Root+"-ra", nil, "")
	root.Object["spec"].(map[string]any)["resourcesRefs"] = map[string]any{"items": items}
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

// r1809Parent is the root widget as the walk fetched it: generation gen, its
// static resourcesRefs naming items.
func r1809Parent(gen int64, items ...any) *unstructured.Unstructured {
	p := b2Panel(r1809Root, r1809Root+"-ra", nil, "")
	p.SetGeneration(gen)
	p.Object["spec"].(map[string]any)["resourcesRefs"] = map[string]any{"items": items}
	return p
}

// r1809Fetched is the RESTAction child as objects.Get returns it.
func r1809Fetched() objects.Result {
	return objects.Result{GVR: h643RAGVR, Unstructured: r1809OptsRA()}
}

// r1809Reach records the RESTAction child reached through parent's resourcesRefs
// at path on a fresh harvester, as walkChild does after the fetch.
func r1809Reach(t *testing.T, parent *unstructured.Unstructured, path string, got objects.Result) *navWidgetHarvester {
	t.Helper()
	h := newNavWidgetHarvester()
	w := newPhase1Walker(nil, h643AuthnNS, withNavWidgetHarvester(h))
	if err := w.walkChild(context.Background(), h643WidgetGVR, parent, navChildRef{Path: path, Verb: "GET"}, got, 0); err != nil {
		t.Fatalf("walkChild: %v", err)
	}
	return h
}

// r1809Seeded reports whether the RESTAction child is among the seed's refs.
func r1809Seeded(refs []templatesv1.ObjectReference) bool {
	for _, r := range refs {
		if r.Namespace == h643NS && r.Name == r1809Opts {
			return true
		}
	}
	return false
}

// r1809ForgetLive removes coordinate from the process-wide fake informer.
func r1809ForgetLive(gvr schema.GroupVersionResource, ns, name string) {
	fakeInformer.mu.Lock()
	k := navWidgetCoordKey(gvr, ns, name)
	delete(fakeInformer.m, k)
	delete(fakeInformer.absent, k)
	fakeInformer.mu.Unlock()
}

// TestIssue1809_RESTActionChild_NotSeededWhenItsCallAddressesAnotherCell — the
// RESTAction seed keys a RESTAction unpaginated with no request extras, so a
// child whose /call carries either is not recorded (it would warm a cell the
// request never reads).
func TestIssue1809_RESTActionChild_NotSeededWhenItsCallAddressesAnotherCell(t *testing.T) {
	parent := r1809Parent(1, r1809Ref(h643RAGVR, r1809Opts))
	for name, path := range map[string]string{
		"plain":     r1809OptsCall(),
		"paginated": r1809OptsCall() + "&page=1&perPage=5",
		"extras":    r1809OptsCall() + "&extras=" + url.QueryEscape(`{"k":"v"}`),
	} {
		h := r1809Reach(t, parent, path, r1809Fetched())
		got := h.restActionChildren()
		if want := name == "plain"; (len(got) == 1) != want {
			t.Fatalf("%s: recorded %v; want recorded=%v", name, got, want)
		}
		if name == "plain" {
			ref := got[0].ref
			if ref.Name != r1809Opts || ref.Namespace != h643NS ||
				ref.Resource != h643RAGVR.Resource || ref.APIVersion != h643RAGVR.Group+"/"+h643RAGVR.Version {
				t.Fatalf("recorded %+v; want the fetched RESTAction's coordinates", ref)
			}
			if gen, ok := got[0].parents[navWidgetCoordKey(h643WidgetGVR, h643NS, r1809Root)]; !ok || gen != 1 {
				t.Fatalf("the parent sighting is %v; want the root at generation 1", got[0].parents)
			}
		}
		if len(h.snapshot()) != 0 {
			t.Fatalf("%s: a RESTAction child must never be a widget seed unit", name)
		}
	}
}

// TestIssue1809_RESTActionChild_NonCanonicalCallURL_SeedsTheLiveKey — review
// fix 1: the child's coordinates come from the fetch (got.GVR, the fetched
// object's namespace and name), the source the live `/call` keys with, never
// from the spelling of its URL. For each spelling, the live key is derived by
// the REAL handler fetch (fetchObject) of that URL for a customer, and the seed
// key exactly as seedOneRestaction derives it from the recorded reference.
func TestIssue1809_RESTActionChild_NonCanonicalCallURL_SeedsTheLiveKey(t *testing.T) {
	env := r1809Setup(t)
	mctx := r1809MemberCtx(env)
	parent := r1809Parent(1, r1809Ref(h643RAGVR, r1809Opts))
	gv := h643RAGVR.Group + "%2F" + h643RAGVR.Version
	for name, path := range map[string]string{
		"canonical": r1809OptsCall(),
		"host-qualified, trailing slash, reordered, escaped apiVersion": "http://snowplow.example/call/?name=" + r1809Opts +
			"&namespace=" + h643NS + "&apiVersion=" + gv + "&resource=" + h643RAGVR.Resource,
		"unescaped apiVersion, resource last": "/call?apiVersion=" + h643RAGVR.Group + "/" + h643RAGVR.Version +
			"&namespace=" + h643NS + "&name=" + r1809Opts + "&resource=" + h643RAGVR.Resource,
	} {
		live := fetchObject(httptest.NewRequest("GET", path, nil).WithContext(mctx))
		if live.Err != nil || live.Unstructured == nil {
			t.Fatalf("%s: the live fetch failed: %+v", name, live.Err)
		}
		liveKey, _, liveIn := dispatchCacheLookupKey(mctx, "restactions",
			live.GVR.Group, live.GVR.Version, live.GVR.Resource,
			live.Unstructured.GetNamespace(), live.Unstructured.GetName(), -1, -1, nil)
		if liveKey == "" || liveIn == nil || liveIn.BindingUID == "" {
			t.Fatalf("%s: precondition: the member must derive a cacheable live key", name)
		}

		h := r1809Reach(t, parent, path, live)
		got := h.restActionChildren()
		if len(got) != 1 {
			t.Fatalf("%s: recorded %d RESTAction children, want 1", name, len(got))
		}
		ref := got[0].ref
		refGV, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil {
			t.Fatalf("%s: recorded apiVersion %q does not parse: %v", name, ref.APIVersion, err)
		}
		seedKey, _, _ := dispatchCacheLookupKey(mctx, "restactions",
			refGV.Group, refGV.Version, ref.Resource, ref.Namespace, ref.Name, -1, -1, nil)
		if seedKey != liveKey {
			t.Fatalf("%s: the seeded key differs from the live /call key\nseed: %s\nlive: %s\nref:  %+v", name, seedKey, liveKey, ref)
		}
	}
}

// TestIssue1809_RESTActionChild_LeavesTheSeedWhenNoLiveParentNamesIt — review
// fix 2: a harvested RESTAction child is re-checked against the live widgets
// that reached it, as #859 re-reads an apiRef. One an edit dropped from every
// resourcesRefs (or whose parents are gone) is no longer a seed unit.
func TestIssue1809_RESTActionChild_LeavesTheSeedWhenNoLiveParentNamesIt(t *testing.T) {
	named := r1809Seeded
	sighted := r1809Parent(1, r1809Ref(h643RAGVR, r1809Opts))
	h := r1809Reach(t, sighted, r1809OptsCall(), r1809Fetched())
	h.harvestNavWidget(sighted, h643WidgetGVR, unpaginatedPrewarm)

	deleteVerb := r1809Ref(h643RAGVR, r1809Opts)
	deleteVerb["verb"] = "DELETE"
	for _, c := range []struct {
		name string
		live *unstructured.Unstructured // nil: the parent is gone
		want bool
	}{
		{"unchanged parent", sighted, true},
		// The sighted spec is what emitted it (a template-emitted ref included).
		{"unchanged generation, no static ref", r1809Parent(1), true},
		{"edited, still names it statically", r1809Parent(2, r1809Ref(h643WidgetGVR, r1809Child), r1809Ref(h643RAGVR, r1809Opts)), true},
		{"edited, ref dropped", r1809Parent(3, r1809Ref(h643WidgetGVR, r1809Child)), false},
		{"edited, only a mutating ref names it", r1809Parent(4, deleteVerb), false},
		{"edited, a same-named widget ref", r1809Parent(5, r1809Ref(h643WidgetGVR, r1809Opts)), false},
		{"parent gone", nil, false},
	} {
		read := func(navWidgetEntry) (*unstructured.Unstructured, bool) { return c.live, c.live != nil }
		if got := named(liveRestActionRefsWalk(h, read, nil)); got != c.want {
			t.Fatalf("%s: seeded=%v, want %v", c.name, got, c.want)
		}
	}

	// End to end on the engine: after the boot walk the child is a harvested
	// RESTAction unit; an edit that drops it from the root's resourcesRefs takes
	// it out of the harvested domain (the rbac-shift reseed and the learned plan)
	// with no re-walk. The proactive seed may still reach it, as a non-harvested
	// unit, exactly like any RBAC-reachable RESTAction.
	env := r1809Setup(t)
	env.pass(prewarmScope{kind: scopeKindBoot})
	harvestedRA := func() bool {
		for _, u := range enumerateResident(context.Background(), env.deps, true) {
			if !u.isWidget && u.ra.Namespace == h643NS && u.ra.Name == r1809Opts && u.harvested {
				return true
			}
		}
		return false
	}
	if !harvestedRA() {
		t.Fatal("precondition: after the boot walk the RESTAction child must be a harvested unit")
	}
	t.Cleanup(func() { r1809ForgetLive(h643WidgetGVR, h643NS, r1809Root) })
	edited := r1809Parent(7, r1809Ref(h643WidgetGVR, r1809Child))
	putLive(h643WidgetGVR, edited)
	if harvestedRA() {
		t.Fatal("#1809 review fix 2: the edit dropped the RESTAction from the root's resourcesRefs, but it is still a harvested seed unit")
	}
	putLive(h643WidgetGVR, r1809Parent(8, r1809Ref(h643RAGVR, r1809Opts)))
	if !harvestedRA() {
		t.Fatal("an edit that names the RESTAction again must bring it back")
	}
}

// TestIssue1809_WalkVisitedKey_FoldsTheAddressedCell — review fix 3, unit: the
// visited key tells apart the cells a `/call` URL can address on one object and
// agrees across spellings of one cell.
func TestIssue1809_WalkVisitedKey_FoldsTheAddressedCell(t *testing.T) {
	ctx := context.Background()
	key := func(path string) string {
		ref, ok := objects.ParseCallPathToObjectRef(path)
		if !ok {
			t.Fatalf("not a /call path: %s", path)
		}
		return walkVisitedKey(ctx, ref, path)
	}
	plain := key(r1809OptsCall())
	if pg := key(r1809OptsCall() + "&page=1&perPage=5"); pg == plain {
		t.Fatal("a paginated ref and a plain ref to one object share a visited key")
	}
	if ex := key(r1809OptsCall() + "&extras=" + url.QueryEscape(`{"k":"v"}`)); ex == plain {
		t.Fatal("a ref with request extras and a plain ref to one object share a visited key")
	}
	if a, b := key(r1809OptsCall()+"&perPage=5"), key(r1809OptsCall()+"&page=1&perPage=5"); a != b {
		t.Fatalf("two spellings of one window differ:\n%s\n%s", a, b)
	}
	if other := key("http://snowplow.example/call/?name=" + r1809Opts + "&namespace=" + h643NS +
		"&apiVersion=" + h643RAGVR.Group + "%2F" + h643RAGVR.Version + "&resource=" + h643RAGVR.Resource); other != plain {
		t.Fatalf("two spellings of one plain URL differ:\n%s\n%s", other, plain)
	}
	// review fix 4 — the drain's planned-unit count decides on the same GVR.
	if ref, _ := objects.ParseCallPathToObjectRef(r1809OptsCall()); !isRESTActionRef(ref) {
		t.Fatal("isRESTActionRef: the RESTAction child is not recognised")
	}
	if isRESTActionRef(templatesv1.ObjectReference{APIVersion: h643WidgetGVR.Group + "/" + h643WidgetGVR.Version, Resource: h643WidgetGVR.Resource}) {
		t.Fatal("isRESTActionRef: a widget ref is taken for a RESTAction")
	}
}

// TestIssue1809_PaginatedRefFirst_DoesNotMaskAPlainRef — review fix 3, end to
// end: the root names the RESTAction twice, a paginated ref first. The
// paginated one is not seeded (it addresses another cell), and the plain one
// is still harvested. On the previous head the visited key held only the
// object, so the paginated ref masked the plain one and the child was never a
// seed unit.
func TestIssue1809_PaginatedRefFirst_DoesNotMaskAPlainRef(t *testing.T) {
	paginated := r1809Ref(h643RAGVR, r1809Opts)
	paginated["id"] = "ref-paginated"
	paginated["slice"] = map[string]any{"page": int64(1), "perPage": int64(5)}
	env := r1809SetupRefs(t, paginated, r1809Ref(h643RAGVR, r1809Opts), r1809Ref(h643WidgetGVR, r1809Child))
	logs := captureDefaultSlogForTest(t, -8)

	env.pass(prewarmScope{kind: scopeKindBoot})

	if got := b2WalkObs(r1809Root); got != 1 {
		t.Fatalf("precondition: the boot walk did not resolve the root (observations=%d)", got)
	}
	if l := r1809Lines(logs, "phase1.walk.restaction_child_not_seeded", r1809Opts); len(l) != 1 || !strings.Contains(l[0], `"reason":"paginated"`) {
		t.Fatalf("precondition: the paginated ref must be reached first and not seeded; lines:\n%s", strings.Join(l, "\n"))
	}
	harvested := false
	for _, s := range env.deps.navHarv.restActionChildren() {
		if s.ref.Namespace == h643NS && s.ref.Name == r1809Opts {
			harvested = true
		}
	}
	if !harvested {
		t.Fatal("#1809 review fix 3: the paginated ref masked the plain ref; the RESTAction child was not harvested")
	}
}

// TestIssue1809_RESTActionChild_ForgottenOnGone — a GONE verdict for the
// RESTAction drops it from the seed set, through the harvester's one removal
// path; a verdict for a widget of the same name does not.
func TestIssue1809_RESTActionChild_ForgottenOnGone(t *testing.T) {
	parent := r1809Parent(1, r1809Ref(h643RAGVR, r1809Opts))
	h := r1809Reach(t, parent, r1809OptsCall(), r1809Fetched())
	h.harvestNavWidget(parent, h643WidgetGVR, unpaginatedPrewarm)
	read := func(navWidgetEntry) (*unstructured.Unstructured, bool) { return parent, true }
	if refs := liveRestActionRefsWalk(h, read, nil); !r1809Seeded(refs) {
		t.Fatalf("precondition: the RESTAction child must be seeded while its parent names it: %v", refs)
	}
	if got := h.forgetCoordinate(h643WidgetGVR, h643NS, r1809Opts); got != 0 || len(h.restActionChildren()) != 1 {
		t.Fatalf("a widget verdict dropped the RESTAction child (dropped=%d)", got)
	}
	if got := h.forgetCoordinate(h643RAGVR, h643NS, r1809Opts); got != 1 || len(h.restActionChildren()) != 0 {
		t.Fatalf("the RESTAction's GONE verdict did not drop it (dropped=%d, left=%v)", got, h.restActionChildren())
	}
	if refs := liveRestActionRefsWalk(h, read, nil); r1809Seeded(refs) {
		t.Fatalf("a forgotten RESTAction child is still seeded: %v", refs)
	}
}
