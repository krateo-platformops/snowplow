package dispatchers

// issue1817_absent_group_answer_test.go — #1817: a RESTAction stage whose path
// names a resource in an API group the apiserver does not serve.
//
// THE DEFECT. The stage dialled the absent resource, recorded the apiserver's
// 404 as a stage error, and the Put-gate declined the cell. Nothing remembered
// the answer, so every seed unit (widget × identity, RESTAction × identity) of
// every seed pass dialled it again, back to back.
//
// THE ARMS (all hermetic: a fake apiserver that answers like the real one, a
// discovery double, the real seed loop and the real stage dispatch):
//
//	S1  a cold seed, three passes: the passes complete, the first-nav latch
//	    fires in the first pass, the answer is stored, and the absent resource
//	    is dialled at most once for the one discovery state the run sees.
//	S2  the group appears with NO CRD event (an APIService-style appearance):
//	    the discovery observation alone dirty-marks the stored cells, and their
//	    re-resolve serves the resource.
//	S3  uncertainty is never absence: a discovery that cannot answer leaves
//	    every read dialled, as before.
//	C1  the customer path authorizes first: an allowed requester gets the 404
//	    with no dial; a denied one is sent to the apiserver, which answers.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const (
	u1817AuthnNS = "krateo-system"
	u1817RA      = "ra1817"
	u1817RBAC    = "rbac.authorization.k8s.io"
	// u1817NotServed is the body the apiserver answers for a path no API it
	// serves handles (genericapiserver's NotFound handler), verbatim.
	u1817NotServed = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",` +
		`"message":"the server could not find the requested resource","reason":"NotFound","details":{},"code":404}`
)

var u1817Agents = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

var u1817AgentsPath = "/apis/" + u1817Agents.Group + "/" + u1817Agents.Version + "/" + u1817Agents.Resource

// The cohorts: a, b, c may read the RESTAction, the panels and the agents; d
// may read the RESTAction and the panels only.
var (
	u1817A = ident681{user: "u1817-a", groups: []string{"g1817-a"}}
	u1817B = ident681{user: "u1817-b", groups: []string{"g1817-b"}}
	u1817C = ident681{user: "u1817-c", groups: []string{"g1817-c"}}
	u1817D = ident681{user: "u1817-d", groups: []string{"g1817-d"}}
)

// u1817Disco is the discovery double: ServerGroups and
// ServerResourcesForGroupVersion over the GVRs the arm registers, plus the
// agents group while served is true. fail makes every call error (S3).
type u1817Disco struct {
	served atomic.Bool
	fail   atomic.Bool
	calls  atomic.Int64
	mu     sync.Mutex
	byGV   map[string][]metav1.APIResource
}

func (d *u1817Disco) ServerGroups() (*metav1.APIGroupList, error) {
	d.calls.Add(1)
	if d.fail.Load() {
		return nil, fmt.Errorf("discovery unavailable")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	byGroup := map[string][]string{}
	for gv := range d.byGV {
		g, v := u1817SplitGV(gv)
		byGroup[g] = append(byGroup[g], v)
	}
	if d.served.Load() {
		byGroup[u1817Agents.Group] = append(byGroup[u1817Agents.Group], u1817Agents.Version)
	}
	out := &metav1.APIGroupList{}
	for g, vs := range byGroup {
		grp := metav1.APIGroup{Name: g}
		for _, v := range vs {
			grp.Versions = append(grp.Versions, metav1.GroupVersionForDiscovery{GroupVersion: u1817JoinGV(g, v), Version: v})
		}
		grp.PreferredVersion = grp.Versions[0]
		out.Groups = append(out.Groups, grp)
	}
	return out, nil
}

func (d *u1817Disco) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.calls.Add(1)
	if d.fail.Load() {
		return nil, fmt.Errorf("discovery unavailable")
	}
	if gv == u1817Agents.GroupVersion().String() {
		if !d.served.Load() {
			return nil, apierrors.NewNotFound(schema.GroupResource{}, "")
		}
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{{
			Name: u1817Agents.Resource, Namespaced: true, Kind: "Agent",
			Verbs: metav1.Verbs{"get", "list", "watch"}}}}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	res, ok := d.byGV[gv]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{}, "")
	}
	return &metav1.APIResourceList{GroupVersion: gv, APIResources: append([]metav1.APIResource(nil), res...)}, nil
}

func u1817JoinGV(g, v string) string {
	if g == "" {
		return v
	}
	return g + "/" + v
}

func u1817SplitGV(gv string) (string, string) {
	if i := strings.LastIndex(gv, "/"); i >= 0 {
		return gv[:i], gv[i+1:]
	}
	return "", gv
}

type u1817Env struct {
	rw     *cache.ResourceWatcher
	disco  *u1817Disco
	srv    *httptest.Server
	served atomic.Bool  // the apiserver serves the agents resource
	dials  atomic.Int64 // dials of the agents path, any credential
	ra     *unstructured.Unstructured
	saEP   endpoints.Endpoint
	saRC   *rest.Config
}

func u1817Setup(t *testing.T) *u1817Env {
	t.Helper()
	s425Env(t)
	engineLatchTestMu.Lock()
	t.Cleanup(engineLatchTestMu.Unlock)
	zeroCustomerInFlight()
	resetFirstNavLatchForTest()
	t.Cleanup(resetFirstNavLatchForTest)
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	cache.ResetBindingsByGVRIndexForTest()
	t.Cleanup(cache.ResetBindingsByGVRIndexForTest)
	cache.ResetServedGroupsMemoForTest()
	t.Cleanup(cache.ResetServedGroupsMemoForTest)

	e := &u1817Env{disco: &u1817Disco{byGV: map[string][]metav1.APIResource{}}}
	cr := func(name string, rules ...rbacv1.PolicyRule) *rbacv1.ClusterRole {
		return &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}
	}
	crb := func(name, role, group string) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
			Subjects: []rbacv1.Subject{{Kind: "Group", APIGroup: u1817RBAC, Name: group}},
			RoleRef:  rbacv1.RoleRef{APIGroup: u1817RBAC, Kind: "ClusterRole", Name: role}}
	}
	read := []string{"get", "list"}
	ui := rbacv1.PolicyRule{APIGroups: []string{h1RAGVR.Group, h1WidgetGVR.Group},
		Resources: []string{h1RAGVR.Resource, h1WidgetGVR.Resource}, Verbs: read}
	agents := rbacv1.PolicyRule{APIGroups: []string{u1817Agents.Group}, Resources: []string{u1817Agents.Resource}, Verbs: read}
	objs := []runtime.Object{
		cr("r1817-reader", ui, agents),
		cr("r1817-ui", ui),
		crb("c1817-a", "r1817-reader", "g1817-a"),
		crb("c1817-b", "r1817-reader", "g1817-b"),
		crb("c1817-c", "r1817-reader", "g1817-c"),
		crb("c1817-d", "r1817-ui", "g1817-d"),
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": u1817Agents.GroupVersion().String(), "kind": "Agent",
			"metadata": map[string]any{"namespace": "agents", "name": "helper"}}},
	}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		h1RAGVR: "RESTActionList", h1WidgetGVR: "PanelList",
		c681CRBGVR: "ClusterRoleBindingList", c681CRGVR: "ClusterRoleList",
		c681RBGVR: "RoleBindingList", c681RGVR: "RoleList", c681CMs: "ConfigMapList",
		u1817Agents: "AgentList",
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, objs...)
	wctx, wcancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(wctx, dyn)
	if err != nil {
		wcancel()
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	// Discovery describes every registered GVR, so wiring it moves no
	// servability (conjunct 4 confirms them all), and never the agents group.
	for _, gvr := range append(rw.RegisteredGVRs(), h1RAGVR, h1WidgetGVR) {
		gv := gvr.GroupVersion().String()
		e.disco.byGV[gv] = append(e.disco.byGV[gv], metav1.APIResource{Name: gvr.Resource, Namespaced: true,
			Verbs: metav1.Verbs{"get", "list", "watch"}})
	}
	rw.SetDiscoveryClient(e.disco)
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SeedBindingsIndexFromSnapshotForTest([]schema.GroupVersionResource{h1RAGVR, h1WidgetGVR})
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)
	prev := cache.Global()
	cache.SetGlobal(rw)
	e.rw = rw
	t.Cleanup(func() {
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})

	// The apiserver: the snowplow SA token reads everything; a user token is
	// authorized against the published RBAC first, as the apiserver does
	// before it routes the request — a deny is a 403 even for a path nothing
	// serves. A path no API serves answers the genericapiserver 404 verbatim.
	saTok := s425SAToken()
	users := map[string]ident681{}
	for _, i := range []ident681{u1817A, u1817B, u1817C, u1817D} {
		users[i.token()] = i
	}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		isAgents := r.URL.Path == u1817AgentsPath
		if isAgents {
			e.dials.Add(1)
		}
		if tok != saTok {
			id, ok := users[tok]
			if !ok {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			gvr, ns, name, pok := cache.ParseAPIServerPathToDep(r.URL.Path)
			verb := "get"
			if name == "" {
				verb = "list"
			}
			allowed := false
			if pok {
				allowed, _, _ = rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{
					Username: id.user, Groups: append([]string{"system:authenticated"}, id.groups...), Verb: verb,
					Group: gvr.Group, Resource: gvr.Resource, Namespace: ns, Name: name})
			}
			if !allowed {
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
					`"message":"%s is forbidden","reason":"Forbidden","details":{"group":%q,"kind":%q},"code":403}`,
					gvr.Resource, gvr.Group, gvr.Resource)
				return
			}
		}
		if isAgents && e.served.Load() {
			_, _ = fmt.Fprintf(w, `{"apiVersion":"%s","kind":"AgentList","metadata":{"resourceVersion":"7"},"items":[`+
				`{"apiVersion":"%s","kind":"Agent","metadata":{"namespace":"agents","name":"helper"}}]}`,
				u1817Agents.GroupVersion(), u1817Agents.GroupVersion())
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, u1817NotServed)
	}))
	t.Cleanup(e.srv.Close)
	e.saEP = endpoints.Endpoint{ServerURL: e.srv.URL, Token: saTok}
	e.saRC = &rest.Config{Host: e.srv.URL, BearerToken: saTok}

	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	secrets := map[string]*corev1.Secret{}
	for _, i := range []ident681{u1817A, u1817B, u1817C, u1817D} {
		n := kubeutil.MakeDNS1123Compatible(i.user) + "-clientconfig"
		secrets[n] = &corev1.Secret{ObjectMeta: authnMeta(u1817AuthnNS, n, i.user),
			Data: map[string][]byte{"server-url": []byte(e.srv.URL), "token": []byte(i.token())}}
	}
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: secrets})
	cache.ForceSecretsCacheReadyForTest(u1817AuthnNS)
	t.Cleanup(func() {
		cache.ResetSecretsSnapshotForTest()
		cache.ResetSecretsInformerForTest()
	})

	// One stage on the agents; the RESTAction's own jq says what an absent
	// stage means (no items: zero).
	e.ra = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": u1817RA, "namespace": h1NS},
		"spec": map[string]any{
			"api": []any{map[string]any{"name": "agents", "path": u1817AgentsPath,
				"continueOnError": true, "errorKey": "agentsErr"}},
			"filter": `{agents: ((.agents.items // []) | length), agentsErr: .agentsErr}`,
		},
	}}
	return e
}

// typedRA is the RESTAction as the resolver takes it.
func (e *u1817Env) typedRA(t *testing.T) *templatesv1.RESTAction {
	t.Helper()
	var ra templatesv1.RESTAction
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(e.ra.DeepCopy().Object, &ra); err != nil {
		t.Fatalf("RESTAction: %v", err)
	}
	return &ra
}

// seams installs the seed's resolver edges: the RESTAction fetch, its target
// GVR, the per-binding targets (cohorts a, b, c on every GVR) and a widget
// resolve that resolves the widget's apiRef RESTAction through the real stage
// path (restactions.Resolve) and fails as the apiRef resolve fails.
func (e *u1817Env) seams(t *testing.T) {
	t.Helper()
	origW, origGet, origTGVR, origEnum := widgetsResolveFn, seedObjectsGetFn, restActionTargetGVRFn, enumeratePrewarmTargetsForGVRFn
	t.Cleanup(func() {
		widgetsResolveFn, seedObjectsGetFn, restActionTargetGVRFn, enumeratePrewarmTargetsForGVRFn = origW, origGet, origTGVR, origEnum
	})
	seedObjectsGetFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}
	restActionTargetGVRFn = func(context.Context, templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
		return h1RAGVR, raTargetFound
	}
	enumeratePrewarmTargetsForGVRFn = func(gvr schema.GroupVersionResource, verb string) []cache.PrewarmTarget {
		var out []cache.PrewarmTarget
		for _, id := range []ident681{u1817A, u1817B, u1817C} {
			out = append(out, cache.PrewarmTarget{BindingUID: "uid-c1817-" + id.user[len(id.user)-1:],
				Subject: cache.SubjectIdentity{Groups: id.groups}, GVR: gvr, Verb: verb, CollapsedBindings: 1})
		}
		return out
	}
	widgetsResolveFn = func(ctx context.Context, opts widgets.ResolveOptions) (*widgets.Widget, error) {
		ra, err := restactions.Resolve(ctx, restactions.ResolveOptions{In: e.typedRA(t), SArc: opts.RC, AuthnNS: opts.AuthnNS})
		if err != nil {
			return nil, err
		}
		var data any
		if ra.Status != nil {
			_ = json.Unmarshal(ra.Status.Raw, &data)
		}
		w := opts.In.DeepCopy()
		w.Object["status"] = map[string]any{"widgetData": data}
		return w, nil
	}
}

func (e *u1817Env) widgetEntries() []navWidgetEntry {
	var out []navWidgetEntry
	for _, n := range []string{"w1817-1", "w1817-2"} {
		w := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
			"kind":       "Panel",
			"metadata":   map[string]any{"name": n, "namespace": h1NS},
			"spec":       map[string]any{"apiRef": map[string]any{"name": u1817RA, "namespace": h1NS}},
		}}
		out = append(out, liveEntry(w, h1WidgetGVR, unpaginatedPrewarm))
	}
	return out
}

func (e *u1817Env) refs() []templatesv1.ObjectReference {
	return []templatesv1.ObjectReference{{Reference: templatesv1.Reference{Name: u1817RA, Namespace: h1NS},
		APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}}
}

// pass runs one seed pass and returns the seed Puts it made.
func (e *u1817Env) pass(t *testing.T, mode seedScopeMode) uint64 {
	t.Helper()
	p0 := pipBindingSetSeedResolvesTotal.Load()
	ctx, cancel := context.WithTimeout(withPhase1SAContext(context.Background(), e.saEP, e.saRC), 30*time.Second)
	defer cancel()
	start := time.Now()
	if err := seedScopeYielding(ctx, e.refs(), e.widgetEntries(), e.saEP, e.saRC, u1817AuthnNS, mode); err != nil {
		t.Fatalf("seed pass (%s): %v", mode, err)
	}
	if el := time.Since(start); el > 10*time.Second {
		t.Fatalf("seed pass (%s) took %s: it waited on something", mode, el)
	}
	return pipBindingSetSeedResolvesTotal.Load() - p0
}

func (e *u1817Env) raKey(t *testing.T, id ident681) string {
	t.Helper()
	k, h, in := dispatchCacheLookupKey(id.ctx(), "restactions",
		h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, u1817RA, -1, -1, nil)
	if h == nil || in == nil || in.BindingUID == "" {
		t.Fatalf("PRE: %s must derive a live key (in=%v)", id.user, in)
	}
	return k
}

func (e *u1817Env) raCell(t *testing.T, id ident681) (string, bool) {
	t.Helper()
	got, ok := cache.ResolvedCache().GetNoTouch(e.raKey(t, id))
	if !ok {
		return "", false
	}
	return string(got.RawJSON), true
}

// S1 — a cold seed against a cluster that does not serve the group.
func TestIssue1817_S1_ColdSeed_AbsentGroupIsAFinalAnswer(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	latch := armFirstNavLatchForSeed(ctx)
	fail0 := pipSeedOperationalFailTotal.Load()

	puts := []uint64{e.pass(t, seedModeBoot), e.pass(t, seedModeBoot), e.pass(t, seedModeBoot)}

	if !latch.fired() {
		t.Fatal("the first-nav latch did not fire: readiness would wait for the backstop")
	}
	if got := pipSeedOperationalFailTotal.Load() - fail0; got != 0 {
		t.Fatalf("%d operational seed failures: the absent stage was not an answer the RESTAction's jq could read", got)
	}
	// One discovery state (the group is absent throughout): at most one dial.
	t.Logf("absent-resource dials over 3 passes: %d; seed Puts per pass: %v", e.dials.Load(), puts)
	if d := e.dials.Load(); d > 1 {
		t.Fatalf("RED: the absent resource was dialled %d times over 3 passes × 3 cohorts × (2 widgets + 1 RESTAction); "+
			"want at most 1 for the one discovery state", d)
	}
	if puts[0] == 0 {
		t.Fatal("RED: the first pass stored nothing: the absent-group answer was declined as a stage error")
	}
	if puts[1] != 0 || puts[2] != 0 {
		t.Fatalf("passes 2 and 3 re-Put %d/%d units: the stored answer was not fresh-skipped", puts[1], puts[2])
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		body, ok := e.raCell(t, id)
		if !ok {
			t.Fatalf("RED: no RESTAction cell for %s", id.user)
		}
		if !strings.Contains(body, `"agents":0`) {
			t.Fatalf("cell for %s: %s, want the jq's answer for an absent stage (agents 0)", id.user, body)
		}
	}
}

// S2 — the group appears with no CRD event: the discovery observation (the
// existing discovery refresh) alone re-resolves the stored cells.
func TestIssue1817_S2_GroupAppearsWithoutCRDEvent_ReResolves(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	keys := map[string]ident681{}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if _, ok := e.raCell(t, id); !ok {
			t.Fatalf("RED: PRE: no stored RESTAction cell for %s", id.user)
		}
		keys[e.raKey(t, id)] = id
	}
	marks := n1080CaptureMarks(t)

	// The apiserver starts serving the group: no CRD object, no CRD event.
	e.served.Store(true)
	e.disco.served.Store(true)
	e.rw.RefreshDiscovery(context.Background())

	for k, id := range keys {
		if !marks.has(k) {
			t.Fatalf("RED: the cell for %s was not dirty-marked when the group became served: it keeps its 404", id.user)
		}
	}
	// Its re-resolve (the dirty-mark's consumer; driven here as the
	// gvr-discovered pass, which re-resolves without the fresh-skip) serves the
	// resource.
	d0 := e.dials.Load()
	e.pass(t, seedModeGVRDiscovered)
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		body, _ := e.raCell(t, id)
		if !strings.Contains(body, `"agents":1`) {
			t.Fatalf("after the group appeared, the cell for %s is %s; want agents 1 (dials since: %d)",
				id.user, body, e.dials.Load()-d0)
		}
	}
}

// S3 — a discovery that cannot answer is not "absent": every read is dialled.
func TestIssue1817_S3_DiscoveryUncertain_StillDials(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	e.disco.fail.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	if e.dials.Load() == 0 {
		t.Fatal("an undecided discovery answered the read: uncertainty became absence")
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if _, ok := e.raCell(t, id); ok {
			t.Fatalf("the dialled 404 for %s under an undecided discovery was stored", id.user)
		}
	}
}

// C1 — the customer path authorizes first (#1668 shape): allowed → the 404,
// no dial; denied → the apiserver dial, which answers 403.
func TestIssue1817_C1_CustomerPath_AuthorizeFirst(t *testing.T) {
	e := u1817Setup(t)
	call := func(id ident681) (string, int64) {
		restore := setFetchObjectForTest(func(*http.Request) objects.Result {
			return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
		})
		defer restore()
		d0 := e.dials.Load()
		h := &restActionHandler{authnNS: u1817AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}
		rec := httptest.NewRecorder()
		ctx := xcontext.BuildContext(context.Background(),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}))
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
		if rec.Code != http.StatusOK {
			t.Fatalf("/call for %s: status %d body=%s", id.user, rec.Code, rec.Body.String())
		}
		return rec.Body.String(), e.dials.Load() - d0
	}

	body, d := call(u1817A)
	if d != 0 {
		t.Fatalf("RED: the allowed requester's read of an unserved resource was dialled %d times; want the 404 with no dial", d)
	}
	if !strings.Contains(body, `"agents":0`) || !strings.Contains(body, "the server could not find the requested resource") {
		t.Fatalf("allowed requester: %s, want the apiserver's 404 under errorKey and agents 0", body)
	}

	body, d = call(u1817D)
	if d != 1 {
		t.Fatalf("the denied requester's read was dialled %d times; want 1 (the apiserver answers a deny)", d)
	}
	if !strings.Contains(body, "Forbidden") {
		t.Fatalf("denied requester: %s, want the apiserver's 403", body)
	}
}
