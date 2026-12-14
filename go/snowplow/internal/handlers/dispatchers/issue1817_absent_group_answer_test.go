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
//
// Review round 1 (#1819 at d3a8cb7c):
//
//	B2  the seed of a cohort the apiserver would deny stores the deny, never
//	    the 404, and the cohort's read is the 403.
//	S1b a failed re-read of discovery after an earlier good list is not
//	    absence: the read is dialled and nothing is stored.
//	C2  a denied requester leaves no "not served" entry behind.
//	C3  the requester is authorized on the apiserver's own request
//	    attributes: a subresource as resource/subresource, ?watch=true as watch.
//	C4  a stage whose endpointRef names another endpoint is sent there.
//	S4  a group served at another version: the path's version is not served,
//	    which is the same final 404, re-resolved when the version appears.
//
// Review round 2 (#1819 at 20e6bfb1):
//
//	SF1 a version aggregated discovery reports Stale (its backend is down)
//	    is not absence: the read is dialled (503) and nothing is stored.
//	N3  an identity-free answer (the snowplow ServiceAccount's own read) feeds
//	    an identity-free cell, which never stores a stage error: it registers
//	    no entry.

//
// Review round 3 (#1819 at 03459289):
//
//	SF-A a CRD the bridge has seen, before the apiserver lists its group: a
//	     stage on a version its spec serves is dialled and nothing is stored.
//
// Review round 4 (#1819 at 1f55179a):
//
//	SF-1 404s stored before the CRD existed: the CRD's ADD (not served yet)
//	     and then the status UPDATE that makes the apiserver serve it. That
//	     UPDATE alone marks the stored cells within 1 s (no discovery
//	     refresh), and their re-resolve serves the resource.
//	N-1  a CRD the apiserver never serves (names not accepted, never
//	     Established): seed passes answer the 404 from the list, with no
//	     dial.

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
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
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
	u1817NotServedMsg = "the server could not find the requested resource"
)

var u1817Agents = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

var u1817AgentsPath = "/apis/" + u1817Agents.Group + "/" + u1817Agents.Version + "/" + u1817Agents.Resource

// The cohorts: a, b, c may read the RESTAction, the panels and the agents; d
// and e may read the RESTAction and the panels only.
var (
	u1817A = ident681{user: "u1817-a", groups: []string{"g1817-a"}}
	u1817B = ident681{user: "u1817-b", groups: []string{"g1817-b"}}
	u1817C = ident681{user: "u1817-c", groups: []string{"g1817-c"}}
	u1817D = ident681{user: "u1817-d", groups: []string{"g1817-d"}}
	u1817E = ident681{user: "u1817-e", groups: []string{"g1817-e"}}
)

var u1817Users = []ident681{u1817A, u1817B, u1817C, u1817D, u1817E}

// u1817Disco is the discovery double: ServerGroups and
// ServerResourcesForGroupVersion over the GVRs the arm registers, plus the
// agents group while served is true (and at v1 while otherVersion is true).
// fail makes every call error (S3). stale models aggregated discovery with
// the agents version's backend down (#1819 review SF1): as client-go v0.36.5
// does, the Stale version is left out of the group's versions (the group is
// listed at v1 only) and reported only in GroupsAndMaybeResources' failed set.
type u1817Disco struct {
	served       atomic.Bool
	otherVersion atomic.Bool
	stale        atomic.Bool
	fail         atomic.Bool
	calls        atomic.Int64
	mu           sync.Mutex
	byGV         map[string][]metav1.APIResource
}

func (d *u1817Disco) ServerGroups() (*metav1.APIGroupList, error) {
	l, _, err := d.read()
	return l, err
}

func (d *u1817Disco) GroupsAndMaybeResources() (*metav1.APIGroupList, map[schema.GroupVersion]*metav1.APIResourceList, map[schema.GroupVersion]error, error) {
	l, failed, err := d.read()
	if err != nil {
		return nil, nil, nil, err
	}
	// Aggregated discovery: a resource map (empty here: no caller reads it).
	return l, map[schema.GroupVersion]*metav1.APIResourceList{}, failed, nil
}

func (d *u1817Disco) read() (*metav1.APIGroupList, map[schema.GroupVersion]error, error) {
	d.calls.Add(1)
	if d.fail.Load() {
		return nil, nil, fmt.Errorf("discovery unavailable")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	byGroup := map[string][]string{}
	for gv := range d.byGV {
		g, v := u1817SplitGV(gv)
		byGroup[g] = append(byGroup[g], v)
	}
	failed := map[schema.GroupVersion]error{}
	switch {
	case d.stale.Load():
		failed[u1817Agents.GroupVersion()] = discovery.StaleGroupVersionError{}
	case d.served.Load():
		byGroup[u1817Agents.Group] = append(byGroup[u1817Agents.Group], u1817Agents.Version)
	}
	if d.otherVersion.Load() || d.stale.Load() {
		byGroup[u1817Agents.Group] = append(byGroup[u1817Agents.Group], "v1")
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
	return out, failed, nil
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
	rw      *cache.ResourceWatcher
	disco   *u1817Disco
	srv     *httptest.Server
	served  atomic.Bool  // the apiserver serves the agents resource
	dials   atomic.Int64 // dials of any path in the agents group, any credential
	ra      *unstructured.Unstructured
	saEP    endpoints.Endpoint
	saRC    *rest.Config
	secrets map[string]*corev1.Secret
	cohorts []ident681 // the seed's cohorts (seams)
	// unavailable: the agents version's backend is down — the apiserver
	// answers an authorized read of it 503 (#1819 review SF1)
	unavailable atomic.Bool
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
		crb("c1817-e", "r1817-ui", "g1817-e"),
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
	// serves. The request attributes are the apiserver's own
	// (RequestInfoFactory, through audit.KubernetesObject): a subresource is
	// authorized as resource/subresource, ?watch=true as watch. A path no API
	// serves answers the genericapiserver 404 verbatim.
	saTok := s425SAToken()
	users := map[string]ident681{}
	for _, i := range u1817Users {
		users[i.token()] = i
	}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		isAgents := r.URL.Path == u1817AgentsPath
		if strings.HasPrefix(r.URL.Path, "/apis/"+u1817Agents.Group+"/") {
			e.dials.Add(1)
		}
		if tok != saTok {
			id, ok := users[tok]
			if !ok {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			info, iok := audit.KubernetesObject(r.Method, r.URL.RequestURI())
			allowed := false
			if iok {
				res := info.Resource
				if info.Subresource != "" {
					res += "/" + info.Subresource
				}
				allowed, _, _ = rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{
					Username: id.user, Groups: append([]string{"system:authenticated"}, id.groups...), Verb: info.Verb,
					Group: info.APIGroup, Resource: res, Namespace: info.Namespace, Name: info.Name})
			}
			if !allowed {
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
					`"message":"%s is forbidden","reason":"Forbidden","details":{"group":%q,"kind":%q},"code":403}`,
					info.Resource, info.APIGroup, info.Resource)
				return
			}
		}
		if strings.HasPrefix(r.URL.Path, "/apis/"+u1817Agents.Group+"/"+u1817Agents.Version+"/") && e.unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
				`"message":"the server is currently unable to handle the request","reason":"ServiceUnavailable","details":{},"code":503}`)
			return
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
	e.secrets = map[string]*corev1.Secret{}
	for _, i := range u1817Users {
		n := kubeutil.MakeDNS1123Compatible(i.user) + "-clientconfig"
		e.secrets[n] = &corev1.Secret{ObjectMeta: authnMeta(u1817AuthnNS, n, i.user),
			Data: map[string][]byte{"server-url": []byte(e.srv.URL), "token": []byte(i.token())}}
	}
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: e.secrets})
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
			"api":    []any{u1817Stage(u1817AgentsPath)},
			"filter": `{agents: ((.agents.items // []) | length), agentsErr: .agentsErr}`,
		},
	}}

	// Discovery is read once at boot, as StartDiscoveryRefresher does.
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait
	return e
}

// u1817Stage is the RESTAction's one stage, reading path.
func u1817Stage(path string) map[string]any {
	return map[string]any{"name": "agents", "path": path, "continueOnError": true, "errorKey": "agentsErr"}
}

// setStage replaces the RESTAction's stage.
func (e *u1817Env) setStage(st map[string]any) {
	e.ra.Object["spec"].(map[string]any)["api"] = []any{st}
}

// addSecret publishes one more Secret in the authn namespace.
func (e *u1817Env) addSecret(name, serverURL, token string) {
	e.secrets[name] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: u1817AuthnNS},
		Data: map[string][]byte{"server-url": []byte(serverURL), "token": []byte(token)}}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: e.secrets})
}

// call is the customer path: the RESTAction handler's /call as id. It returns
// the body and the dials of the agents group it made.
func (e *u1817Env) call(t *testing.T, id ident681) (string, int64) {
	t.Helper()
	return e.callWith(t, id, func(ctx context.Context) context.Context { return ctx })
}

// callWith is call with the request's ctx passed through wrap.
func (e *u1817Env) callWith(t *testing.T, id ident681, wrap func(context.Context) context.Context) (string, int64) {
	t.Helper()
	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	})
	defer restore()
	d0 := e.dials.Load()
	h := &restActionHandler{authnNS: u1817AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}
	rec := httptest.NewRecorder()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}))
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(wrap(ctx)))
	if rec.Code != http.StatusOK {
		t.Fatalf("/call for %s: status %d body=%s", id.user, rec.Code, rec.Body.String())
	}
	return rec.Body.String(), e.dials.Load() - d0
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
// GVR, the per-binding targets (cohorts a, b, c on every GVR, or the cohorts
// given) and a widget resolve that resolves the widget's apiRef RESTAction
// through the real stage path (restactions.Resolve) and fails as the apiRef
// resolve fails.
func (e *u1817Env) seams(t *testing.T, cohorts ...ident681) {
	t.Helper()
	if len(cohorts) == 0 {
		cohorts = []ident681{u1817A, u1817B, u1817C}
	}
	e.cohorts = cohorts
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
		for _, id := range e.cohorts {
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
	// One discovery state (the group is absent throughout), read at boot
	// before the first pass: no dial at all.
	t.Logf("absent-resource dials over 3 passes: %d; seed Puts per pass: %v", e.dials.Load(), puts)
	if d := e.dials.Load(); d != 0 {
		t.Fatalf("RED: the absent resource was dialled %d times over 3 passes × 3 cohorts × (2 widgets + 1 RESTAction); "+
			"want 0: discovery was read at boot and answers every read", d)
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
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait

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
	// No discovery list was ever read: the boot read fails too.
	e.disco.fail.Store(true)
	cache.ResetServedGroupsMemoForTest()
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait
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
	body, d := e.call(t, u1817A)
	if d != 0 {
		t.Fatalf("RED: the allowed requester's read of an unserved resource was dialled %d times; want the 404 with no dial", d)
	}
	if !strings.Contains(body, `"agents":0`) || !strings.Contains(body, "the server could not find the requested resource") {
		t.Fatalf("allowed requester: %s, want the apiserver's 404 under errorKey and agents 0", body)
	}

	body, d = e.call(t, u1817D)
	if d != 1 {
		t.Fatalf("the denied requester's read was dialled %d times; want 1 (the apiserver answers a deny)", d)
	}
	if !strings.Contains(body, "Forbidden") {
		t.Fatalf("denied requester: %s, want the apiserver's 403", body)
	}
}

// u1817PrimeAbsent waits until a good discovery list that lacks the group has
// been read (the decision reads discovery itself when it has none).
func u1817PrimeAbsent(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cache.AnswerUnservedGroup(context.Background(), u1817Agents) {
		if time.Now().After(deadline) {
			t.Fatal("PRE: discovery never answered the group not served")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// B2 — the seed of a cohort with no grant on the agents group. The apiserver
// authorizes the request before it routes it, so that cohort's read is a 403,
// never the 404: the seed must store the deny (or nothing), and the cohort's
// read must be the 403. The allowed cohort still gets the 404 with no dial.
func TestIssue1817_B2_SeedOfADeniedCohort_StoresTheDenyNeverThe404(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t, u1817A, u1817E)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)

	if body, ok := e.raCell(t, u1817E); ok && strings.Contains(body, u1817NotServedMsg) {
		t.Fatalf("RED: the seed stored the apiserver's 404 for a cohort the apiserver answers 403: %s", body)
	}
	body, _ := e.call(t, u1817E)
	if strings.Contains(body, u1817NotServedMsg) || !strings.Contains(body, "Forbidden") {
		t.Fatalf("RED: the denied cohort's read: %s; want the 403, never the 404", body)
	}
	if body, ok := e.raCell(t, u1817A); !ok || !strings.Contains(body, `"agents":0`) {
		t.Fatalf("the allowed cohort's cell: %q (stored %v); want the 404's answer, agents 0", body, ok)
	}
	if d := e.dials.Load(); d != 0 {
		t.Fatalf("%d dials of the agents group; want 0 (an allowed answer and a deny need no dial)", d)
	}
}

// S1b — a re-read of discovery that fails after an earlier good list: the list
// is not fresh, so it is not absence. The read is dialled and nothing is
// stored.
func TestIssue1817_S1b_FailedReReadAfterAnEarlierGoodList_Dials(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	u1817PrimeAbsent(t)
	cache.InvalidateServedGroupsMemo() // the good list ages out
	e.disco.fail.Store(true)           // and its re-read fails
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	if e.dials.Load() == 0 {
		t.Fatal("RED: an aged discovery list whose re-read failed answered the read: staleness became absence")
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if body, ok := e.raCell(t, id); ok {
			t.Fatalf("RED: a 404 for %s was stored with no fresh discovery list: %s", id.user, body)
		}
	}
}

// C2 — a denied requester's read is dialled, and leaves no "not served" entry
// behind: an entry exists only for an answer that was recorded.
func TestIssue1817_C2_DeniedRequester_LeavesNoEntry(t *testing.T) {
	e := u1817Setup(t)
	if _, d := e.call(t, u1817D); d != 1 {
		t.Fatalf("the denied requester's read was dialled %d times; want 1", d)
	}
	if n := cache.UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: a denied requester left %d \"not served\" entries; want 0 (no answer was recorded)", n)
	}
}

// C3 — the requester is authorized on the request the apiserver sees. u1817-a
// may get and list agents, but not get agents/status and not watch agents:
// the apiserver answers both 403, so both are dialled.
func TestIssue1817_C3_RequesterAuthorizedOnTheApiserversAttributes(t *testing.T) {
	for _, c := range []struct{ name, path string }{
		{"subresource", "/apis/" + u1817Agents.Group + "/" + u1817Agents.Version + "/namespaces/agents/agents/helper/status"},
		{"watch", u1817AgentsPath + "?watch=true"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := u1817Setup(t)
			e.setStage(u1817Stage(c.path))
			body, d := e.call(t, u1817A)
			if d != 1 {
				t.Fatalf("RED: %s was dialled %d times; want 1 — the apiserver denies it, so only its dial answers", c.path, d)
			}
			if !strings.Contains(body, "Forbidden") {
				t.Fatalf("%s: %s; want the apiserver's 403", c.path, body)
			}
		})
	}
}

// C4 — a stage whose endpointRef names another endpoint is not a read of this
// cluster: this cluster's discovery says nothing about it. It is sent to its
// own endpoint, which serves the resource.
func TestIssue1817_C4_EndpointRefStage_IsSentToItsEndpoint(t *testing.T) {
	e := u1817Setup(t)
	var remoteDials atomic.Int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteDials.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"apiVersion":"%s","kind":"AgentList","metadata":{},"items":[`+
			`{"apiVersion":"%s","kind":"Agent","metadata":{"namespace":"agents","name":"remote"}}]}`,
			u1817Agents.GroupVersion(), u1817Agents.GroupVersion())
	}))
	t.Cleanup(remote.Close)
	e.addSecret("remote1817-endpoint", remote.URL, "remote-token")
	st := u1817Stage(u1817AgentsPath)
	st["endpointRef"] = map[string]any{"name": "remote1817-endpoint", "namespace": u1817AuthnNS}
	e.setStage(st)

	body, d := e.call(t, u1817A)
	if n := remoteDials.Load(); n != 1 {
		t.Fatalf("RED: the endpointRef stage reached its endpoint %d times; want 1 (body %s)", n, body)
	}
	if !strings.Contains(body, `"agents":1`) {
		t.Fatalf("the endpointRef stage: %s; want its endpoint's list (agents 1)", body)
	}
	if d != 0 {
		t.Fatalf("the endpointRef stage dialled this cluster %d times", d)
	}
}

// S4 — the group is served, but only at another version: the apiserver serves
// nothing at the path's version and answers the same final 404. It is
// answered with no dial, and re-resolved when the path's version appears.
func TestIssue1817_S4_GroupServedAtAnotherVersion(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	cache.ResetServedGroupsMemoForTest()
	e.disco.otherVersion.Store(true)
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	if d := e.dials.Load(); d != 0 {
		t.Fatalf("RED: a path whose version the apiserver does not serve was dialled %d times; want 0", d)
	}
	keys := map[string]ident681{}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		body, ok := e.raCell(t, id)
		if !ok || !strings.Contains(body, `"agents":0`) {
			t.Fatalf("cell for %s: %q (stored %v); want agents 0", id.user, body, ok)
		}
		keys[e.raKey(t, id)] = id
	}
	marks := n1080CaptureMarks(t)
	e.served.Store(true)
	e.disco.served.Store(true)
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait
	for k, id := range keys {
		if !marks.has(k) {
			t.Fatalf("the cell for %s was not dirty-marked when the path's version became served", id.user)
		}
	}
	e.pass(t, seedModeGVRDiscovered)
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if body, _ := e.raCell(t, id); !strings.Contains(body, `"agents":1`) {
			t.Fatalf("after the version appeared, the cell for %s is %s; want agents 1", id.user, body)
		}
	}
}

// SF1 (round 2) — aggregated discovery reports the agents version Stale: its
// backend is down and the apiserver answers 503, not the not-served 404. The
// group is listed at another version only, which round 1 read as "this
// version is not served". The read must be dialled, and nothing stored.
func TestIssue1817_SF1_StaleVersion_DialsAndStoresNothing(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	cache.ResetServedGroupsMemoForTest()
	e.disco.stale.Store(true)
	e.unavailable.Store(true)
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest() // the observation starts its read and does not wait
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	if e.dials.Load() == 0 {
		t.Fatal("RED: a version discovery reports Stale was answered not served with no dial (the apiserver answers it 503)")
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if body, ok := e.raCell(t, id); ok {
			t.Fatalf("RED: a cell was stored for %s while the version's backend is down: %s", id.user, body)
		}
	}
}

// N3 (round 2) — the snowplow ServiceAccount's own read (an identity-free
// populate: the Phase-1 walk, the content prewarm, the refresher's
// identity-free class) is answered the 404 with no dial, but its cell is an
// identity-free class, which never stores a stage error (#681 DenialOnly):
// no entry is registered for it. The cohort seed's answer still is.
func TestIssue1817_N3_IdentityFreeAnswer_RegistersNoEntry(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	ctx := cache.WithL1KeyContext(withPhase1SAContext(context.Background(), e.saEP, e.saRC), "k1817-sa-walk")
	if _, err := restactions.Resolve(ctx, restactions.ResolveOptions{In: e.typedRA(t), SArc: e.saRC, AuthnNS: u1817AuthnNS}); err != nil {
		t.Fatalf("the ServiceAccount resolve: %v", err)
	}
	if d := e.dials.Load(); d != 0 {
		t.Fatalf("PRE: the ServiceAccount read was dialled %d times; want the 404 with no dial", d)
	}
	if n := cache.UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: the ServiceAccount's identity-free answer registered %d entries; want 0 (its cell never stores it)", n)
	}
	sctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(sctx)
	e.pass(t, seedModeBoot)
	if n := cache.UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("the cohort seed's stored answer: %d entries, want 1", n)
	}
}

// SF-A (round 3) — the CRD bridge delivers a CRD ADD for the agents before
// the apiserver lists the group: the discovery list still lacks it. A stage on
// a version the apiserver serves through the CRD (round 4: the CRD is
// Established) is not answered from that list: it is dialled (the apiserver
// answers it, 404 here) and nothing is stored, so no cell holds a 404 the
// apiserver is about to stop giving.
func TestIssue1817_SFA_CRDAddBeforeDiscoveryListsIt_DialsAndStoresNothing(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	t.Cleanup(cache.DeliverCRDAddForTest(u1817CRD("NamesAccepted", "Established")))
	u1817PrimeAbsentList(t)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	if e.dials.Load() == 0 {
		t.Fatal("RED: a version a known CRD serves was answered not served from a list that does not list its group yet")
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if body, ok := e.raCell(t, id); ok {
			t.Fatalf("RED: a cell was stored for %s for a CRD the apiserver is about to serve: %s", id.user, body)
		}
	}
}

// u1817PrimeAbsentList waits until a fresh discovery list that lacks the
// agents group has been published (whatever the decision makes of it).
func u1817PrimeAbsentList(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		cache.AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: "absent1817.example", Version: "v1", Resource: "things"})
		if cache.AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: "absent1817.example", Version: "v1", Resource: "things"}) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("PRE: discovery never published a fresh list")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// u1817CRD is the agents CRD, serving the agents version in its spec, with
// the status conditions named set True ("X=False" sets X False; none: a CRD
// the apiserver has not accepted yet).
func u1817CRD(conds ...string) *unstructured.Unstructured {
	crd := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": u1817Agents.Resource + "." + u1817Agents.Group},
		"spec": map[string]any{
			"group": u1817Agents.Group, "scope": "Namespaced",
			"names":    map[string]any{"plural": u1817Agents.Resource, "singular": "agent", "kind": "Agent", "listKind": "AgentList"},
			"versions": []any{map[string]any{"name": u1817Agents.Version, "served": true, "storage": true}},
		},
	}}
	if len(conds) > 0 {
		var cs []any
		for _, c := range conds {
			status := "True"
			if i := strings.Index(c, "="); i >= 0 {
				c, status = c[:i], c[i+1:]
			}
			cs = append(cs, map[string]any{"type": c, "status": status})
		}
		crd.Object["status"] = map[string]any{"conditions": cs}
	}
	return crd
}

// SF-1 (round 4) — the main #1817 case: a feature's CRD installed after its
// stage's 404 was stored. The CRD's ADD carries no status (the apiserver does
// not serve it yet); the status UPDATE that follows (NamesAccepted,
// Established) is when the apiserver starts serving it, and discovery may
// list the group later still (here: not at all). No discovery refresh runs
// (the refresher is never started here; its tick is 30 s). The UPDATE alone
// must mark every stored cell within 1 s, and their re-resolve serves the
// resource.
func TestIssue1817_SF1r4_CRDBecomesServed_StoredAnswersReResolve(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	e.pass(t, seedModeBoot)
	keys := map[string]ident681{}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		body, ok := e.raCell(t, id)
		if !ok || !strings.Contains(body, `"agents":0`) {
			t.Fatalf("PRE: the cell for %s must hold the absent stage's answer (got %q, stored %v)", id.user, body, ok)
		}
		keys[e.raKey(t, id)] = id
	}
	marks := n1080CaptureMarks(t)
	forget := cache.DeliverCRDAddForTest(u1817CRD())
	t.Cleanup(forget)
	for k, id := range keys {
		if marks.has(k) {
			t.Fatalf("PRE: the CRD ADD (not served yet) marked the cell for %s", id.user)
		}
	}
	e.served.Store(true) // the apiserver serves the CRD; discovery does not list it yet
	start := time.Now()
	cache.DeliverCRDUpdateForTest(u1817CRD("NamesAccepted", "Established"))
	for {
		all := true
		for k := range keys {
			all = all && marks.has(k)
		}
		if all {
			break
		}
		if time.Since(start) > time.Second {
			for k, id := range keys {
				if !marks.has(k) {
					t.Fatalf("RED: the CRD became served and the cell for %s was not marked within 1s: it keeps its 404 "+
						"until a discovery refresh", id.user)
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("cells marked %s after the status UPDATE", time.Since(start))
	e.pass(t, seedModeGVRDiscovered)
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		body, _ := e.raCell(t, id)
		if !strings.Contains(body, `"agents":1`) {
			t.Fatalf("after the CRD became served, the cell for %s is %s; want agents 1", id.user, body)
		}
	}
}

// N-1 (round 4) — a CRD the apiserver never serves (its names are not
// accepted, so it never becomes Established): the apiserver answers 404, the
// list says absent, and seed passes answer it with no dial.
func TestIssue1817_N1r4_CRDNeverServed_SeedPassesDoNotDial(t *testing.T) {
	e := u1817Setup(t)
	e.seams(t)
	t.Cleanup(cache.DeliverCRDAddForTest(u1817CRD("NamesAccepted=False")))
	u1817PrimeAbsentList(t)
	ctx, cancel := context.WithTimeout(context.Background(), pipGlobalTimeout)
	defer cancel()
	_ = armFirstNavLatchForSeed(ctx)
	for i := 0; i < 3; i++ {
		e.pass(t, seedModeBoot)
	}
	if d := e.dials.Load(); d != 0 {
		t.Fatalf("RED: a CRD the apiserver never serves was dialled %d times over 3 seed passes; want 0 (the list answers it)", d)
	}
	for _, id := range []ident681{u1817A, u1817B, u1817C} {
		if body, ok := e.raCell(t, id); !ok || !strings.Contains(body, `"agents":0`) {
			t.Fatalf("the cell for %s: %q (stored %v); want the absent stage's answer", id.user, body, ok)
		}
	}
}

// u1817GroupAppears makes the apiserver serve the agents group with no CRD
// event, and runs the discovery observation to completion (S2's signal).
func (e *u1817Env) u1817GroupAppears() {
	e.served.Store(true)
	e.disco.served.Store(true)
	e.rw.RefreshDiscovery(context.Background())
	cache.WaitServedGroupsReadsForTest()
}

// SF-1/SF-2 (round 6) — registration follows the CELL, not the dispatch
// identity. A /call whose ctx carries the content-resolve marker makes the
// dispatch predicate identity-free (rbac.ServesUnnarrowed), but the /call cell
// is a "restactions" cell: identity-bound, so the Put-gate admits the 404
// (DenialOnly) and stores it. That stored cell must be registered, and
// re-resolved when the group appears. (In production the marker does not reach
// this path; the arm pins the rule, whatever the dispatch ctx says.) Round 5
// registered nothing here and stored the cell: a 404 nothing re-resolves.
func TestIssue1817_SF1r6_IdentityFreeDispatch_StoredCellIsRegistered(t *testing.T) {
	e := u1817Setup(t)
	body, d := e.callWith(t, u1817A, cache.WithApistageContentResolve)
	if d != 0 || !strings.Contains(body, u1817NotServedMsg) {
		t.Fatalf("PRE: the read: %d dials, body %s; want the 404 with no dial", d, body)
	}
	if _, ok := e.raCell(t, u1817A); !ok {
		t.Fatal("PRE: the /call cell (identity-bound) was not stored")
	}
	if n := cache.UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("RED: the stored /call cell holding the 404 registered %d entries; want 1 (else nothing re-resolves it)", n)
	}
	marks := n1080CaptureMarks(t)
	e.u1817GroupAppears()
	if k := e.raKey(t, u1817A); !marks.has(k) {
		t.Fatal("RED: the group appeared and the stored /call cell was not dirty-marked: it keeps its 404")
	}
}

// SF-2 (round 6) — an SA-identity resolve (the Phase-1 ServiceAccount ctx:
// branch C serves it un-narrowed) on an L1 key. The cell's class alone decides:
//   - an identity-bound cell ("restactions"): the Put-gate admits the 404, the
//     gated write stores it and registers it, and the group's appearance
//     dirty-marks it;
//   - an identity-free cell (widgetContent): the Put-gate declines it, nothing is
//     stored and nothing is registered.
func TestIssue1817_SF2r6_SAIdentityResolve_RegisteredIffTheCellIsStored(t *testing.T) {
	for _, c := range []struct {
		class  string
		stored bool
	}{{"restactions", true}, {cache.CacheEntryClassWidgetContent, false}} {
		t.Run(c.class, func(t *testing.T) {
			e := u1817Setup(t)
			e.seams(t)
			key := "k1817-r6-" + c.class
			ctx := cache.WithL1KeyContext(withPhase1SAContext(context.Background(), e.saEP, e.saRC), key)
			ctx, g := cache.WithChildPutGateSinks(ctx)
			if _, err := restactions.Resolve(ctx, restactions.ResolveOptions{In: e.typedRA(t), SArc: e.saRC, AuthnNS: u1817AuthnNS}); err != nil {
				t.Fatalf("the ServiceAccount resolve: %v", err)
			}
			if d := e.dials.Load(); d != 0 {
				t.Fatalf("PRE: the ServiceAccount read was dialled %d times; want the 404 with no dial", d)
			}
			if n := cache.UnservedAnswersRegisteredForTest(); n != 0 {
				t.Fatalf("an answer was registered (%d) before any cell was stored", n)
			}
			v := cache.PutGateVerdict(g, c.class)
			stored := cache.ResolvedCache().PutResolved(v, key, &cache.ResolvedEntry{RawJSON: []byte(`{"agents":0}`)})
			if stored != c.stored {
				t.Fatalf("PRE: the %s cell stored=%v (verdict %+v); want %v", c.class, stored, v, c.stored)
			}
			want := 0
			if c.stored {
				want = 1
			}
			if n := cache.UnservedAnswersRegisteredForTest(); n != want {
				t.Fatalf("RED: a %s cell (stored=%v) holding the 404 registered %d entries; want %d", c.class, stored, n, want)
			}
			if !c.stored {
				return
			}
			marks := n1080CaptureMarks(t)
			e.u1817GroupAppears()
			if !marks.has(key) {
				t.Fatal("RED: the group appeared and the stored SA-identity cell was not dirty-marked: it keeps its 404")
			}
		})
	}
}
