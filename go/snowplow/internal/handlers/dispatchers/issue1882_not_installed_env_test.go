package dispatchers

// issue1882_not_installed_env_test.go — the cluster of the #1882 arms: a type can be
// missing, installed (a CRD, in the API server's own steps), served, or taken away.
//
// REAL: the /call handler, the resolver, the store, the refresher, the watcher and its
// informers, the RBAC snapshot. FAKED: the API server, twice, from one state: what the
// informers list and watch (a dynamic fake that answers 404 for a type that is not
// served, as the real one does) and what a request gets (an HTTP server that authorizes
// before it routes, as the real one does). Discovery is a third face of that state, and
// may lag behind it.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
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
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	n1882AuthnNS = "krateo-system"
	n1882RA      = "ra1882n"
	n1882Text    = "the server could not find the requested resource"
	n1882RBAC    = "rbac.authorization.k8s.io"
	// n1882Managed is the label the API server puts on the APIService of a group a CRD
	// serves ("true") and of its own groups ("onstart").
	n1882Managed = "kube-aggregator.kubernetes.io/automanaged"
)

var (
	n1882Agents    = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}
	n1882Servers   = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "remotemcpservers"}
	n1882Proposals = schema.GroupVersionResource{Group: "review.krateo.io", Version: "v1alpha1", Resource: "proposals"}
	n1882CRDs      = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	n1882APIs      = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}

	// Alice may list the agents, the servers and the proposals; Dora may not.
	n1882Alice = ident681{"n1882-alice", []string{"g1882-readers"}}
	n1882Dora  = ident681{"n1882-dora", []string{"g1882-ui"}}
	// Nora may get one agent by its name, and read discovery and OpenAPI as every signed-in person may.
	n1882Nora = ident681{"n1882-nora", []string{"g1882-named"}}
)

var n1882Kinds = map[schema.GroupVersionResource]string{
	n1882Agents: "Agent", n1882Servers: "RemoteMCPServer", n1882Proposals: "Proposal",
	n1882CRDs: "CustomResourceDefinition", n1882APIs: "APIService", h1RAGVR: "RESTAction", c681CMs: "ConfigMap", h1WidgetGVR: "Panel", nestedFlexes: "Flex",
	// Names the API server never serves. The fake client panics at a list of a type it has not been told of.
	nestedFlexSingular: "Flex", nestedFlexesV9: "Flex", nestedRAsV9: "RESTAction", nestedPanelSingular: "Panel", nestedPanelUpper: "Panel",
}

type n1882Env struct {
	t    *testing.T
	dyn  *dynamicfake.FakeDynamicClient
	rw   *cache.ResourceWatcher
	srv  *httptest.Server
	saEP endpoints.Endpoint
	saRC *rest.Config
	ra   *unstructured.Unstructured
	rv   atomic.Int64

	secrets map[string]*corev1.Secret

	mu       sync.Mutex
	served   map[schema.GroupVersionResource]bool // the API server serves the type
	listed   map[schema.GroupVersionResource]bool // discovery lists it (may lag)
	refused  map[schema.GroupVersionResource]bool // snowplow may not list it
	hold     map[schema.GroupVersionResource]chan struct{}
	lists    map[schema.GroupVersionResource]int // informer lists
	watching map[schema.GroupVersionResource]bool
	watches  map[schema.GroupVersionResource][]watch.Interface
	ahead    map[schema.GroupVersionResource]watch.Interface // started before the list, taken by the watch after it
	reads    map[schema.GroupVersionResource]int             // requests for objects of the type
	disco    int                                             // discovery reads of any kind
	failing  int                                             // status a read of an optional type gets instead (0: none)
	open     bool                                            // the API server lets everybody read, whatever the RBAC rules say
	groups   bool                                            // GET /apis lists the groups, as the real API server does; else it is a 404
}

func n1882Setup(t *testing.T) *n1882Env {
	t.Helper()
	i187RefresherEnv(t)
	s425Env(t)
	for _, reset := range []func(){cache.ResetResolvedCacheForTest, cache.ResetDepsForTest, cache.ResetRefresherForTest,
		cache.ResetBindingsByGVRIndexForTest, cache.ResetServedGroupsMemoForTest, cache.ResetNavigationDiscoveredGroupsForTest} {
		reset()
		t.Cleanup(reset)
	}
	// As a CRD event does: what is registered from now on can be taken down again.
	cache.AddNavigationDiscoveredGroup(n1882Agents.Group)
	cache.AddNavigationDiscoveredGroup(n1882Proposals.Group)
	prevRC := cache.ProcessSARestConfig()
	cache.SetProcessSARestConfig(nil) // no discovery walk of its own: what an arm shows must not hang on it
	t.Cleanup(func() { cache.SetProcessSARestConfig(prevRC) })

	e := &n1882Env{t: t, served: map[schema.GroupVersionResource]bool{}, listed: map[schema.GroupVersionResource]bool{},
		refused: map[schema.GroupVersionResource]bool{}, hold: map[schema.GroupVersionResource]chan struct{}{},
		lists: map[schema.GroupVersionResource]int{}, watches: map[schema.GroupVersionResource][]watch.Interface{},
		ahead: map[schema.GroupVersionResource]watch.Interface{}, watching: map[schema.GroupVersionResource]bool{}, reads: map[schema.GroupVersionResource]int{}}

	role := func(name string, rules ...rbacv1.PolicyRule) *rbacv1.ClusterRole {
		return &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}
	}
	bind := func(name, role, group string) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
			Subjects: []rbacv1.Subject{{Kind: "Group", APIGroup: n1882RBAC, Name: group}},
			RoleRef:  rbacv1.RoleRef{APIGroup: n1882RBAC, Kind: "ClusterRole", Name: role}}
	}
	read := []string{"get", "list"}
	ui := rbacv1.PolicyRule{APIGroups: []string{h1RAGVR.Group}, Resources: []string{h1RAGVR.Resource}, Verbs: read}
	optional := rbacv1.PolicyRule{APIGroups: []string{n1882Agents.Group, n1882Proposals.Group, "apps"},
		Resources: []string{n1882Agents.Resource, n1882Servers.Resource, n1882Proposals.Resource, "gizmos"}, Verbs: read}

	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	// Not the core types: the fake would then build a typed list of ConfigMaps, cannot put
	// the arms' unstructured objects into it, and every list of one that exists fails.
	listKinds := map[schema.GroupVersionResource]string{h1WidgetGVR: "PanelList", c681CMs: "ConfigMapList",
		c681CRBGVR: "ClusterRoleBindingList", c681CRGVR: "ClusterRoleList", c681RBGVR: "RoleBindingList", c681RGVR: "RoleList",
		{Group: "apps", Version: "v1", Resource: "gizmos"}: "GizmoList"}
	for gvr, kind := range n1882Kinds {
		listKinds[gvr] = kind + "List"
	}
	v1 := n1882Agents
	v1.Version = "v1"
	listKinds[v1] = "AgentList"
	e.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds,
		role("r1882-readers", ui, optional, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: read},
			rbacv1.PolicyRule{NonResourceURLs: []string{"/apis", "/apis/*"}, Verbs: []string{"get"}}), role("r1882-ui", ui), // #1896
		bind("b1882-readers", "r1882-readers", "g1882-readers"), bind("b1882-ui", "r1882-ui", "g1882-ui"),
		role("r1882-named", ui, rbacv1.PolicyRule{APIGroups: []string{n1882Agents.Group}, Resources: []string{n1882Agents.Resource}, ResourceNames: []string{"one"}, Verbs: []string{"get"}},
			rbacv1.PolicyRule{NonResourceURLs: []string{"/apis", "/apis/*", "/openapi", "/openapi/*"}, Verbs: []string{"get"}}),
		bind("b1882-named", "r1882-named", "g1882-named"))
	// The informers' view: a list or watch of a type that is not served is the 404 of the
	// real API server, never the fake's empty list.
	e.dyn.PrependReactor("list", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		gvr := a.GetResource()
		e.mu.Lock()
		e.lists[gvr]++
		gate := e.hold[gvr]
		e.mu.Unlock()
		if gate != nil {
			<-gate
		}
		if err := e.informerErr(gvr); err != nil {
			return true, nil, err
		}
		err := e.watchAhead(gvr)
		return err != nil, nil, err
	})
	e.dyn.PrependWatchReactor("*", func(a k8stesting.Action) (bool, watch.Interface, error) {
		gvr := a.GetResource()
		if err := e.informerErr(gvr); err != nil {
			return true, nil, err
		}
		e.mu.Lock()
		w := e.ahead[gvr]
		delete(e.ahead, gvr)
		e.mu.Unlock()
		var err error
		if w == nil {
			w, err = e.dyn.Tracker().Watch(gvr, a.GetNamespace())
		}
		e.mu.Lock()
		e.watches[gvr] = append(e.watches[gvr], w)
		e.watching[gvr] = err == nil // from here on no event is lost
		e.mu.Unlock()
		return true, w, err
	})

	wctx, wcancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(wctx, e.dyn)
	if err != nil {
		wcancel()
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	e.rw = rw
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, 10*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	rw.WaitQuietForTest(t) // the RBAC handlers know the first LISTs: none of them moves a key later
	for _, gvr := range append(rw.RegisteredGVRs(), h1RAGVR, h1WidgetGVR, c681CMs, n1882CRDs, n1882APIs) {
		e.set(e.served, gvr, true)
		e.set(e.listed, gvr, true)
	}
	rw.SetDiscoveryClient(n1882Disco{e})
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SeedBindingsIndexFromSnapshotForTest([]schema.GroupVersionResource{h1RAGVR, h1WidgetGVR})
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() {
		e.mu.Lock()
		for gvr, gate := range e.hold {
			close(gate)
			delete(e.hold, gvr)
		}
		e.mu.Unlock()
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})

	e.srv = httptest.NewServer(http.HandlerFunc(e.serve))
	t.Cleanup(e.srv.Close)
	e.saEP = endpoints.Endpoint{ServerURL: e.srv.URL, Token: s425SAToken()}
	e.saRC = &rest.Config{Host: e.srv.URL, BearerToken: s425SAToken()}
	t.Cleanup(restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		ep := e.saEP
		return &ep, nil
	}))
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	e.secrets = map[string]*corev1.Secret{}
	for _, i := range []ident681{n1882Alice, n1882Dora, n1882Nora} {
		n := kubeutil.MakeDNS1123Compatible(i.user) + "-clientconfig"
		e.secrets[n] = &corev1.Secret{ObjectMeta: authnMeta(n1882AuthnNS, n, i.user),
			Data: map[string][]byte{"server-url": []byte(e.srv.URL), "token": []byte(i.token())}}
	}
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: e.secrets})
	cache.ForceSecretsCacheReadyForTest(n1882AuthnNS)
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	cache.Deps().SetStore(cache.ResolvedCache())
	return e
}

// ── the API server's three faces ─────────────────────────────────────────────

func (e *n1882Env) informerErr(gvr schema.GroupVersionResource) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.refused[gvr]:
		return apierrors.NewForbidden(gvr.GroupResource(), "", fmt.Errorf("snowplow may not list it"))
	case e.optional(gvr) && !e.served[gvr]:
		return apierrors.NewGenericServerResponse(http.StatusNotFound, "list", gvr.GroupResource(), "", "404 page not found", 0, true)
	}
	return nil
}

// watchAhead starts the watch that the informer will ask for next. The real API server
// starts one at the version the list was read at, so an object created between the two is
// delivered. The fake starts it when it is asked, and such an object is lost for good: no
// event, and the page that waits for it stays empty, whatever snowplow does. An object
// that is in the list and in the watch arrives twice at the same version, which the
// informer's handler ignores.
func (e *n1882Env) watchAhead(gvr schema.GroupVersionResource) error {
	w, err := e.dyn.Tracker().Watch(gvr, "")
	if err != nil {
		return err
	}
	e.mu.Lock()
	old := e.ahead[gvr]
	e.ahead[gvr] = w
	e.mu.Unlock()
	if old != nil {
		old.Stop()
	}
	return nil
}

func (e *n1882Env) optional(gvr schema.GroupVersionResource) bool {
	return gvr.Group == n1882Agents.Group || gvr.Group == n1882Proposals.Group || gvr.Resource == "gizmos" || nestedOptional[gvr]
}

func (e *n1882Env) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fail := func(code int, reason, msg string) {
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":%q,"reason":%q,"details":{},"code":%d}`, msg, reason, code)
	}
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(strings.TrimSuffix(r.URL.Path, "/status"))
	if !ok { // a discovery document
		e.mu.Lock()
		e.disco++
		if e.groups && r.URL.Path == "/apis" {
			list := e.groupsLocked()
			e.mu.Unlock()
			_ = json.NewEncoder(w).Encode(list)
			return
		}
		res := e.resourcesLocked(strings.TrimPrefix(r.URL.Path, "/apis/"))
		e.mu.Unlock()
		if len(res) == 0 {
			fail(404, "NotFound", n1882Text)
			return
		}
		_ = json.NewEncoder(w).Encode(metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"},
			GroupVersion: strings.TrimPrefix(r.URL.Path, "/apis/"), APIResources: res})
		return
	}
	e.mu.Lock()
	e.reads[gvr]++
	served, failing, open := e.served[gvr], e.failing, e.open
	e.mu.Unlock()
	if tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "); tok != s425SAToken() && !open {
		who := n1882Alice
		if tok == n1882Dora.token() {
			who = n1882Dora
		}
		if tok == n1882Nora.token() {
			who = n1882Nora
		}
		verb := "list"
		if name != "" {
			verb = "get"
		}
		res := gvr.Resource
		if strings.HasSuffix(r.URL.Path, "/status") {
			res += "/status"
		}
		if allowed, _, _ := rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{Username: who.user, Groups: who.groups,
			Verb: verb, Group: gvr.Group, Resource: res, Namespace: ns, Name: name}); !allowed {
			fail(403, "Forbidden", res+" is forbidden: User \""+who.user+"\" cannot "+verb+" it")
			return
		}
	}
	switch {
	case failing != 0 && e.optional(gvr):
		fail(failing, "ServiceUnavailable", "the server is currently unable to handle the request")
		return
	case !served: // as the real one: no Status, a text (testsupport/unservedapi)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintln(w, "404 page not found")
		return
	}
	list, err := e.dyn.Tracker().List(gvr, gvr.GroupVersion().WithKind(n1882Kinds[gvr]), ns)
	if err != nil {
		fail(500, "InternalError", err.Error())
		return
	}
	b, _ := json.Marshal(list)
	var out struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal(b, &out)
	if name != "" {
		for _, it := range out.Items {
			if (&unstructured.Unstructured{Object: it}).GetName() == name {
				_ = json.NewEncoder(w).Encode(it)
				return
			}
		}
		fail(404, "NotFound", gvr.GroupResource().String()+" \""+name+"\" not found")
		return
	}
	if out.Items == nil {
		out.Items = []map[string]any{}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": gvr.GroupVersion().String(), "kind": n1882Kinds[gvr] + "List",
		"metadata": map[string]any{"resourceVersion": strconv.FormatInt(e.rv.Load(), 10)}, "items": out.Items})
}

func (e *n1882Env) resourcesLocked(gv string) (out []metav1.APIResource) {
	for gvr := range e.listed {
		if e.listed[gvr] && gvr.GroupVersion().String() == gv {
			out = append(out, metav1.APIResource{Name: gvr.Resource, SingularName: strings.ToLower(n1882Kinds[gvr]), Kind: n1882Kinds[gvr], Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}})
		}
	}
	return out
}

// groupsLocked is the document of GET /apis: the groups and versions that discovery lists.
func (e *n1882Env) groupsLocked() *metav1.APIGroupList {
	groups := map[string]*metav1.APIGroup{}
	for gvr, ok := range e.listed {
		v := metav1.GroupVersionForDiscovery{GroupVersion: gvr.GroupVersion().String(), Version: gvr.Version}
		g := groups[gvr.Group]
		switch {
		case !ok || gvr.Group == "": // the core group is not under /apis
		case g == nil:
			groups[gvr.Group] = &metav1.APIGroup{Name: gvr.Group, Versions: []metav1.GroupVersionForDiscovery{v}, PreferredVersion: v}
		case !slices.Contains(g.Versions, v):
			g.Versions = append(g.Versions, v)
		}
	}
	out := &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
	for _, g := range groups {
		out.Groups = append(out.Groups, *g)
	}
	return out
}

type n1882Disco struct{ e *n1882Env }

func (d n1882Disco) ServerGroups() (*metav1.APIGroupList, error) {
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	d.e.disco++
	out, seen := &metav1.APIGroupList{}, map[string]bool{}
	for gvr, ok := range d.e.listed {
		if ok && !seen[gvr.Group] {
			seen[gvr.Group] = true
			out.Groups = append(out.Groups, metav1.APIGroup{Name: gvr.Group})
		}
	}
	return out, nil
}

func (d n1882Disco) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.e.mu.Lock()
	defer d.e.mu.Unlock()
	d.e.disco++
	res := d.e.resourcesLocked(gv)
	if len(res) == 0 {
		return nil, apierrors.NewNotFound(schema.GroupResource{}, "")
	}
	return &metav1.APIResourceList{GroupVersion: gv, APIResources: res}, nil
}

// ── what happens to the cluster ──────────────────────────────────────────────

func (e *n1882Env) apply(gvr schema.GroupVersionResource, o *unstructured.Unstructured) {
	e.t.Helper()
	o = o.DeepCopy()
	o.SetResourceVersion(strconv.FormatInt(e.rv.Add(1), 10))
	// The tracker itself, not the client: the fake client is locked while a list is held.
	if err := e.dyn.Tracker().Update(gvr, o, o.GetNamespace()); apierrors.IsNotFound(err) {
		if err = e.dyn.Tracker().Create(gvr, o, o.GetNamespace()); err != nil {
			e.t.Fatalf("create %s: %v", gvr.Resource, err)
		}
	} else if err != nil {
		e.t.Fatalf("update %s: %v", gvr.Resource, err)
	}
}

func (e *n1882Env) remove(gvr schema.GroupVersionResource, name string) {
	e.t.Helper()
	if err := e.dyn.Tracker().Delete(gvr, "", name); err != nil {
		e.t.Fatalf("delete %s: %v", gvr.Resource, err)
	}
}

// crd is the CRD of gvr's type serving the versions given ("-v1": in the spec, not
// served), with the conditions given True.
func (e *n1882Env) crd(gvr schema.GroupVersionResource, versions []string, conds ...string) {
	e.t.Helper()
	var vs []any
	for _, v := range versions {
		vs = append(vs, map[string]any{"name": strings.TrimPrefix(v, "-"), "served": !strings.HasPrefix(v, "-"), "storage": len(vs) == 0,
			"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object"}}})
	}
	var cs []any
	for _, c := range conds {
		cs = append(cs, map[string]any{"type": c, "status": "True"})
	}
	kind := n1882Kinds[gvr]
	names := map[string]any{"plural": gvr.Resource, "singular": strings.ToLower(kind), "kind": kind, "listKind": kind + "List"}
	status := map[string]any{"conditions": cs}
	if slices.Contains(conds, "NamesAccepted") {
		status["acceptedNames"] = names
	}
	e.apply(n1882CRDs, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": gvr.Resource + "." + gvr.Group},
		"spec": map[string]any{"group": gvr.Group, "scope": "Namespaced", "versions": vs,
			"names": names},
		"status": status}})
}

// apiService is the APIService of gvr's group and version: managed is its automanaged
// label ("": none), backend says that a service of its own serves it.
func (e *n1882Env) apiService(gvr schema.GroupVersionResource, managed string, backend bool) {
	e.t.Helper()
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService",
		"metadata": map[string]any{"name": gvr.Version + "." + gvr.Group},
		"spec":     map[string]any{"group": gvr.Group, "version": gvr.Version}}}
	if managed != "" {
		o.SetLabels(map[string]string{n1882Managed: managed})
	}
	if backend {
		o.Object["spec"].(map[string]any)["service"] = map[string]any{"name": "backend", "namespace": "extension"}
	}
	e.apply(n1882APIs, o)
}

// secret is an endpointRef Secret for url.
func (e *n1882Env) secret(name, url string) {
	e.secrets[name] = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: n1882AuthnNS},
		Data: map[string][]byte{"server-url": []byte(url), "token": []byte("remote")}}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: e.secrets})
}

// holdList keeps the informer list of gvr from answering until release.
func (e *n1882Env) holdList(gvr schema.GroupVersionResource) (release func()) {
	gate := make(chan struct{})
	e.mu.Lock()
	e.hold[gvr] = gate
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.hold[gvr] != nil {
			delete(e.hold, gvr)
			close(gate)
		}
	}
}

// endWatch ends the informer's watch of gvr, as the API server does when it stops serving
// a version or a right is taken away. The informer asks again, and gets what is true now.
func (e *n1882Env) endWatch(gvr schema.GroupVersionResource) {
	if err := e.watchAhead(gvr); err != nil { // for the informer's next one
		e.t.Fatalf("watch %s: %v", gvr.Resource, err)
	}
	e.mu.Lock()
	ws := e.watches[gvr]
	delete(e.watches, gvr)
	e.mu.Unlock()
	for _, w := range ws {
		w.Stop()
	}
}

// fail makes every read of an optional type end with code.
func (e *n1882Env) fail(code int) {
	e.mu.Lock()
	e.failing = code
	e.mu.Unlock()
}

func (e *n1882Env) set(m map[schema.GroupVersionResource]bool, gvr schema.GroupVersionResource, v bool) {
	e.mu.Lock()
	m[gvr] = v
	e.mu.Unlock()
}

// install is a CRD's installation in the API server's own order: the object, then its
// conditions, then the APIService. Discovery lists the type at once; what snowplow keeps
// of discovery (the list of groups, for 30 s) is from before.
func (e *n1882Env) install(gvr schema.GroupVersionResource) {
	e.t.Helper()
	e.crd(gvr, []string{gvr.Version})
	e.set(e.served, gvr, true)
	e.set(e.listed, gvr, true)
	e.crd(gvr, []string{gvr.Version}, "NamesAccepted")
	e.crd(gvr, []string{gvr.Version}, "NamesAccepted", "Established")
	e.apiService(gvr, "true", false)
}

func (e *n1882Env) object(gvr schema.GroupVersionResource, name string) {
	e.t.Helper()
	e.apply(gvr, &unstructured.Unstructured{Object: map[string]any{"apiVersion": gvr.GroupVersion().String(), "kind": n1882Kinds[gvr],
		"metadata": map[string]any{"namespace": "team", "name": name}}})
}

// ── the page ─────────────────────────────────────────────────────────────────

func n1882Path(gvr schema.GroupVersionResource) string {
	return "/apis/" + gvr.Group + "/" + gvr.Version + "/" + gvr.Resource
}

// n1882Stage reads path as the caller; n1882UAF makes it the portal's kind of stage, sent
// by snowplow and narrowed to the caller afterwards.
func n1882Stage(id, path string) map[string]any {
	return map[string]any{"name": id, "path": path, "verb": "GET", "continueOnError": true, "errorKey": id + "Error"}
}

func n1882UAF(gvr schema.GroupVersionResource) map[string]any {
	s := n1882Stage(gvr.Resource, n1882Path(gvr))
	s["userAccessFilter"] = map[string]any{"verb": "list", "group": gvr.Group, "resource": gvr.Resource, "namespaceFrom": ".metadata.namespace"}
	return s
}

// n1882NotServed is the portal's own test for "not installed" (dashboard-inbox).
const n1882NotServed = `def notServed($e): if $e == null then false
  else ([ ($e | if type == "array" then .[] else . end) ]) as $l
  | (($l | length) > 0) and all($l[]; type == "object" and .code == 404) end; `

// page makes stages the page's RESTAction, whose answer has, per stage: the number of
// items, what the portal's test says, and the error as the stage recorded it.
func (e *n1882Env) page(stages ...map[string]any) {
	e.t.Helper()
	var api []any
	var out []string
	for _, s := range stages {
		id := s["name"].(string)
		api = append(api, s)
		out = append(out, fmt.Sprintf(`%[1]s: {items: ([.%[1]s | if type == "array" then .[] else . end | objects | (.items // [])[]] | length), names: [.%[1]s | if type == "array" then .[] else . end | objects | (.items // [])[] | .metadata.name], missing: notServed(.%[1]sError), error: .%[1]sError}`, id))
	}
	e.ra = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version, "kind": "RESTAction",
		"metadata": map[string]any{"name": n1882RA, "namespace": h1NS},
		"spec":     map[string]any{"api": api, "filter": n1882NotServed + "{" + strings.Join(out, ", ") + "}"}}}
	e.apply(h1RAGVR, e.ra)
	e.t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}))
}

type n1882Part struct {
	Items   int      `json:"items"`
	Names   []string `json:"names"`
	Missing bool     `json:"missing"`
	Error   any      `json:"error"`
}

type n1882Answer struct {
	t        *testing.T
	raw      string
	outcomes string
	reads    int // requests for objects of an optional type
	log      []string
	parts    map[string]n1882Part
}

func n1882Parse(t *testing.T, raw string) map[string]n1882Part {
	t.Helper()
	var body struct {
		Status map[string]n1882Part `json:"status"`
	}
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatalf("the answer is no JSON: %v: %s", err, s425Trunc([]byte(raw)))
	}
	return body.Status
}

// visit is one request of id for the page.
func (e *n1882Env) visit(id ident681) n1882Answer {
	e.t.Helper()
	before := e.count()
	buf := &syncBuffer{}
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}))),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}))
	rec := httptest.NewRecorder()
	(&restActionHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		e.t.Fatalf("the visit of %s got %d: %s", id.user, rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	a := n1882Answer{t: e.t, raw: rec.Body.String(), outcomes: rec.Header().Get(util.HeaderStageOutcomes), reads: e.count() - before,
		parts: n1882Parse(e.t, rec.Body.String())}
	if buf.Len() > 0 {
		a.log = lines1882(e.t, buf, slog.LevelWarn)
	}
	return a
}

// count is the requests for objects of the optional types so far.
func (e *n1882Env) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for gvr, c := range e.reads {
		if e.optional(gvr) {
			n += c
		}
	}
	return n
}

func (e *n1882Env) key(id ident681) string {
	e.t.Helper()
	k, h, in := dispatchCacheLookupKey(id.ctx(), "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, n1882RA, -1, -1, nil)
	if h == nil || in == nil || in.BindingUID == "" {
		e.t.Fatalf("SETUP: %s has no key of its own (%v)", id.user, in)
	}
	return k
}

// stored is what the store holds for id's page.
func (e *n1882Env) stored(id ident681) (map[string]n1882Part, bool) {
	e.t.Helper()
	got, ok := cache.ResolvedCache().GetNoTouch(e.key(id))
	if !ok {
		return nil, false
	}
	return n1882Parse(e.t, string(got.RawJSON)), true
}

// watch starts the informers of types and waits until no event of theirs can be lost, and
// until the "watched" event of each (#1787) is over. A type is servable a moment before
// that. A page stored in between is refreshed by the event, whatever else the arm does
// meanwhile, and the arm then proves nothing about what else would have refreshed it.
func (e *n1882Env) watch(types ...schema.GroupVersionResource) {
	e.t.Helper()
	for _, gvr := range types {
		e.rw.EnsureResourceType(gvr)
	}
	for _, gvr := range types {
		i1126WaitFor(e.t, 20*time.Second, "SETUP: "+gvr.Resource+" to be watched", func() bool { return e.isWatched(gvr) })
	}
	e.rw.WaitTypesWatchedForTest(e.t, types...)
}

func (e *n1882Env) isWatched(gvr schema.GroupVersionResource) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.watching[gvr] && e.rw.IsServable(gvr)
}

// refresh starts the background refresher and arms an open tab on id's page.
func (e *n1882Env) refresh(id ident681) (frames <-chan string) {
	e.t.Helper()
	ep := e.saEP
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, &ep, e.saRC)
	})
	_, stop := i1126Loop(e.t, "restactions", &ep, e.saRC)
	e.t.Cleanup(stop)
	frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key(id): {}})
	e.t.Cleanup(unsub)
	return frames
}

// becomes waits until the stored page of id satisfies ok: no visit is made, so only the
// background can have done it.
func (e *n1882Env) becomes(id ident681, what string, ok func(map[string]n1882Part) bool) {
	e.t.Helper()
	var last map[string]n1882Part
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		got, has := e.stored(id)
		if has && ok(got) {
			return
		}
		last = got
	}
	e.t.Fatalf("RED #1882: 20 s later the stored page still does not show %s: %+v", what, last)
}

func n1882Told(t *testing.T, frames <-chan string, what string) {
	t.Helper()
	select {
	case <-frames:
	case <-time.After(15 * time.Second):
		t.Fatalf("RED #1882: the open tab was not told of %s", what)
	}
}
