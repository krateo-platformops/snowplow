//go:build !(js && wasm)

// main_public_page_requests_1334_test.go — #1334: requests without a token leave nothing
// behind that they name themselves.
//
// Everything is the real thing but the apiserver: the routes main mounts, the public
// identity, the RBAC evaluator, the watcher, discovery, the handlers and the store. The
// public identity may read exactly eleven objects by name, as an install grants them.
// The apiserver of the test asks the same Role, serves discovery to snowplow's own
// ServiceAccount only, and knows two types besides ConfigMap.
//
//   - InventedRequests: names, types, versions, groups, pages, page sizes and extras
//     nobody declared. Afterwards there are as many counter cells, stored answers,
//     dependency records, informers and goroutines as before, and every page of a
//     granted object is its one stored answer.
//   - InformerNotReady: the page is served while its type isn't in memory yet, and
//     that type is the only one that is watched for it.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/server/use"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/testsupport/k8sauthz"
)

const (
	pageNS1334      = "krateo-public"
	pageSAToken1334 = "sa-page-1334"
	pageWidgets1334 = "widgets.templates.krateo.io/v1beta1"
	pageActions1334 = "templates.krateo.io/v1"
)

var (
	pagePanels1334 = schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "panels"}
	pageRows1334   = schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}
	pageDisco1334  = map[string]string{
		"/api":                     `{"kind":"APIVersions","versions":["v1"]}`,
		"/apis":                    `{"kind":"APIGroupList","apiVersion":"v1","groups":[` + pageGroup1334(pageWidgets1334) + `,` + pageGroup1334(pageActions1334) + `]}`,
		"/api/v1":                  pageTypes1334("v1", "configmaps", "configmap", "ConfigMap"),
		"/apis/" + pageWidgets1334: pageTypes1334(pageWidgets1334, "panels", "panel", "Panel"),
		"/apis/" + pageActions1334: pageTypes1334(pageActions1334, "restactions", "restaction", "RESTAction"),
	}
)

func pageGroup1334(gv string) string {
	group, version, _ := strings.Cut(gv, "/")
	return fmt.Sprintf(`{"name":%q,"versions":[{"groupVersion":%q,"version":%q}],"preferredVersion":{"groupVersion":%q,"version":%q}}`,
		group, gv, version, gv, version)
}

func pageTypes1334(gv, plural, singular, kind string) string {
	return fmt.Sprintf(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":%q,"resources":[{"name":%q,"singularName":%q,`+
		`"namespaced":true,"kind":%q,"verbs":["get","list","watch"]}]}`, gv, plural, singular, kind)
}

type publicPage1334 struct {
	rw    *cache.ResourceWatcher
	api   *httptest.Server
	serve http.Handler
	start func() // lets the first LIST of the widgets' type end
}

// pageObjects1334 is the page: ten widgets, p0 to p9, and the RESTAction that p0 reads.
func pageObjects1334() []*unstructured.Unstructured {
	meta := func(name string) map[string]any {
		return map[string]any{"namespace": pageNS1334, "name": name, "uid": "uid-" + name, "resourceVersion": "1"}
	}
	out := []*unstructured.Unstructured{{Object: map[string]any{
		"apiVersion": pageActions1334, "kind": "RESTAction", "metadata": meta("rows"),
		"spec": map[string]any{"api": []any{}, "filter": `{rows: ["one", "two"]}`},
	}}}
	for i := range 10 {
		name := fmt.Sprintf("p%d", i)
		spec := map[string]any{"widgetData": map[string]any{"title": "title of " + name}}
		if i == 0 {
			spec["apiRef"] = map[string]any{"namespace": pageNS1334, "name": "rows"}
			spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "title", "expression": `${ "title of p0: " + (.rows | join(" ")) }`}}
		}
		out = append(out, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": pageWidgets1334, "kind": "Panel", "metadata": meta(name), "spec": spec}})
	}
	return out
}

func newPublicPage1334(t *testing.T) *publicPage1334 {
	t.Helper()
	for k, v := range map[string]string{
		"CACHE_ENABLED": "true", "RESOLVED_CACHE_ENABLED": "true", "TEST_MODE": "true",
		"AUTHN_NAMESPACE": "krateo-system", "CLIENT_MAX_RETRIES": "0",
		"KUBERNETES_SERVICE_HOST": "", "KUBERNETES_SERVICE_PORT": "",
	} {
		t.Setenv(k, v)
	}
	testMode, log := xenv.TestMode(), slog.Default()
	xenv.SetTestMode(true)
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { xenv.SetTestMode(testMode); slog.SetDefault(log) })
	for _, reset := range []func(){
		cache.ResetRouteScopeRegistryForTest, cache.ResetSecretsSnapshotForTest, cache.ResetSecretsInformerForTest,
		cache.ResetResolvedCacheForTest, cache.ResetDepsForTest, cache.ResetBindingsByGVRIndexForTest,
		cache.ResetRBACSubGenForTest, idynamic.ResetServiceAccountRESTConfigForTest, rbac.ResetAuthzMemoForTest,
		cache.ResetFallthroughCountersForTest, cache.ResetServedGroupsMemoForTest, cache.ResetResourceVerbsMemoForTest,
		cache.ResetPluralsStoreForTest, idynamic.InvalidateSADiscovery,
	} {
		reset()
		t.Cleanup(reset)
	}
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	publicGrant1334(t, true)

	// Exactly eleven named rights.
	names := make([]string, 10)
	for i := range names {
		names[i] = fmt.Sprintf("p%d", i)
	}
	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Namespace: pageNS1334, Name: "page"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{pagePanels1334.Group}, Resources: []string{pagePanels1334.Resource}, ResourceNames: names, Verbs: []string{"get"}},
		{APIGroups: []string{pageRows1334.Group}, Resources: []string{pageRows1334.Resource}, ResourceNames: []string{"rows"}, Verbs: []string{"get"}},
	}}
	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Namespace: pageNS1334, Name: "page", UID: types.UID("uid-page")},
		Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: rbacv1.GroupName, Name: middleware.PublicUsername}},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "page"}}

	p := &publicPage1334{}
	p.api = httptest.NewServer(pageAPIServer1334(k8sauthz.New(role, binding)))
	t.Cleanup(p.api.Close)
	sa := &rest.Config{Host: p.api.URL, BearerToken: pageSAToken1334, QPS: -1}
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return rest.CopyConfig(sa), nil }))
	t.Cleanup(idynamic.SetServiceAccountRESTConfigForTest(sa))

	scheme := k8sruntime.NewScheme()
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	rbacGVR := func(resource string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: rbacv1.GroupName, Version: "v1", Resource: resource}
	}
	objs := []k8sruntime.Object{role, binding}
	for _, o := range pageObjects1334() {
		objs = append(objs, o)
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		pagePanels1334: "PanelList", pageRows1334: "RESTActionList",
		rbacGVR("clusterroles"): "ClusterRoleList", rbacGVR("clusterrolebindings"): "ClusterRoleBindingList",
		rbacGVR("roles"): "RoleList", rbacGVR("rolebindings"): "RoleBindingList",
	}, objs...)
	hold := make(chan struct{})
	p.start = func() {
		select {
		case <-hold:
		default:
			close(hold)
		}
	}
	dyn.PrependReactor("list", pagePanels1334.Resource, func(clienttesting.Action) (bool, k8sruntime.Object, error) {
		<-hold
		return false, nil, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rw, err := cache.NewResourceWatcher(ctx, dyn)
	if err != nil {
		t.Fatalf("SETUP: NewResourceWatcher: %v", err)
	}
	p.rw = rw
	prev := cache.Global()
	t.Cleanup(func() {
		rw.Stop()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
	t.Cleanup(p.start)
	if err := rw.WaitForCacheSync(ctx, 30*time.Second); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	disco, err := discovery.NewDiscoveryClientForConfig(sa)
	if err != nil {
		t.Fatal(err)
	}
	rw.SetDiscoveryClient(disco)
	p.watch(t, pageRows1334)
	rw.WaitQuietForTest(t)
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
	// The process holds the names of the cluster's types, as after its start.
	if _, err := idynamic.SharedSAScopeForGVR(pagePanels1334); err != nil {
		t.Fatalf("SETUP: discovery: %v", err)
	}

	public := middleware.NewPublicIdentity(
		func() (*endpoints.Endpoint, error) {
			return &endpoints.Endpoint{ServerURL: p.api.URL, Token: pageSAToken1334}, nil
		},
		func() (*rest.Config, error) { return rest.CopyConfig(sa), nil })
	mux := http.NewServeMux()
	mountCallerIdentityRoutes(newRouteTable(mux), use.NewChain(), debugAuthTestKeys, "krateo-system", public)
	p.serve = newServerHandler(mux)
	return p
}

// watch registers gvr and waits until it is served from memory.
func (p *publicPage1334) watch(t *testing.T, gvr schema.GroupVersionResource) {
	t.Helper()
	if _, synced := p.rw.EnsureResourceType(gvr); synced != nil {
		select {
		case <-synced:
		case <-time.After(30 * time.Second):
			t.Fatalf("SETUP: %s did not sync", gvr.Resource)
		}
	}
	for deadline := time.Now().Add(30 * time.Second); !p.rw.IsServable(gvr); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("SETUP: %s is not served from memory", gvr.Resource)
		}
	}
}

// pageAPIServer1334 authorizes first and looks for the type and the object after that, as
// a real one does. A request that isn't impersonated is the ServiceAccount's.
func pageAPIServer1334(authz *k8sauthz.Authorizer) http.Handler {
	objects := map[string][]byte{}
	for _, o := range pageObjects1334() {
		resource := pagePanels1334.Resource
		if o.GetKind() != "Panel" {
			resource = pageRows1334.Resource
		}
		b, _ := json.Marshal(o.Object)
		objects["/apis/"+o.GetAPIVersion()+"/namespaces/"+pageNS1334+"/"+resource+"/"+o.GetName()] = b
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		refuse := func(code int, reason string) {
			w.WriteHeader(code)
			_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"test","reason":%q,"code":%d}`, reason, code)
		}
		if r.Header.Get("Authorization") != "Bearer "+pageSAToken1334 {
			refuse(http.StatusUnauthorized, "Unauthorized")
			return
		}
		if user := r.Header.Get("Impersonate-User"); user != "" {
			groups := r.Header.Values("Impersonate-Group")
			seg := strings.Split(strings.Trim(r.URL.Path, "/"), "/") // apis, group, version, namespaces, namespace, resource, name
			if user != middleware.PublicUsername || !slices.Equal(groups, []string{middleware.PublicGroup}) || len(seg) != 7 ||
				!authz.Allowed(k8sauthz.Attributes{User: user, Groups: groups, Verb: "get", Group: seg[1], Resource: seg[5], Namespace: seg[4], Name: seg[6]}) {
				refuse(http.StatusForbidden, "Forbidden")
				return
			}
		}
		if doc, ok := pageDisco1334[r.URL.Path]; ok {
			_, _ = w.Write([]byte(doc))
			return
		}
		if o, ok := objects[r.URL.Path]; ok {
			_, _ = w.Write(o)
			return
		}
		refuse(http.StatusNotFound, "NotFound")
	})
}

// get is one GET /call with no Authorization header.
func (p *publicPage1334) get(target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	p.serve.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func pageCall1334(apiVersion, resource, name string, more url.Values) string {
	q := url.Values{"apiVersion": {apiVersion}, "resource": {resource}, "namespace": {pageNS1334}, "name": {name}}
	for k, v := range more {
		q[k] = v
	}
	return "/call?" + q.Encode()
}

// granted1334 is the i-th of the page's eleven objects, asked for with more.
func granted1334(i int, more url.Values) (target, name string) {
	if i%11 == 10 {
		return pageCall1334(pageActions1334, "restactions", "rows", more), "rows"
	}
	name = fmt.Sprintf("p%d", i%11)
	return pageCall1334(pageWidgets1334, "panels", name, more), name
}

// invented1334 is a request that no two i make alike: for something nobody serves, for
// something the page doesn't hold, or, with the name of what it is, for a granted object
// with numbers and extras of its own.
func invented1334(i int) (target, granted string) {
	n := fmt.Sprint(i)
	switch i % 8 {
	case 0:
		return pageCall1334("v1", "things"+n, "x", nil), ""
	case 1:
		return pageCall1334(pageWidgets1334, "things"+n, "p1", nil), ""
	case 2:
		return pageCall1334(pagePanels1334.Group+"/v"+n, "panels", "p1", nil), ""
	case 3:
		return pageCall1334("g"+n+".example/v1", "things", "x", nil), ""
	case 4:
		return pageCall1334(pageWidgets1334, "panels", "nope"+n, nil), ""
	case 5:
		return pageCall1334(pageActions1334, "restactions", "nope"+n, nil), ""
	case 6:
		return granted1334(i/8, url.Values{"page": {n}, "perPage": {fmt.Sprint(i%97 + 1)}})
	default:
		if i/8%11 == 10 { // a RESTAction called directly uses every extra
			return granted1334(i/8, url.Values{"page": {n}})
		}
		return granted1334(i/8, url.Values{"perPage": {n}, "extras": {`{"k` + n + `":"` + n + `"}`}})
	}
}

// kept1334 is what the process holds.
type kept1334 struct {
	cells, diagnostic, lists, answers, informers int
	edges, coordinates                           int64
}

func (p *publicPage1334) kept() kept1334 {
	cells, _ := cache.FallthroughCellsSnapshot()
	diagnostic, _ := cache.CacheDiagnosticCellsSnapshot()
	deps := cache.Deps().Stats()
	return kept1334{cells: len(cells), diagnostic: len(diagnostic), lists: len(credhttp.ResolveCollectionLists()),
		answers: len(cache.ResolvedCache().KeysForTest()), informers: p.rw.RegisteredCount(),
		edges: deps.TotalRecords, coordinates: deps.Coordinates}
}

// goroutines waits until no more than limit run, and returns how many do. Connections are
// closed first.
func (p *publicPage1334) goroutines(limit int, wait time.Duration) int {
	least := int(^uint(0) >> 1)
	for deadline := time.Now().Add(wait); ; time.Sleep(20 * time.Millisecond) {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
		p.api.CloseClientConnections()
		least = min(least, runtime.NumGoroutine())
		if least <= limit || time.Now().After(deadline) {
			return least
		}
	}
}

func TestIssue1334_PublicPage_InventedRequestsLeaveNothing(t *testing.T) {
	p := newPublicPage1334(t)
	p.start()
	p.watch(t, pagePanels1334)

	plain := map[string]string{}
	for range 2 { // the first computes the answers, the second reads them
		for i := range 11 {
			target, name := granted1334(i, nil)
			rec := p.get(target)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), name) {
				t.Fatalf("SETUP: %s: %d %.300s", name, rec.Code, rec.Body.String())
			}
			plain[name] = rec.Body.String()
		}
	}
	if !strings.Contains(plain["p0"], "title of p0: one two") {
		t.Fatalf("SETUP: p0 doesn't show its RESTAction's rows: %.300s", plain["p0"])
	}
	ask := func(i int) {
		t.Helper()
		target, granted := invented1334(i)
		rec := p.get(target)
		if granted == "" {
			if rec.Code == http.StatusOK {
				t.Fatalf("%s is served: %.300s", target, rec.Body.String())
			}
			return
		}
		if rec.Code != http.StatusOK || rec.Body.String() != plain[granted] {
			t.Fatalf("RED: %s isn't the answer of %s: %d %.300s", target, granted, rec.Code, rec.Body.String())
		}
		if out := rec.Header().Get(dispatchers.ServeOutcomeHeader); out != "fresh" {
			t.Fatalf("RED: %s was computed (%q): it must be the stored answer of %s", target, out, granted)
		}
	}
	const first, many = 1_000_000, 4000
	for i := first; i < first+200; i++ { // what a first request of each shape builds stays out of the count
		ask(i)
	}
	time.Sleep(200 * time.Millisecond)
	before, running := p.kept(), p.goroutines(0, 2*time.Second)
	for i := range many {
		ask(i)
	}
	if after := p.kept(); after != before {
		t.Errorf("RED: after %d requests without a token the process holds\n%+v, before\n%+v", many, after, before)
	}
	if n := p.goroutines(running, 15*time.Second); n > running {
		t.Errorf("RED: %d goroutines after %d requests without a token, %d before", n, many, running)
	}
	if before.answers == 0 || before.cells == 0 || before.edges == 0 {
		t.Errorf("CONTROL: nothing was counted: %+v", before)
	}
}

func TestIssue1334_PublicPage_InformerNotReady(t *testing.T) {
	p := newPublicPage1334(t)
	informers := p.rw.RegisteredCount()
	for round := range 3 {
		for i := range 11 {
			target, name := granted1334(i, url.Values{"page": {fmt.Sprint(round + 1)}, "perPage": {"5"}})
			rec := p.get(target)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), name) {
				t.Fatalf("RED: %s isn't served while its type isn't in memory: %d %.300s", name, rec.Code, rec.Body.String())
			}
		}
		for i := range 40 {
			if target, granted := invented1334(i); granted == "" && p.get(target).Code == http.StatusOK {
				t.Fatalf("%s is served", target)
			}
		}
	}
	if p.rw.IsServable(pagePanels1334) {
		t.Fatal("SETUP: the widgets' type is in memory already, so this test shows nothing")
	}
	if !p.rw.IsRegistered(pagePanels1334) || p.rw.RegisteredCount() != informers+1 {
		t.Fatalf("RED: %d informers, want the %d and the one of the page's widgets", p.rw.RegisteredCount(), informers)
	}
	p.start()
	p.watch(t, pagePanels1334)
	target, name := granted1334(0, nil)
	if rec := p.get(target); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "title of p0: one two") {
		t.Fatalf("RED: %s, once in memory: %d %.300s", name, rec.Code, rec.Body.String())
	}
}
