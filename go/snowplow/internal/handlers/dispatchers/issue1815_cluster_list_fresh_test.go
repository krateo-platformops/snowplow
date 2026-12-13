// issue1815_cluster_list_fresh_test.go — #1815: a list stage's answer stays
// fresh after objects are added or updated in other namespaces, and a
// namespaced iterated stage answers exactly its item's namespace.
//
// THE DEFECTS (#1815, consumer's diagnostics A/B on 1.12.90).
//  1. Wrong scope: the cluster-list collapse replaced an iterator stage's
//     per-namespace LISTs with ONE cluster-scope LIST and never narrowed back
//     to each item's namespace.
//  2. A frozen cluster-wide cell: the boot prewarm and the collapse wrote the
//     cluster-wide content cell as a PLAIN entry routed to the refresher's
//     cluster_list tier, which no insert woke. On an idle pool its refresh
//     never ran; the cell was served at its boot contents for minutes.
//
// THE HARNESS — production code end to end except the apiserver:
//   - a cache-on ResourceWatcher over a dynamic fake (objects carry real
//     resourceVersions; the fake lists and watches them like the apiserver);
//   - the published RBAC snapshot: a broad user with cluster-wide `list` on
//     the GVR (ClusterRoleBinding), a narrow user with `list` in team-a only;
//   - the writers of the cluster-wide cell (i1815BootWarm, i1815CollapseWarm —
//     the one file that names a writer);
//   - the REAL refresher (StartRefresher, production parallelism and rate
//     floor) running the production refresh closure (resolveAndPopulateL1),
//     started BEFORE any event so its pool is idle when the mark arrives;
//   - customers are restapi.Resolve calls under their own identity;
//   - every apiserver dial lands on a counting httptest server.
//
// ARMS
//
//	(a) ADD in another namespace → the next resolves return it (iterated
//	    stage and direct cluster-scope stage).
//	(b) UPDATE of an existing object → its new resourceVersion is served.
//	(c) the event dirty-marks the cluster-wide cell ITSELF (an edge under
//	    it; the refresher's dirty hook sees that key, resident, so it is
//	    enqueued) and the cell's serve identity moves, not only the final
//	    output.
//	(d) an iterated namespaced stage returns only its item's namespace.
//	(e) a direct cluster-scope LIST stage shows the same freshness as (a)
//	    and (b), whichever writer filled the cluster-wide cell first:
//	    (e1) a COLLAPSE-written cell: an iterated stage resolves first
//	         (TestIssue1815_E1_…; the writer is i1815CollapseWarm);
//	    (e3) a PREWARM-written cell: the RESTAction with a LITERAL
//	         cluster-scope LIST is present at boot and the boot prewarm writes
//	         the cell (TestIssue1815_A_C_E_… for an ADD, TestIssue1815_B_E_…
//	         for an UPDATE; the writer is i1815BootWarm);
//	    (e2) CONTROL: the direct stage fills the cell itself first
//	         (TestIssue1815_E2_…). GREEN on main too, and must stay green.
//	(f) per-caller RBAC narrowing still applies on the shared identity-free
//	    cells: the narrow user never sees team-b.
//	(h) DELETE of an object: the next resolves no longer return it (direct
//	    and iterated stage).
//
// Every arm that boots (warm) first checks the boot-written cluster-wide cell
// is an incremental list cell (#1815 2b), before any customer request.
//
// Every arm also asserts ZERO apiserver dials: with the GVR servable the per-
// item path is served from the informer-backed content cells.
package dispatchers

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/workclass"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

var i1815GVR = schema.GroupVersionResource{Group: "gizmos.krateo.io", Version: "v1", Resource: "widgets"}

var i1815RAGVR = schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}

// i1815FooGVR is a type nothing in the harness registers: its informer starts
// only when something first reads it (the S-A arms, third review).
var i1815FooGVR = schema.GroupVersionResource{Group: "x.example", Version: "v1", Resource: "foos"}

// i1815BarGVR is a second type nothing registers, in the same group/version.
var i1815BarGVR = schema.GroupVersionResource{Group: "x.example", Version: "v1", Resource: "bars"}

// i1815ZedGVR is a third type nothing registers, in another group.
var i1815ZedGVR = schema.GroupVersionResource{Group: "y.example", Version: "v1", Resource: "zeds"}

const (
	i1815Broad  = "i1815-broad"
	i1815Narrow = "i1815-narrow"
	// i1815Bound is the customer-seen staleness bound the arms allow: the
	// freshness target, 1 s. An incremental list cell drains the informer's
	// pending events at read time, so a change is served by the next read
	// once the informer holds it; the defect is unbounded (minutes).
	i1815Bound = 1 * time.Second
)

type i1815Harness struct {
	dyn   *dynamicfake.FakeDynamicClient
	srv   *httptest.Server
	dials atomic.Int64
	ep    endpoints.Endpoint

	dialMu  sync.Mutex
	dialLog []string // "METHOD path?query work-class=…", for the failure message
}

func i1815Widget(ns, name, rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gizmos.krateo.io/v1", "kind": "Widget",
		"metadata": map[string]any{"namespace": ns, "name": name, "resourceVersion": rv},
		"spec":     map[string]any{"v": rv},
	}}
}

const (
	i1815SANS   = "i1815-system"
	i1815SAName = "i1815-snowplow"
)

// i1815SAToken is an unsigned SA JWT whose sub is snowplow's ServiceAccount
// (only sub is read: phase1SAUsername).
func i1815SAToken() string {
	enc := base64.RawURLEncoding
	hdr := enc.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	body := enc.EncodeToString([]byte(`{"sub":"system:serviceaccount:` + i1815SANS + `:` + i1815SAName + `","iss":"kubernetes/serviceaccount"}`))
	return hdr + "." + body + "." + enc.EncodeToString([]byte("sig"))
}

func newI1815Harness(t *testing.T) *i1815Harness {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	cache.ResetRefresherForTest()
	t.Cleanup(func() {
		cache.ResetRefresherForTest()
		cache.ResetDepsForTest()
		cache.ResetResolvedCacheForTest()
	})
	h := &i1815Harness{}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.dials.Add(1)
		h.dialMu.Lock()
		h.dialLog = append(h.dialLog, r.Method+" "+r.URL.RequestURI()+" work-class="+r.Header.Get(workclass.Header))
		h.dialMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"apiVersion":"gizmos.krateo.io/v1","kind":"WidgetList","metadata":{"resourceVersion":"1"},"items":[]}`)
	}))
	t.Cleanup(h.srv.Close)
	h.ep = endpoints.Endpoint{ServerURL: h.srv.URL, Token: i1815SAToken()}

	rbacGroup := "rbac.authorization.k8s.io"
	seed := []runtime.Object{
		i1815Widget("team-a", "widget-a", "10"),
		&rbacv1.ClusterRole{
			TypeMeta:   metav1.TypeMeta{APIVersion: rbacGroup + "/v1", Kind: "ClusterRole"},
			ObjectMeta: metav1.ObjectMeta{Name: "i1815-lister", ResourceVersion: "1"},
			Rules: []rbacv1.PolicyRule{
				{APIGroups: []string{i1815GVR.Group}, Resources: []string{i1815GVR.Resource}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{i1815FooGVR.Group}, Resources: []string{i1815FooGVR.Resource, i1815BarGVR.Resource}, Verbs: []string{"get", "list", "watch"}},
			},
		},
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: rbacGroup + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "i1815-broad", ResourceVersion: "1"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacGroup, Name: i1815Broad}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacGroup, Kind: "ClusterRole", Name: "i1815-lister"},
		},
		&rbacv1.RoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: rbacGroup + "/v1", Kind: "RoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "i1815-narrow", Namespace: "team-a", ResourceVersion: "1"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacGroup, Name: i1815Narrow}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacGroup, Kind: "ClusterRole", Name: "i1815-lister"},
		},
		// snowplow's own ServiceAccount (the refresher's identity) lists too.
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: rbacGroup + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "i1815-sa", ResourceVersion: "1"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: i1815SAName, Namespace: i1815SANS}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacGroup, Kind: "ClusterRole", Name: "i1815-lister"},
		},
	}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		i1815GVR: "WidgetList",
		{Group: rbacGroup, Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: rbacGroup, Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	}
	// A RESTAction object a resolve:true stage can name (the literal-warm
	// arms); its own informer is registered only if something lists it.
	listKinds[i1815RAGVR] = "RESTActionList"
	seed = append(seed, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": i1815RAGVR.Group + "/" + i1815RAGVR.Version, "kind": "RESTAction",
		"metadata": map[string]any{"namespace": "default", "name": "i1815-inner", "resourceVersion": "5"},
		"spec":     map[string]any{"api": []any{map[string]any{"name": "z", "path": "/apis/gizmos.krateo.io/v1/namespaces/team-z/widgets"}}},
	}})
	// A Foo, of a type nothing registers until it is first read.
	listKinds[i1815FooGVR] = "FooList"
	seed = append(seed, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": i1815FooGVR.Group + "/" + i1815FooGVR.Version, "kind": "Foo",
		"metadata": map[string]any{"namespace": "team-a", "name": "foo-a", "resourceVersion": "7"},
	}})
	listKinds[i1815ZedGVR] = "ZedList"
	seed = append(seed, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": i1815ZedGVR.Group + "/" + i1815ZedGVR.Version, "kind": "Zed",
		"metadata": map[string]any{"namespace": "team-a", "name": "zed-a", "resourceVersion": "9"},
	}})
	listKinds[i1815BarGVR] = "BarList"
	seed = append(seed, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": i1815BarGVR.Group + "/" + i1815BarGVR.Version, "kind": "Bar",
		"metadata": map[string]any{"namespace": "team-a", "name": "bar-a", "resourceVersion": "8"},
	}})
	h.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), h.dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(rw.Stop)
	if _, syncCh := rw.EnsureResourceType(i1815GVR); syncCh != nil {
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("widgets informer did not sync")
		}
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("RBAC publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	if store := cache.ResolvedCache(); store != nil {
		cache.Deps().SetStore(store)
	} else {
		t.Skip("resolved cache disabled in this environment")
	}
	return h
}

// startRefresher runs the production refresh closure on the real pool and
// returns once every worker is idle (no tier has work).
func (h *i1815Harness) startRefresher(t *testing.T) {
	t.Helper()
	saEP := h.ep
	saRC := &rest.Config{Host: h.srv.URL}
	fn := func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, &saEP, saRC)
	}
	for _, class := range []string{"restactions", "widgets", cache.CacheEntryClassApistage, cache.CacheEntryClassWidgetContent, cache.CacheEntryClassRAFullList} {
		cache.RegisterRefreshFunc(class, fn)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cache.StartRefresher(ctx)
	t.Cleanup(func() { cancel(); cache.ResetRefresherForTest() })
	base := cache.RefresherWorkSnapshot()
	if _, err := cache.WaitRefresherQuiescentForTest(base, 5*time.Second); err != nil {
		t.Fatalf("refresher never idle: %v", err)
	}
}

func (h *i1815Harness) ctx(user string) context.Context {
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}))
	ep := h.ep
	ep.Token = ""
	return cache.WithInternalEndpoint(ctx, &ep)
}

// The two stage shapes of #1815.
func i1815DirectStage() *templates.API {
	return &templates.API{Name: "all", Verb: ptr.To("GET"), Path: "/apis/gizmos.krateo.io/v1/widgets"}
}

func i1815IterStage(nss ...string) *templates.API {
	elems := make([]string, 0, len(nss))
	for _, ns := range nss {
		elems = append(elems, fmt.Sprintf(`{"ns":%q}`, ns))
	}
	return &templates.API{
		Name: "per", Verb: ptr.To("GET"),
		Path:      `${ "/apis/gizmos.krateo.io/v1/namespaces/" + .ns + "/widgets" }`,
		DependsOn: &templates.Dependency{Iterator: ptr.To("[" + strings.Join(elems, ",") + "]")},
	}
}

func i1815RA(stages ...*templates.API) *templates.RESTAction {
	ra := &templates.RESTAction{}
	ra.Name, ra.Namespace = "i1815-ra", "default"
	ra.Spec.API = stages
	return ra
}

// resolve runs one customer resolve of a single stage and returns the objects
// it was served, as "ns/name@rv".
func (h *i1815Harness) resolve(t *testing.T, user string, stage *templates.API) []string {
	t.Helper()
	dict := restapi.Resolve(h.ctx(user), restapi.ResolveOptions{
		RC: &rest.Config{Host: h.srv.URL}, Items: []*templates.API{stage},
		RESTActionNamespace: "default", RESTActionName: "i1815-ra",
	})
	return i1815Objects(dict[stage.Name])
}

func i1815Objects(v any) []string {
	seen := map[string]bool{}
	var walk func(any)
	walk = func(x any) {
		switch xx := x.(type) {
		case map[string]any:
			if md, ok := xx["metadata"].(map[string]any); ok {
				ns, _ := md["namespace"].(string)
				name, _ := md["name"].(string)
				if name != "" {
					rv, _ := md["resourceVersion"].(string)
					seen[ns+"/"+name+"@"+rv] = true
				}
			}
			for _, vv := range xx {
				walk(vv)
			}
		case []any:
			for _, e := range xx {
				walk(e)
			}
		}
	}
	walk(v)
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func i1815Has(objs []string, want string) bool {
	for _, o := range objs {
		if o == want {
			return true
		}
	}
	return false
}

// awaitServed polls the customer resolve until it is served want, or fails at
// the bound with the last answer.
func (h *i1815Harness) awaitServed(t *testing.T, arm, user string, stage *templates.API, want string) {
	t.Helper()
	deadline := time.Now().Add(i1815Bound)
	var last []string
	for time.Now().Before(deadline) {
		last = h.resolve(t, user, stage)
		if i1815Has(last, want) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("RED #1815 %s: %s was not served %s within %s after the change — last answer %v",
		arm, stage.Name, want, i1815Bound, last)
}

func (h *i1815Harness) create(t *testing.T, ns, name, rv string) {
	t.Helper()
	if _, err := h.dyn.Resource(i1815GVR).Namespace(ns).Create(context.Background(), i1815Widget(ns, name, rv), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create %s/%s: %v", ns, name, err)
	}
}

// held waits until the process watcher's informer holds ns/name at rv, so a
// boot warm that follows reads it (a bound, never a sleep).
func (h *i1815Harness) held(t *testing.T, ns, name, rv string) {
	t.Helper()
	deadline := time.Now().Add(i1815Bound)
	for {
		if rw := cache.Global(); rw != nil {
			items, _ := rw.ListObjectsServable(context.Background(), i1815GVR, ns)
			for _, it := range items {
				if it.GetName() == name && it.GetResourceVersion() == rv {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("setup: the informer never held %s/%s@%s within %s", ns, name, rv, i1815Bound)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (h *i1815Harness) update(t *testing.T, ns, name, rv string) {
	t.Helper()
	if _, err := h.dyn.Resource(i1815GVR).Namespace(ns).Update(context.Background(), i1815Widget(ns, name, rv), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update %s/%s: %v", ns, name, err)
	}
}

func (h *i1815Harness) delete(t *testing.T, ns, name string) {
	t.Helper()
	if err := h.dyn.Resource(i1815GVR).Namespace(ns).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete %s/%s: %v", ns, name, err)
	}
}

// awaitGone polls the customer resolve until gone is no longer served, or
// fails at the bound with the last answer.
func (h *i1815Harness) awaitGone(t *testing.T, arm, user string, stage *templates.API, gone string) {
	t.Helper()
	deadline := time.Now().Add(i1815Bound)
	var last []string
	for time.Now().Before(deadline) {
		last = h.resolve(t, user, stage)
		if !i1815Has(last, gone) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("RED #1815 %s: %s still served %s %s after its delete — last answer %v",
		arm, stage.Name, gone, i1815Bound, last)
}

func (h *i1815Harness) noDials(t *testing.T) {
	t.Helper()
	if n := h.dials.Load(); n != 0 {
		h.dialMu.Lock()
		dials := append([]string(nil), h.dialLog...)
		h.dialMu.Unlock()
		t.Fatalf("#1815: %d apiserver dials — with the GVR servable every list must be served from the informer-backed content cells: %v", n, dials)
	}
}

func i1815ClusterCellKey() string {
	return cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           i1815GVR.Group, Version: i1815GVR.Version, Resource: i1815GVR.Resource,
	})
}

// i1815AssertClusterCellIncremental is #1815 2b's check (and S1's): the cluster-wide cell is
// resident and is an incremental list cell, before any customer request.
func i1815AssertClusterCellIncremental(t *testing.T, arm string) {
	t.Helper()
	e, ok := cache.ResolvedCache().GetNoTouch(i1815ClusterCellKey())
	if !ok || e == nil {
		t.Fatalf("RED #1815 %s: after the boot warm the cluster-wide cell of the literal LIST stage is not resident — "+
			"the first customer pays a full informer fill", arm)
	}
	if e.ListCell() == nil {
		t.Fatalf("#1815 %s: after the boot warm the cluster-wide cell is a plain entry, not an incremental list cell", arm)
	}
}

// warm boots the harness: the boot warm of the cluster-wide cell, then the
// refresher pool, idle.
func (h *i1815Harness) warm(t *testing.T) {
	t.Helper()
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "system:serviceaccount:" + i1815SANS + ":" + i1815SAName}))
	ctx = cache.WithInternalEndpoint(ctx, &h.ep)
	i1815BootWarm(t, ctx, i1815RA(i1815DirectStage()), h.ep)
	i1815AssertClusterCellIncremental(t, "(2b) boot warm")
	h.bootDialsAreDiscoveryOnly(t)
	h.startRefresher(t)
}

// bootDialsAreDiscoveryOnly checks what the boot warm sent to the apiserver,
// then zeroes the count, so each arm's noDials judges the customer serves.
//
// The boot writer resolves the RESTAction on a background driver carrying the
// ServiceAccount's REST config, so the resolver's lazy register
// (lazyRegisterInnerCallPaths → cache.DiscoverGroupResources) makes its
// discovery hop for the stage's group — production behaviour for every
// own-cluster stage on a background driver (#1017 R5). That hop reads the
// group list (GET /api, GET /apis) through a process-wide memoised discovery
// client, so only the first boot warm of a test binary sends it. It is not a
// LIST and reads no object: allowed. Any other boot dial fails the arm.
func (h *i1815Harness) bootDialsAreDiscoveryOnly(t *testing.T) {
	t.Helper()
	h.dialMu.Lock()
	defer h.dialMu.Unlock()
	for _, d := range h.dialLog {
		if !strings.HasPrefix(d, "GET /api?") && !strings.HasPrefix(d, "GET /apis?") {
			t.Fatalf("#1815: the boot warm dialled the apiserver for more than discovery: %v", h.dialLog)
		}
	}
	h.dialLog = nil
	h.dials.Store(0)
}

// (a) + (c) + (e) — ADD in another namespace, through the direct cluster-scope
// stage after a boot-written cell, with the mark and the re-population.
func TestIssue1815_A_C_E_DirectStageServesAnAddInAnotherNamespace(t *testing.T) {
	h := newI1815Harness(t)
	h.warm(t)
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("precondition: first answer %v lacks team-a/widget-a@10", got)
	}
	key := i1815ClusterCellKey()
	store := cache.ResolvedCache()
	seq0, bseq0, live := store.CellServeIdentity(key)
	if !live {
		t.Fatalf("precondition: the cluster-wide cell is not resident after the first serve")
	}
	hasEdge := false
	for _, dk := range cache.Deps().EdgesUnder(key) {
		if dk.GVR == i1815GVR && dk.Namespace == "" && dk.Name == "*" {
			hasEdge = true
		}
	}
	if !hasEdge {
		t.Fatalf("(c) the cluster-wide cell holds no (gvr, \"\", \"*\") edge: %v", cache.Deps().EdgesUnder(key))
	}
	// (c) the refresher's dirty hook, for THIS key: called once per dirty mark
	// with the key and its residency (a resident key is enqueued).
	var markedResident atomic.Bool
	t.Cleanup(cache.SetRefreshHookResidencyCheckedHookForTest(func(l1Key string, resident bool) {
		if l1Key == key && resident {
			markedResident.Store(true)
		}
	}))

	h.create(t, "team-b", "widget-b", "20")
	h.awaitServed(t, "(a)/(e) ADD", i1815Broad, i1815DirectStage(), "team-b/widget-b@20")

	deadline := time.Now().Add(i1815Bound)
	for !markedResident.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !markedResident.Load() {
		t.Fatalf("(c) the ADD never dirty-marked the cluster-wide cell itself (no resident dirty mark of its key within %s)", i1815Bound)
	}
	seq1, bseq1, live := store.CellServeIdentity(key)
	if !live || (seq1 == seq0 && bseq1 == bseq0) {
		t.Fatalf("(c) the cluster-wide cell was not re-populated: serve identity (%d,%d) → (%d,%d), live %v",
			seq0, bseq0, seq1, bseq1, live)
	}
	h.noDials(t)
}

// (b) + (e) — UPDATE of an existing object through the direct stage.
func TestIssue1815_B_E_DirectStageServesAnUpdate(t *testing.T) {
	h := newI1815Harness(t)
	h.create(t, "team-b", "widget-b", "20")
	h.held(t, "team-b", "widget-b", "20")
	h.warm(t)
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-b/widget-b@20") {
		t.Fatalf("precondition: first answer %v lacks team-b/widget-b@20", got)
	}
	h.update(t, "team-b", "widget-b", "21")
	h.awaitServed(t, "(b)/(e) UPDATE", i1815Broad, i1815DirectStage(), "team-b/widget-b@21")
	h.noDials(t)
}

// (a) + (b) — the iterated stage over a namespace whose objects change after
// the boot warm sees the ADD and the UPDATE.
func TestIssue1815_A_B_IteratedStageServesAddAndUpdate(t *testing.T) {
	h := newI1815Harness(t)
	h.warm(t)
	stage := i1815IterStage("team-a", "team-b")
	if got := h.resolve(t, i1815Broad, stage); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("precondition: first answer %v lacks team-a/widget-a@10", got)
	}
	h.create(t, "team-b", "widget-b", "20")
	h.awaitServed(t, "(a) ADD", i1815Broad, stage, "team-b/widget-b@20")
	h.update(t, "team-b", "widget-b", "21")
	h.awaitServed(t, "(b) UPDATE", i1815Broad, stage, "team-b/widget-b@21")
	h.noDials(t)
}

// (d) — an iterated namespaced stage returns exactly its items' namespaces,
// whatever the breadth of the caller's grant.
func TestIssue1815_D_IteratedStageReturnsOnlyItsItemsNamespace(t *testing.T) {
	h := newI1815Harness(t)
	h.create(t, "team-b", "widget-b", "20")
	h.held(t, "team-b", "widget-b", "20")
	h.warm(t)
	got := h.resolve(t, i1815Broad, i1815IterStage("team-a"))
	if !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("(d) precondition: %v lacks team-a/widget-a@10", got)
	}
	for _, o := range got {
		if !strings.HasPrefix(o, "team-a/") {
			t.Fatalf("RED #1815 (d): the stage iterates namespace team-a only, and was served %v — "+
				"the cluster-list collapse answered with every namespace the caller may list", got)
		}
	}
	h.noDials(t)
}

// (f) — per-caller RBAC narrowing on the shared identity-free cells: the
// narrow user (list in team-a only) is never served team-b, the broad user
// sharing the same cells is.
func TestIssue1815_F_PerCallerNarrowingOnSharedCells(t *testing.T) {
	h := newI1815Harness(t)
	h.create(t, "team-b", "widget-b", "20")
	h.held(t, "team-b", "widget-b", "20")
	h.warm(t)
	stage := i1815IterStage("team-a", "team-b")
	broad := h.resolve(t, i1815Broad, stage)
	if !i1815Has(broad, "team-b/widget-b@20") || !i1815Has(broad, "team-a/widget-a@10") {
		t.Fatalf("(f) precondition: the broad user was served %v", broad)
	}
	narrow := h.resolve(t, i1815Narrow, stage)
	if !i1815Has(narrow, "team-a/widget-a@10") {
		t.Fatalf("(f) the narrow user lost its own namespace: %v", narrow)
	}
	for _, o := range narrow {
		if strings.HasPrefix(o, "team-b/") {
			t.Fatalf("(f) LEAK: the narrow user (list in team-a only) was served %v", narrow)
		}
	}
	h.noDials(t)
}

// (g) — what makes option B safe for load (#1815): with the GVR servable, an
// iterated stage's per-item LISTs are served from INCREMENTAL per-namespace
// content cells (cache.ListCell, kept current by informer deltas) and dial the
// apiserver zero times, however many resolves run.
func TestIssue1815_G_PerItemServedFromIncrementalPerNamespaceCells(t *testing.T) {
	h := newI1815Harness(t)
	h.create(t, "team-b", "widget-b", "20")
	h.held(t, "team-b", "widget-b", "20")
	h.warm(t)
	stage := i1815IterStage("team-a", "team-b")
	for i := 0; i < 5; i++ {
		got := h.resolve(t, i1815Broad, stage)
		if !i1815Has(got, "team-a/widget-a@10") || !i1815Has(got, "team-b/widget-b@20") {
			t.Fatalf("(g) resolve %d served %v", i, got)
		}
	}
	store := cache.ResolvedCache()
	for _, ns := range []string{"team-a", "team-b"} {
		key := cache.ComputeKey(cache.ResolvedKeyInputs{
			CacheEntryClass: cache.CacheEntryClassApistage,
			Group:           i1815GVR.Group, Version: i1815GVR.Version, Resource: i1815GVR.Resource,
			Namespace: ns,
		})
		e, ok := store.GetNoTouch(key)
		if !ok || e == nil {
			t.Fatalf("RED #1815 (g): no per-namespace content cell for %s — the per-item LIST was not served from its own cell", ns)
		}
		if e.ListCell() == nil {
			t.Fatalf("(g) the per-namespace cell for %s is a plain entry, not an incremental list cell", ns)
		}
	}
	h.noDials(t)
}

// (e1) — a direct cluster-scope LIST stage after a COLLAPSE-written
// cluster-wide cell: an iterated stage over the same GVR resolves first (on
// main its collapse writes the cell), then the direct stage reads it; an ADD
// in another namespace must reach the next resolves.
func TestIssue1815_E1_DirectStageAfterACollapseWrittenCell(t *testing.T) {
	h := newI1815Harness(t)
	h.startRefresher(t)
	i1815CollapseWarm(t, h)
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("precondition: first answer %v lacks team-a/widget-a@10", got)
	}
	h.create(t, "team-b", "widget-b", "20")
	h.awaitServed(t, "(e1) ADD after a collapse-written cell", i1815Broad, i1815DirectStage(), "team-b/widget-b@20")
	h.update(t, "team-b", "widget-b", "21")
	h.awaitServed(t, "(e1) UPDATE after a collapse-written cell", i1815Broad, i1815DirectStage(), "team-b/widget-b@21")
	h.noDials(t)
}

// (e2) — CONTROL: the direct cluster-scope LIST stage fills the cluster-wide
// cell itself (no boot warm, no iterated stage before it). The content fill
// anchors an incremental list cell, so this is GREEN on main as well — the
// outside measurement on 1.12.90 saw exactly this — and must stay green.
func TestIssue1815_E2_DirectStageThatFillsFirstStaysFresh_Control(t *testing.T) {
	h := newI1815Harness(t)
	h.startRefresher(t)
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("precondition: first answer %v lacks team-a/widget-a@10", got)
	}
	h.create(t, "team-b", "widget-b", "20")
	h.awaitServed(t, "(e2) ADD, direct fill first", i1815Broad, i1815DirectStage(), "team-b/widget-b@20")
	h.update(t, "team-b", "widget-b", "21")
	h.awaitServed(t, "(e2) UPDATE, direct fill first", i1815Broad, i1815DirectStage(), "team-b/widget-b@21")
	h.noDials(t)
}

// (h) — DELETE of an object in another namespace after the boot warm: the
// direct cluster-scope stage and the iterated stage stop returning it.
func TestIssue1815_H_DeleteIsServed(t *testing.T) {
	h := newI1815Harness(t)
	h.create(t, "team-b", "widget-b", "20")
	h.held(t, "team-b", "widget-b", "20")
	h.warm(t)
	iter := i1815IterStage("team-a", "team-b")
	for _, stage := range []*templates.API{i1815DirectStage(), iter} {
		if got := h.resolve(t, i1815Broad, stage); !i1815Has(got, "team-b/widget-b@20") || !i1815Has(got, "team-a/widget-a@10") {
			t.Fatalf("precondition: %s first answer %v", stage.Name, got)
		}
	}
	h.delete(t, "team-b", "widget-b")
	h.awaitGone(t, "(h) DELETE", i1815Broad, i1815DirectStage(), "team-b/widget-b@20")
	h.awaitGone(t, "(h) DELETE", i1815Broad, iter, "team-b/widget-b@20")
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("(h) the delete took team-a/widget-a with it: %v", got)
	}
	h.noDials(t)
}
