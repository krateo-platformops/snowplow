package api

// s7_absence_1668_test.go — #1668: the S7 RESTAction (a GET stage on the
// caller's own ConfigMap, named by a digest of the username) through the real
// api.Resolve, with the informer holding the type:
//
//	leg 1  no grant            -> the read REACHES the apiserver, whose 403 is
//	                              recorded (a deny is never answered locally)
//	leg 2  grant, no object    -> a local 404, ZERO further apiserver requests
//	leg 3  object created      -> the object (served from the informer)
//
// The stage is dialled as the caller (no endpointRef) and continueOnError, so a
// 403 / 404 is recorded under errorKey as the #681 / #1080 canonical bodies. The
// exact-name dependency edge is recorded on every leg, so the create marks the
// cell. Both read sites (objects.Get, this resolver) answer through
// internal/absence.Decide; the last arm pins that this site holds no rule of its
// own.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/absence"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

type s7Absence struct {
	dyn   *dynamicfake.FakeDynamicClient
	rw    *cache.ResourceWatcher
	srv   *httptest.Server
	reqs  *atomic.Int64
	l1Key string
	name  string
}

func newS7Absence(t *testing.T) *s7Absence {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	a := &s7Absence{reqs: &atomic.Int64{}, name: "dashboard-" + s7Hash, l1Key: "L1-s7-absence-1668"}
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.reqs.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"configmaps is forbidden"}`))
	}))
	t.Cleanup(a.srv.Close)

	kinds := dispatchTestListKinds()
	kinds[cmGVR677] = "ConfigMapList"
	// Another user's grant, so the RBAC informers hold something before alice's
	// arrives (an empty RBAC store is not a snapshot a grant can be read from).
	a.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dispatchTestScheme(), kinds,
		&rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"}, ObjectMeta: metav1.ObjectMeta{Name: "other"}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"get"}}}},
		&rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"}, ObjectMeta: metav1.ObjectMeta{Namespace: "x", Name: "other"},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: "bob"}},
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "other"}})
	a.startWatcher(t)
	t.Cleanup(func() { a.rw.Stop(); time.Sleep(50 * time.Millisecond) })

	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(s7User) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, s7User),
			Data: map[string][]byte{"server-url": []byte(a.srv.URL), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	absence.ResetForTest()
	return a
}

// startWatcher builds the watcher over a.dyn: its RBAC informers and the
// configmaps informer synced, the RBAC snapshot published, installed as the
// process watcher. A grant is a new watcher over the same tracker (the dynamic
// fake delivers RBAC to its informers by LIST; a live watch of it is not what
// this arm is about).
func (a *s7Absence) startWatcher(t *testing.T) {
	t.Helper()
	rw, err := cache.NewResourceWatcher(context.Background(), a.dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	a.rw = rw
	if _, ch := rw.EnsureResourceType(cmGVR677); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("configmaps informer did not sync")
		}
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(wctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
}

func (a *s7Absence) resolve(t *testing.T) map[string]any {
	t.Helper()
	stage := &templates.API{
		Name: "layout", Verb: ptr.To(http.MethodGet),
		Path:            `${ "/api/v1/namespaces/` + s7Ns + `/configmaps/dashboard-" + (.username | sha256 | .[0:16]) }`,
		ContinueOnError: ptr.To(true), ErrorKey: ptr.To("layoutError"),
	}
	// Every resolve origin scopes its ctx (the /call middleware, the seed, the
	// refresher): the scope is also the resolve marker the get-miss reason rides on.
	ctx := cache.WithL1KeyContext(cache.WithFallthroughScope(ctxWithUser(s7User, "devs"), cache.ScopeBootPrewarmSeed), a.l1Key)
	return Resolve(ctx, ResolveOptions{
		RC: &rest.Config{Host: a.srv.URL}, AuthnNS: "krateo-system", Items: []*templates.API{stage},
		Extras:              map[string]any{"username": s7User},
		RESTActionNamespace: "krateo-system", RESTActionName: "layout",
	})
}

func (a *s7Absence) edge() cache.DepKey {
	return cache.DepKey{GVR: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Namespace: s7Ns, Name: a.name}
}

func (a *s7Absence) requireEdge(t *testing.T, leg string) {
	t.Helper()
	for _, e := range cache.Deps().EdgesUnder(a.l1Key) {
		if e == a.edge() {
			return
		}
	}
	t.Fatalf("%s: no dependency edge on %+v (edges %+v): a later CREATE would not mark the cell", leg, a.edge(), cache.Deps().EdgesUnder(a.l1Key))
}

func errBody1668(t *testing.T, dict map[string]any) string {
	t.Helper()
	b, err := json.Marshal(dict["layoutError"])
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func (a *s7Absence) grant(t *testing.T) {
	t.Helper()
	role := &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: "own-layout"},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}, ResourceNames: []string{a.name}}},
	}
	bind := &rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: s7Ns, Name: "own-layout"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: s7User}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "own-layout"},
	}
	// Typed objects through the tracker, as the watcher's own seed: the dynamic
	// fake's tracker holds RBAC as typed objects (an unstructured one breaks its LIST).
	if err := a.dyn.Tracker().Add(role); err != nil {
		t.Fatal(err)
	}
	if err := a.dyn.Tracker().Add(bind); err != nil {
		t.Fatal(err)
	}
	prev := a.rw
	a.startWatcher(t)
	prev.Stop()
}

func waitS7(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestS7Absence1668_ThroughResolve(t *testing.T) {
	a := newS7Absence(t)
	// Leg 1: no grant. A deny is never answered locally: the read reaches the
	// apiserver (here, its own 403), the same for an object that exists or not.
	dict := a.resolve(t)
	body := errBody1668(t, dict)
	if !strings.Contains(body, `"code":403`) || !strings.Contains(body, "Forbidden") {
		t.Fatalf("leg 1: want the canonical 403 under errorKey, got %s (dict %v)", body, dict)
	}
	if strings.Contains(body, s7User) {
		t.Fatalf("leg 1: the recorded body names the requester: %s", body)
	}
	if n := a.reqs.Load(); n == 0 {
		t.Fatalf("leg 1: the denied read must reach the apiserver, 0 requests made")
	}
	a.requireEdge(t, "leg 1 (403)")

	// Leg 2: the grant (by resourceNames), the object does not exist yet.
	a.grant(t)
	waitS7(t, "the grant to reach the evaluator", func() bool {
		cache.RebuildRBACSnapshotForTest(a.rw)
		return strings.Contains(errBody1668(t, a.resolve(t)), `"code":404`)
	})
	n0 := a.reqs.Load()
	body = errBody1668(t, a.resolve(t))
	if !strings.Contains(body, "NotFound") || !strings.Contains(body, `configmaps \"`+a.name+`\" not found`) {
		t.Fatalf("leg 2: want the canonical 404, got %s", body)
	}
	if n := a.reqs.Load(); n != n0 {
		t.Fatalf("leg 2: %d apiserver request(s) for the granted 404, want 0", n-n0)
	}
	a.requireEdge(t, "leg 2 (404)")

	// The create marks the cell through the exact-name edge, and the next
	// resolve serves the object.
	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": s7Ns, "name": a.name},
		"data":     map[string]any{"layout": "x"},
	}}
	if n := cache.Deps().OnAdd(a.edge().GVR, s7Ns, a.name); n != 1 {
		t.Fatalf("a CREATE of the missing object marked %d cells, want 1", n)
	}
	if _, err := a.dyn.Resource(cmGVR677).Namespace(s7Ns).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	waitS7(t, "the created object to be served", func() bool {
		got = a.resolve(t)
		return got["layout"] != nil
	})
	if b, _ := json.Marshal(got["layout"]); !strings.Contains(string(b), a.name) {
		t.Fatalf("leg 3: want the object, got %s", b)
	}
	// Not asserted on this leg: a read that missed the informer an instant before
	// the object reached it falls through to the apiserver (the shared decision
	// sees it present and stands down), which is the correct answer to a race.
	if s := absence.Snapshot(); s[absence.OutcomeDeniedDeferred] == 0 || s[absence.OutcomeNotFound] == 0 {
		t.Fatalf("both outcomes must be counted through the shared decision: %v", s)
	}
}

// The RA site holds no rule of its own: with the shared decision's evaluation
// forced to a fall-through (no namespace on a namespaced GVR), the stage dials
// exactly as before, and with it undecided for lack of an identity the same.
// A site that re-implemented any rule would answer here and make no request.
func TestS7Absence1668_SiteFollowsTheSharedDecision(t *testing.T) {
	a := newS7Absence(t)
	prev := absence.ScopeFn
	absence.ScopeFn = func(schema.GroupVersionResource) (bool, error) { return true, nil }
	t.Cleanup(func() { absence.ScopeFn = prev })
	stage := &templates.API{
		Name: "layout", Verb: ptr.To(http.MethodGet),
		Path:            `/api/v1/configmaps/` + a.name, // no namespace on a namespaced GVR
		ContinueOnError: ptr.To(true), ErrorKey: ptr.To("layoutError"),
	}
	ctx := cache.WithL1KeyContext(cache.WithFallthroughScope(ctxWithUser(s7User, "devs"), cache.ScopeBootPrewarmSeed), a.l1Key)
	_ = Resolve(ctx, ResolveOptions{
		RC: &rest.Config{Host: a.srv.URL}, AuthnNS: "krateo-system", Items: []*templates.API{stage},
		RESTActionNamespace: "krateo-system", RESTActionName: "layout",
	})
	if n := a.reqs.Load(); n == 0 {
		t.Fatalf("the shared decision falls through for a namespaced GVR with no namespace; the site must dial, made %d requests", n)
	}
	if s := absence.Snapshot(); s[absence.OutcomeDeniedDeferred]+s[absence.OutcomeNotFound] != 0 {
		t.Fatalf("a fall-through must not count: %v", s)
	}
}
