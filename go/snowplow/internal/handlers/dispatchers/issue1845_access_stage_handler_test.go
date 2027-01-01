package dispatchers

// issue1845_access_stage_handler_test.go — #1845: a RESTAction with an `access`
// stage (#1730: "may the caller <verb> <resource>?") through the REAL request
// handlers, and a widget that renders one.
//
// Real: the handlers fetch the CRs from the informer, run the dispatch RBAC gate,
// resolve, and store in the real L1. RBAC changes go through a dynamic client, the
// real RBAC informers and the real snapshot publish; no counter and no key is
// touched by hand.
//
// Not real: the API server (a fake dynamic client); the caller's identity, put on
// the request's context as the auth middleware would; the ServiceAccount's
// endpoint; the widget's CRD-schema validation (there is no CRD here); and
// /refreshes, whose connection the tabs of P model (a1845Tab).
//
// Every request's own apiserver is a server that answers 403 and counts: an
// access stage dials nothing, so the count stays 0 in every arm.
//
//	S  stored and subscribable: the first call is cold, stores its cell and
//	   carries the refresh key and class; the second is served from that cell;
//	   the key is the one /refreshes arms for the same coordinates.
//	P  the answer follows RBAC, by a push: a tab that only refetches when it is
//	   pushed reaches the new answer after each way a right can be given or taken
//	   away (binding added, deleted, its subjects edited; Role and ClusterRole
//	   rules edited; the group every signed-in user is in; a role created after
//	   its binding, and deleted).
//	R  a right taken away (binding deleted, role edited) after the answer was
//	   computed and before the handler decides to store it: the answer is not
//	   stored, and the next call says no. What this does NOT claim: that decision
//	   (identityClassDrift) and the write are two steps, so a change published
//	   between them leaves a yes in the store, under the old key. Nobody can be
//	   served it: the change moved the key of everyone it concerns, and no later
//	   state derives the old one again.
//	I  two people with different rights never share the answer; two with
//	   identical rights share one cell.
//	N  an iterator over namespaces answers one element per namespace, in order;
//	   an iterator with nothing in it is stored as [].
//	C  no namespace, and a namespace expression that renders empty, ask the
//	   CLUSTER-WIDE question: a grant in one namespace is a no. An expression
//	   that yields null asks about a namespace called "null".
//	O  resourceNames-scoped rules, per verb.
//	V  a write verb left on the stage: answered, never stored (as today).
//	B  the portal's own blueprints-list-state with its reviews rewritten as
//	   access stages is stored, for three kinds of caller.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const (
	a1845Portal     = "portal-1845"     // every caller: may read the CRs
	a1845Installers = "installers-1845" // the group the rights under test are given to
	a1845RA         = "may-install"
	a1845WidgetName = "install-button"
	a1845Wait       = 10 * time.Second
)

var (
	a1845CompDefs = schema.GroupVersionResource{Group: "core.krateo.io", Version: "v1alpha1", Resource: "compositiondefinitions"}
	a1845Results  = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: "results"}

	// ann and cat hold the same rights; ben never gets the installers' ones.
	a1845Ann = ident681{"ann-1845", []string{a1845Portal, a1845Installers}}
	a1845Cat = ident681{"cat-1845", []string{a1845Portal, a1845Installers}}
	a1845Ben = ident681{"ben-1845", []string{a1845Portal}}
)

type a1845Env struct {
	*c681Env // create / update through the dynamic client
	srv      *httptest.Server
	sent     atomic.Int64 // requests that left snowplow
}

func a1845Setup(t *testing.T, objs ...*unstructured.Unstructured) *a1845Env {
	t.Helper()
	s425Env(t)
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	reset := func() {
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
		cache.ResetPendingSubGenBumpsForTest()
		cache.ResetRBACSubGenForTest()
	}
	reset()
	t.Cleanup(reset)

	e := &a1845Env{}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		e.sent.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`))
	}))
	t.Cleanup(e.srv.Close)
	t.Cleanup(api.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: e.srv.URL, Token: "tok-sa"}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		h1RAGVR: "RESTActionList", h1WidgetGVR: "PanelList", a1845Results: "ResultList",
		a1845CompDefs: "CompositionDefinitionList",
		c681CRBGVR:    "ClusterRoleBindingList", c681CRGVR: "ClusterRoleList",
		c681RBGVR: "RoleBindingList", c681RGVR: "RoleList",
	}
	seed := []runtime.Object{
		c681CR("portal-reader", rbacv1.PolicyRule{Verbs: []string{"get", "list"},
			APIGroups: []string{h1RAGVR.Group, h1WidgetGVR.Group}, Resources: []string{h1RAGVR.Resource, h1WidgetGVR.Resource, a1845Results.Resource}}),
		a1845CRB("portal-reader", "portal-reader", c681Group(a1845Portal)),
	}
	for _, o := range objs {
		seed = append(seed, o)
	}
	wctx, wcancel := context.WithCancel(context.Background())
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	rw, err := cache.NewResourceWatcher(wctx, dyn)
	if err != nil {
		wcancel()
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() {
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
	e.c681Env = &c681Env{dyn: dyn, rw: rw}
	sctx, scancel := context.WithTimeout(context.Background(), a1845Wait)
	defer scancel()
	if err := rw.WaitForCacheSync(sctx, a1845Wait); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	for _, gvr := range []schema.GroupVersionResource{h1RAGVR, h1WidgetGVR, a1845Results, a1845CompDefs} {
		if _, ch := rw.EnsureResourceType(gvr); ch != nil {
			select {
			case <-ch:
			case <-time.After(a1845Wait):
				t.Fatalf("SETUP: informer %s did not sync", gvr)
			}
		}
		if !rw.IsServable(gvr) {
			t.Fatalf("SETUP: informer %s must be servable", gvr)
		}
	}
	if err := rw.WaitInitialRBACPublishForTest(a1845Wait); err != nil {
		t.Fatalf("SETUP: initial RBAC publish: %v", err)
	}
	if !cache.BindingsByGVRIndexBuilt() {
		t.Fatal("SETUP: the bindings index must be ready, as before a pod serves")
	}
	e.settle(t)
	return e
}

func (e *a1845Env) settle(t *testing.T) {
	t.Helper()
	if err := cache.WaitRBACRebuildQuiesceForTest(a1845Wait); err != nil {
		t.Fatalf("SETUP: RBAC rebuild: %v", err)
	}
}

func a1845Role(ns, name string, rules ...rbacv1.PolicyRule) *rbacv1.Role {
	return &rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "Role"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Rules: rules}
}

func a1845RB(ns, name, roleKind, role string, s ...rbacv1.Subject) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-" + ns + "-" + name)},
		Subjects:   s, RoleRef: rbacv1.RoleRef{APIGroup: c681RBAC, Kind: roleKind, Name: role}}
}

func a1845CRB(name, role string, s ...rbacv1.Subject) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Subjects:   s, RoleRef: rbacv1.RoleRef{APIGroup: c681RBAC, Kind: "ClusterRole", Name: role}}
}

// a1845May is a rule on compositiondefinitions.
func a1845May(verbs ...string) rbacv1.PolicyRule {
	return rbacv1.PolicyRule{Verbs: verbs, APIGroups: []string{a1845CompDefs.Group}, Resources: []string{a1845CompDefs.Resource}}
}

func (e *a1845Env) remove(t *testing.T, gvr schema.GroupVersionResource, ns, name string) {
	t.Helper()
	if err := e.dyn.Resource(gvr).Namespace(ns).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete %s %s/%s: %v", gvr.Resource, ns, name, err)
	}
}

// a1845Ask is one access stage about compositiondefinitions; name and namespace
// are left out of the spec when "".
func a1845Ask(stage, verb, namespace, name string) map[string]any {
	q := map[string]any{"verb": verb, "group": a1845CompDefs.Group, "resource": a1845CompDefs.Resource}
	if namespace != "" {
		q["namespace"] = namespace
	}
	if name != "" {
		q["name"] = name
	}
	return map[string]any{"name": stage, "access": q}
}

// a1845Objects is the RESTAction whose answers are `.perm`, and a widget that
// renders them.
func a1845Objects(filter string, stages ...map[string]any) []*unstructured.Unstructured {
	var list []any
	for _, s := range stages {
		list = append(list, s)
	}
	spec := map[string]any{"api": list}
	if filter != "" {
		spec["filter"] = filter
	}
	return []*unstructured.Unstructured{
		{Object: map[string]any{
			"apiVersion": h1RAGVR.GroupVersion().String(), "kind": "RESTAction",
			"metadata": map[string]any{"name": a1845RA, "namespace": h1NS},
			"spec":     spec,
		}},
		{Object: map[string]any{
			"apiVersion": h1WidgetGVR.GroupVersion().String(), "kind": "Panel",
			"metadata": map[string]any{"name": a1845WidgetName, "namespace": h1NS},
			"spec": map[string]any{
				"apiRef":             map[string]any{"name": a1845RA, "namespace": h1NS},
				"widgetDataTemplate": []any{map[string]any{"forPath": "answers", "expression": "${ .perm }"}},
			},
		}},
	}
}

// a1845Surface is one CR a browser asks for, and where its body holds the
// answers.
type a1845Surface struct {
	class string
	gvr   schema.GroupVersionResource
	name  string
	path  []string
}

var (
	a1845OnRA     = a1845Surface{"restactions", h1RAGVR, a1845RA, []string{"status", "perm"}}
	a1845OnWidget = a1845Surface{"widgets", h1WidgetGVR, a1845WidgetName, []string{"status", "widgetData", "answers"}}
	a1845Both     = []a1845Surface{a1845OnRA, a1845OnWidget}
)

func (e *a1845Env) ctx(id ident681) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: id.token()}))
}

// call is one GET /call of s by id, and requires that nothing left snowplow.
func (e *a1845Env) call(t *testing.T, id ident681, s a1845Surface) *httptest.ResponseRecorder {
	t.Helper()
	q := url.Values{"apiVersion": {s.gvr.GroupVersion().String()}, "resource": {s.gvr.Resource}, "namespace": {h1NS}, "name": {s.name}}
	req := httptest.NewRequest(http.MethodGet, "/call?"+q.Encode(), nil).WithContext(e.ctx(id))
	rec := httptest.NewRecorder()
	saRC := &rest.Config{Host: e.srv.URL, BearerToken: "tok-sa"}
	if s.class == "restactions" {
		(&restActionHandler{authnNS: c681AuthnNS, saRC: saRC}).ServeHTTP(rec, req)
	} else {
		(&widgetsHandler{authnNS: c681AuthnNS, saRC: saRC}).ServeHTTP(rec, req)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("%s /call by %s: status %d body=%s", s.class, id.user, rec.Code, rec.Body.String())
	}
	if n := e.sent.Load(); n != 0 {
		t.Fatalf("%s /call by %s: %d request(s) left snowplow; an access stage sends none", s.class, id.user, n)
	}
	return rec
}

func (e *a1845Env) coords(s a1845Surface) SubscriptionCoordinates {
	return SubscriptionCoordinates{Class: s.class, Group: s.gvr.Group, Version: s.gvr.Version, Resource: s.gvr.Resource,
		Namespace: h1NS, Name: s.name, PerPage: -1, Page: -1}
}

// armKey is the key /refreshes derives for id's subscription to s.
func (e *a1845Env) armKey(t *testing.T, id ident681, s a1845Surface) string {
	t.Helper()
	k, ok := DeriveSubscriptionKey(cache.WithInformerOnlyReads(e.ctx(id)), e.coords(s))
	if !ok {
		t.Fatalf("%s: /refreshes arms no key for %s", s.class, id.user)
	}
	return k
}

type a1845Answer struct {
	Verb      string `json:"verb"`
	Group     string `json:"group"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Allowed   bool   `json:"allowed"`
}

// a1845At is the value at path in a response body.
func a1845At(t *testing.T, body []byte, path ...string) any {
	t.Helper()
	var cur any
	if err := json.Unmarshal(body, &cur); err != nil {
		t.Fatalf("body is not JSON: %v: %s", err, body)
	}
	for _, p := range path {
		m, ok := cur.(map[string]any)
		if !ok || m[p] == nil {
			t.Fatalf("body has no %v: %s", path, body)
		}
		cur = m[p]
	}
	return cur
}

func a1845Answers(t *testing.T, rec *httptest.ResponseRecorder, s a1845Surface) []a1845Answer {
	t.Helper()
	raw, err := json.Marshal(a1845At(t, rec.Body.Bytes(), s.path...))
	if err != nil {
		t.Fatal(err)
	}
	out := []a1845Answer{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s: the answers are not a list of verdicts: %v: %s", s.class, err, raw)
	}
	return out
}

func a1845Allowed(t *testing.T, rec *httptest.ResponseRecorder, s a1845Surface) []bool {
	t.Helper()
	out := []bool{}
	for _, a := range a1845Answers(t, rec, s) {
		out = append(out, a.Allowed)
	}
	return out
}

// stored requires what a page needs to follow the answer: the outcome, the
// refresh key and its class, a cell under that key, and that /refreshes arms the
// same key. It returns the key.
func (e *a1845Env) stored(t *testing.T, what string, id ident681, s a1845Surface, rec *httptest.ResponseRecorder, outcome string) string {
	t.Helper()
	if got := rec.Header().Get(ServeOutcomeHeader); got != outcome {
		t.Fatalf("%s (%s): %s=%q, want %q", what, s.class, ServeOutcomeHeader, got, outcome)
	}
	key := rec.Header().Get(refreshKeyHeader)
	if key == "" {
		t.Fatalf("#1845 RED %s (%s): no %s: the answer was not stored, or no page can follow it", what, s.class, refreshKeyHeader)
	}
	if got := rec.Header().Get(refreshClassHeader); got != s.class {
		t.Fatalf("%s (%s): %s=%q", what, s.class, refreshClassHeader, got)
	}
	cell, ok := cache.ResolvedCache().GetNoTouch(key)
	if !ok {
		t.Fatalf("#1845 RED %s (%s): no cell under the refresh key", what, s.class)
	}
	if !bytes.Equal(cell.RawJSON, rec.Body.Bytes()) {
		t.Fatalf("%s (%s): the cell is not what was answered:\ncell %s\nbody %s", what, s.class, cell.RawJSON, rec.Body.Bytes())
	}
	if arm := e.armKey(t, id, s); arm != key {
		t.Fatalf("#1845 RED %s (%s): /refreshes arms %s but the cell lives at %s: no push would arrive", what, s.class, arm, key)
	}
	return key
}

func a1845Same[T any](t *testing.T, what string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", what, got, want)
	}
}

// S
//
// okf-feature: cache
func TestIssue1845_S_AnAccessAnswerIsStoredAndServedFromItsCell(t *testing.T) {
	e := a1845Setup(t, a1845Objects("", a1845Ask("perm", "create", h1NS, ""))...)
	e.create(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("create")))
	e.create(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", c681Group(a1845Installers)))
	e.waitAllowed(t, a1845Ann, true)
	cache.ResetResolvedCacheForTest()

	for _, s := range a1845Both {
		t.Run(s.class, func(t *testing.T) {
			cold := e.call(t, a1845Ann, s)
			key := e.stored(t, "first call", a1845Ann, s, cold, "cold")
			a1845Same(t, "answer", a1845Answers(t, cold, s), []a1845Answer{{Verb: "create", Group: a1845CompDefs.Group,
				Resource: a1845CompDefs.Resource, Namespace: h1NS, Allowed: true}})

			hit := e.call(t, a1845Ann, s)
			if again := e.stored(t, "second call", a1845Ann, s, hit, "fresh"); again != key {
				t.Fatalf("the second call has another refresh key: %s, then %s", key, again)
			}
			if !bytes.Equal(cold.Body.Bytes(), hit.Body.Bytes()) {
				t.Fatalf("the second answer differs:\n%s\n%s", cold.Body.String(), hit.Body.String())
			}
		})
	}
}

// waitAllowed polls the RESTAction until its single answer for id is want: a
// setup step whose RBAC change is delivered asynchronously.
func (e *a1845Env) waitAllowed(t *testing.T, id ident681, want ...bool) {
	t.Helper()
	var got []bool
	for end := time.Now().Add(a1845Wait); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if got = a1845Allowed(t, e.call(t, id, a1845OnRA), a1845OnRA); reflect.DeepEqual(got, want) {
			e.settle(t)
			return
		}
	}
	t.Fatalf("SETUP: %s reads %v, want %v", id.user, got, want)
}

// a1845Tab is a browser tab as the portal behaves: it holds an answer, arms its
// refresh key on /refreshes, refetches ONLY when a frame arrives on that key, and
// re-arms the key of the new answer. The frame decision is the connection's own
// (SubscriptionRotationTracker on cache.IdentityClassesMayHaveMoved); that the
// frame reaches the wire is pinned by TestRefreshes819_R2 for these classes.
type a1845Tab struct {
	e       *a1845Env
	id      ident681
	s       a1845Surface
	key     string
	allowed []bool
	pushes  int
	moved   <-chan struct{}
	tracker *SubscriptionRotationTracker
}

func (e *a1845Env) openTab(t *testing.T, id ident681, s a1845Surface) *a1845Tab {
	t.Helper()
	tab := &a1845Tab{e: e, id: id, s: s}
	tab.refetch(t)
	return tab
}

func (tab *a1845Tab) refetch(t *testing.T) {
	t.Helper()
	for end := time.Now().Add(a1845Wait); time.Now().Before(end); {
		rec := tab.e.call(t, tab.id, tab.s)
		tab.allowed, tab.key = a1845Allowed(t, rec, tab.s), rec.Header().Get(refreshKeyHeader)
		// As in handlers.Refreshes: the signal first, then the key.
		tab.moved = cache.IdentityClassesMayHaveMoved()
		ctx := cache.WithInformerOnlyReads(tab.e.ctx(tab.id))
		tab.tracker = NewSubscriptionRotationTracker(ctx)
		armed, ok, _ := tab.tracker.Derive(ctx, tab.e.coords(tab.s))
		if ok && armed == tab.key {
			return
		}
		// The rights moved between the answer and the arm (or the answer was not
		// stored because they moved while it was computed): the arm's catch-up
		// (#1324) sends the frame at once.
	}
	t.Fatalf("%s: the tab never armed the key of its own answer", tab.s.class)
}

// follow waits for pushes alone until the tab shows want.
func (tab *a1845Tab) follow(t *testing.T, what string, want ...bool) {
	t.Helper()
	deadline := time.After(a1845Wait)
	pushed := tab.pushes
	for tab.pushes == pushed || !reflect.DeepEqual(tab.allowed, want) {
		select {
		case <-tab.moved:
			tab.moved = cache.IdentityClassesMayHaveMoved()
			if rot := tab.tracker.Rotated(); len(rot) > 0 {
				a1845Same(t, what+": the pushed key", rot, []string{tab.key})
				tab.pushes++
				tab.refetch(t)
			}
		case <-deadline:
			t.Fatalf("#1845 RED (%s, %s): after %d push(es) the open page shows %v, want %v. The page keeps an answer "+
				"the caller's rights no longer give", what, tab.s.class, tab.pushes-pushed, tab.allowed, want)
		}
	}
}

// P
//
// okf-feature: cache
func TestIssue1845_P_TheAnswerFollowsRBACByPush(t *testing.T) {
	e := a1845Setup(t, a1845Objects("", a1845Ask("perm", "create", h1NS, ""))...)
	installers, others := c681Group(a1845Installers), c681Group("someone-else-1845")
	everyone := c681Group("system:authenticated")

	steps := []struct {
		what string
		do   func()
		want bool
	}{
		{"Role and RoleBinding added", func() {
			e.create(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("create")))
			e.create(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", installers))
		}, true},
		{"Role stops granting it", func() {
			e.update(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("get")))
		}, false},
		{"Role grants it again", func() {
			e.update(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("create")))
		}, true},
		{"RoleBinding subjects no longer name the group", func() {
			e.update(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", others))
		}, false},
		{"RoleBinding subjects name the group again", func() {
			e.update(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", installers))
		}, true},
		{"RoleBinding deleted", func() {
			e.remove(t, c681RBGVR, h1NS, "installers")
		}, false},
		{"ClusterRole bound to every signed-in user", func() {
			e.create(t, c681CRGVR, c681CR("everyone-installs", a1845May("create")))
			e.create(t, c681CRBGVR, a1845CRB("everyone-installs", "everyone-installs", everyone))
		}, true},
		{"that ClusterRole stops granting it", func() {
			e.update(t, c681CRGVR, c681CR("everyone-installs", a1845May("get")))
		}, false},
		{"that ClusterRole grants it again", func() {
			e.update(t, c681CRGVR, c681CR("everyone-installs", a1845May("create")))
		}, true},
		{"ClusterRoleBinding deleted", func() {
			e.remove(t, c681CRBGVR, "", "everyone-installs")
		}, false},
		{"a RoleBinding whose Role does not exist", func() {
			e.create(t, c681RBGVR, a1845RB(h1NS, "early", "Role", "late", installers))
		}, false},
		{"that Role is created", func() {
			e.create(t, c681RGVR, a1845Role(h1NS, "late", a1845May("create")))
		}, true},
		{"that Role is deleted", func() {
			e.remove(t, c681RGVR, h1NS, "late")
		}, false},
	}

	tabs := []*a1845Tab{e.openTab(t, a1845Ann, a1845OnRA), e.openTab(t, a1845Ann, a1845OnWidget)}
	for _, tab := range tabs {
		a1845Same(t, "SETUP: before any grant", tab.allowed, []bool{false})
	}
	for _, st := range steps {
		start := time.Now()
		st.do()
		for _, tab := range tabs {
			tab.follow(t, st.what, st.want)
		}
		t.Logf("%s: both open pages show %v after %s", st.what, st.want, time.Since(start).Round(time.Microsecond))
		// Anyone who asks now, with or without a page open, gets the same.
		e.settle(t)
		for _, s := range a1845Both {
			a1845Same(t, st.what+": a new call ("+s.class+")", a1845Allowed(t, e.call(t, a1845Ann, s), s), []bool{st.want})
		}
	}
}

// R
func TestIssue1845_R_ARightTakenAwayDuringTheResolveIsStoredNowhere(t *testing.T) {
	type arm struct {
		s          a1845Surface
		roleEdited bool
	}
	// A deleted binding moves the caller's binding set; an edited role only the
	// sub-generation. The key folds both, and the check reads both.
	for name, a := range map[string]arm{
		"restactions, binding deleted": {a1845OnRA, false}, "restactions, role edited": {a1845OnRA, true},
		"widgets, binding deleted": {a1845OnWidget, false}, "widgets, role edited": {a1845OnWidget, true},
	} {
		s := a.s
		t.Run(name, func(t *testing.T) {
			e := a1845Setup(t, a1845Objects("", a1845Ask("perm", "create", h1NS, ""))...)
			e.create(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("create")))
			e.create(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", c681Group(a1845Installers)))
			e.waitAllowed(t, a1845Ann, true)
			cache.ResetResolvedCacheForTest()
			before := e.armKey(t, a1845Ann, s)

			// The verdict is computed, then the right goes, then the handler
			// decides whether to store.
			var once sync.Once
			revoke := func() {
				once.Do(func() {
					if a.roleEdited {
						e.update(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("get")))
					} else {
						e.remove(t, c681RBGVR, h1NS, "installers")
					}
					for end := time.Now().Add(a1845Wait); e.armKey(t, a1845Ann, s) == before; time.Sleep(time.Millisecond) {
						if time.Now().After(end) {
							t.Fatal("SETUP: the revoke never reached the RBAC snapshot")
						}
					}
				})
			}
			if s.class == "restactions" {
				t.Cleanup(setRestactionsResolveForTest(func(ctx context.Context, o restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
					res, err := restactions.Resolve(ctx, o)
					revoke()
					return res, err
				}))
			} else {
				t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
					res, err := widgets.Resolve(ctx, o)
					revoke()
					return res, err
				}))
			}

			rec := e.call(t, a1845Ann, s)
			a1845Same(t, "SETUP: the verdict was computed before the revoke", a1845Allowed(t, rec, s), []bool{true})
			yes := []byte(`"allowed":true`)
			if !bytes.Contains(rec.Body.Bytes(), yes) {
				t.Fatalf("SETUP: the search below looks for text the answer does not have: %s", rec.Body.String())
			}
			if k := rec.Header().Get(refreshKeyHeader); k != "" {
				t.Fatalf("#1845 RED: the answer computed before the revoke carries the refresh key %s", k)
			}
			for _, k := range cache.ResolvedCache().KeysForTest() {
				if c, ok := cache.ResolvedCache().GetNoTouch(k); ok && bytes.Contains(c.RawJSON, yes) {
					t.Fatalf("#1845 RED: a yes the caller no longer has is stored: %s", c.RawJSON)
				}
			}
			e.settle(t)
			next := e.call(t, a1845Ann, s)
			a1845Same(t, "the next call", a1845Allowed(t, next, s), []bool{false})
			e.stored(t, "the next call", a1845Ann, s, next, "cold")
		})
	}
}

// I
func TestIssue1845_I_OnlyIdenticalRightsShareAnAnswer(t *testing.T) {
	e := a1845Setup(t, a1845Objects("", a1845Ask("perm", "create", h1NS, ""))...)
	e.create(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("create")))
	e.create(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", c681Group(a1845Installers)))
	e.waitAllowed(t, a1845Ann, true)
	cache.ResetResolvedCacheForTest()

	for _, s := range a1845Both {
		t.Run(s.class, func(t *testing.T) {
			ann := e.call(t, a1845Ann, s)
			a1845Same(t, "ann", a1845Allowed(t, ann, s), []bool{true})
			annKey := e.stored(t, "ann", a1845Ann, s, ann, "cold")

			ben := e.call(t, a1845Ben, s)
			a1845Same(t, "#1845: ben, who may not", a1845Allowed(t, ben, s), []bool{false})
			if benKey := e.stored(t, "ben", a1845Ben, s, ben, "cold"); benKey == annKey {
				t.Fatalf("#1845 RED: ann and ben hold different rights and share the cell %s", annKey)
			}

			cat := e.call(t, a1845Cat, s)
			a1845Same(t, "cat, who may", a1845Allowed(t, cat, s), []bool{true})
			if catKey := e.stored(t, "cat", a1845Cat, s, cat, "fresh"); catKey != annKey {
				t.Fatalf("cat holds ann's rights but not her cell: %s, %s", catKey, annKey)
			}
			// Ben's no did not reach ann's cell, nor hers his.
			a1845Same(t, "ann again", a1845Allowed(t, e.call(t, a1845Ann, s), s), []bool{true})
			a1845Same(t, "ben again", a1845Allowed(t, e.call(t, a1845Ben, s), s), []bool{false})
		})
	}
}

// a1845Each fans an access stage over the namespaces iterator yields.
func a1845Each(iterator string) []map[string]any {
	perm := a1845Ask("perm", "create", "${ . }", "")
	perm["dependsOn"] = map[string]any{"name": "first", "iterator": iterator}
	return []map[string]any{a1845Ask("first", "get", h1NS, ""), perm}
}

// N
func TestIssue1845_N_NamespaceIterator(t *testing.T) {
	t.Run("one answer per namespace, in order", func(t *testing.T) {
		e := a1845Setup(t, a1845Objects("", a1845Each(`["team-b", "team-a", "team-c"]`)...)...)
		e.create(t, c681RGVR, a1845Role("team-a", "installer", a1845May("create")))
		e.create(t, c681RBGVR, a1845RB("team-a", "installers", "Role", "installer", c681Group(a1845Installers)))
		e.waitAllowed(t, a1845Ann, false, true, false)
		cache.ResetResolvedCacheForTest()
		for _, s := range a1845Both {
			rec := e.call(t, a1845Ann, s)
			var ns []string
			for _, a := range a1845Answers(t, rec, s) {
				ns = append(ns, a.Namespace)
			}
			a1845Same(t, s.class+" namespaces", ns, []string{"team-b", "team-a", "team-c"})
			a1845Same(t, s.class+" answers", a1845Allowed(t, rec, s), []bool{false, true, false})
			e.stored(t, "iterator", a1845Ann, s, rec, "cold")
			e.stored(t, "iterator, again", a1845Ann, s, e.call(t, a1845Ann, s), "fresh")
		}
	})
	t.Run("nothing to iterate", func(t *testing.T) {
		e := a1845Setup(t, a1845Objects("", a1845Each(`[]`)...)...)
		for _, s := range a1845Both {
			rec := e.call(t, a1845Ann, s)
			a1845Same(t, s.class, a1845Answers(t, rec, s), []a1845Answer{})
			e.stored(t, "empty", a1845Ann, s, rec, "cold")
			e.stored(t, "empty, again", a1845Ann, s, e.call(t, a1845Ann, s), "fresh")
		}
	})
}

// C
func TestIssue1845_C_NoNamespaceAsksAboutTheWholeCluster(t *testing.T) {
	e := a1845Setup(t, a1845Objects(`{perm: (.noNS + .emptyNS + .nullNS + .oneNS)}`,
		a1845Ask("noNS", "list", "", ""),
		a1845Ask("emptyNS", "list", `${ .tenantNamespace // "" }`, ""),
		a1845Ask("nullNS", "list", `${ .tenantNamespace }`, ""),
		a1845Ask("oneNS", "list", h1NS, ""))...)
	// A ClusterRole, granted in ONE namespace by a RoleBinding.
	e.create(t, c681CRGVR, c681CR("compdef-lister", a1845May("list")))
	e.create(t, c681RBGVR, a1845RB(h1NS, "listers", "ClusterRole", "compdef-lister", c681Group(a1845Installers)))
	e.waitAllowed(t, a1845Ann, false, false, false, true)

	for _, s := range a1845Both {
		rec := e.call(t, a1845Ann, s)
		a1845Same(t, "#1845: a grant in one namespace ("+s.class+")", a1845Allowed(t, rec, s), []bool{false, false, false, true})
		var ns []string
		for _, a := range a1845Answers(t, rec, s) {
			ns = append(ns, a.Namespace)
		}
		// The answer says which question was asked.
		a1845Same(t, "namespaces asked about ("+s.class+")", ns, []string{"", "", "null", h1NS})
	}

	// The same ClusterRole, granted in the whole cluster.
	tab := e.openTab(t, a1845Ann, a1845OnWidget)
	e.create(t, c681CRBGVR, a1845CRB("cluster-listers", "compdef-lister", c681Group(a1845Installers)))
	tab.follow(t, "cluster-wide grant", true, true, true, true)
	a1845Same(t, "the RESTAction with a cluster-wide grant", a1845Allowed(t, e.call(t, a1845Ann, a1845OnRA), a1845OnRA), []bool{true, true, true, true})
}

// O — today's rule (ObjectCheck): the name is part of the question for get,
// update, patch and delete only. For any other verb a rule restricted to names
// answers no, although the element still shows the name (#1845 point 3); a
// SubjectAccessReview naming the object would say yes. The no is the safe side.
func TestIssue1845_O_ResourceNamesScopedRules(t *testing.T) {
	e := a1845Setup(t, a1845Objects(`{perm: (.getX + .getY + .getAny + .listX + .createX)}`,
		a1845Ask("getX", "get", h1NS, "x"), a1845Ask("getY", "get", h1NS, "y"), a1845Ask("getAny", "get", h1NS, ""),
		a1845Ask("listX", "list", h1NS, "x"), a1845Ask("createX", "create", h1NS, "x"))...)
	rule := a1845May("get", "list", "create")
	rule.ResourceNames = []string{"x"}
	e.create(t, c681RGVR, a1845Role(h1NS, "x-only", rule))
	e.create(t, c681RBGVR, a1845RB(h1NS, "x-only", "Role", "x-only", c681Group(a1845Installers)))
	e.waitAllowed(t, a1845Ann, true, false, false, false, false)
	for _, s := range a1845Both {
		rec := e.call(t, a1845Ann, s)
		var names []string
		for _, a := range a1845Answers(t, rec, s) {
			names = append(names, a.Name)
		}
		a1845Same(t, s.class+" names", names, []string{"x", "y", "", "x", "x"})
		a1845Same(t, s.class+" answers", a1845Allowed(t, rec, s), []bool{true, false, false, false, false})
	}
}

// V — today's behaviour, pinned so that a change of it is a decision: a write
// verb left behind on an access stage sends nothing, but makes the whole
// RESTAction count as one that writes, so it is never stored (#903 F1).
func TestIssue1845_V_AWriteVerbLeftOnTheStageIsAnsweredButNeverStored(t *testing.T) {
	ask := a1845Ask("perm", "create", h1NS, "")
	ask["verb"] = "POST"
	e := a1845Setup(t, a1845Objects("", ask)...)
	for _, s := range a1845Both {
		for _, what := range []string{"first call", "second call"} {
			rec := e.call(t, a1845Ann, s)
			a1845Same(t, what, a1845Allowed(t, rec, s), []bool{false})
			if got := rec.Header().Get(ServeOutcomeHeader); got != "cold" {
				t.Fatalf("%s (%s): %s=%q, want cold every time", what, s.class, ServeOutcomeHeader, got)
			}
			if k := rec.Header().Get(refreshKeyHeader); k != "" {
				t.Fatalf("%s (%s): an answer that is not stored carries the refresh key %s", what, s.class, k)
			}
			if _, ok := cache.ResolvedCache().GetNoTouch(e.armKey(t, a1845Ann, s)); ok {
				t.Fatalf("%s (%s): stored", what, s.class)
			}
		}
	}
}

// B
func TestIssue1845_B_ThePortalsBlueprintsListStateIsStored(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "portal_blueprints_list_state_access", "blueprints_list_state.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	objs := []*unstructured.Unstructured{{Object: map[string]any{
		"apiVersion": a1845CompDefs.GroupVersion().String(), "kind": "CompositionDefinition",
		"metadata": map[string]any{"name": "fireworks", "namespace": h1NS},
	}}}
	dec := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	for i := 0; i < 3; i++ {
		m := map[string]any{}
		if err := dec.Decode(&m); err != nil {
			t.Fatalf("fixture document %d: %v", i, err)
		}
		objs = append(objs, &unstructured.Unstructured{Object: m})
	}
	e := a1845Setup(t, objs...)
	viewer := ident681{"viewer-1845", []string{a1845Portal, "viewers-1845"}}
	e.create(t, c681RGVR, a1845Role(h1NS, "installer", a1845May("list", "create")))
	e.create(t, c681RBGVR, a1845RB(h1NS, "installers", "Role", "installer", c681Group(a1845Installers)))
	e.create(t, c681RGVR, a1845Role(h1NS, "viewer", a1845May("list")))
	e.create(t, c681RBGVR, a1845RB(h1NS, "viewers", "Role", "viewer", c681Group("viewers-1845")))

	state := a1845Surface{"restactions", h1RAGVR, "blueprints-list-state", []string{"status"}}
	empty := a1845Surface{"widgets", a1845Results, "blueprints-empty-state", []string{"status", "widgetData", "subTitleKey"}}
	refused := a1845Surface{"widgets", a1845Results, "blueprints-refused-state", []string{"status", "widgetData", "subTitleKey"}}

	for _, c := range []struct {
		who            ident681
		state          map[string]any
		empty, refused string
	}{
		{a1845Ann, map[string]any{"state": "list", "count": float64(1), "cause": "", "mayInstall": true},
			"app.blueprints.empty.subtitle-admin", "app.blueprints.refused.unexpected"},
		{viewer, map[string]any{"state": "list", "count": float64(1), "cause": "", "mayInstall": false},
			"app.blueprints.empty.subtitle-user", "app.blueprints.refused.unexpected"},
		{a1845Ben, map[string]any{"state": "refused", "count": float64(0), "cause": "denied", "mayInstall": false},
			"app.blueprints.empty.subtitle-user", "app.blueprints.refused.denied"},
	} {
		t.Run(c.who.user, func(t *testing.T) {
			// The RBAC objects above are delivered asynchronously.
			for end := time.Now().Add(a1845Wait); ; time.Sleep(5 * time.Millisecond) {
				got := a1845At(t, e.call(t, c.who, state).Body.Bytes(), state.path...)
				if reflect.DeepEqual(got, any(c.state)) {
					break
				}
				if time.Now().After(end) {
					t.Fatalf("blueprints-list-state = %v, want %v", got, c.state)
				}
			}
			e.settle(t)
			cache.ResetResolvedCacheForTest()
			for s, want := range map[*a1845Surface]any{&state: c.state, &empty: c.empty, &refused: c.refused} {
				cold := e.call(t, c.who, *s)
				a1845Same(t, s.name, a1845At(t, cold.Body.Bytes(), s.path...), want)
				key := e.stored(t, s.name, c.who, *s, cold, "cold")
				if again := e.stored(t, s.name+", again", c.who, *s, e.call(t, c.who, *s), "fresh"); again != key {
					t.Fatalf("%s: another key on the second call", s.name)
				}
			}
		})
	}
}
