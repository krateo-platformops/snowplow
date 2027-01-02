package dispatchers

// list_same_decision_test.go: a seed's LIST is decided the same way in every state of the
// informer and for every form. The order of events is never left to time.
// The fixtures are those of seed_serves_unnarrowed_425_test.go.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	lsdRBAC  = "rbac.authorization.k8s.io"
	lsdOther = "lsd-operators" // a second group of the same person

	lsdAll   = "/api/v1/configmaps"
	lsdInX   = "/api/v1/namespaces/" + s425NSAllowed + "/configmaps"
	lsdInZ   = "/api/v1/namespaces/" + s425NSDenied + "/configmaps"
	lsdNameY = lsdInX + "?fieldSelector=metadata.name%3D" + s425ObjY

	// What the type's informer was like when the read began.
	lsdReady    = "ready"
	lsdSyncs    = "syncs_during_the_read"
	lsdReturns  = "returns_during_the_read"
	lsdNotReady = "informer_dispatch.fallthrough.not_synced"
	lsdNotThere = "informer_dispatch.fallthrough.list_not_servable"

	lsdTable   = "Accept: application/json;as=Table;g=meta.k8s.io;v=v1"
	lsdPartial = "Accept: application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"
)

// lsdGrant is what a group may do with configmaps.
type lsdGrant string

const (
	lsdNone      lsdGrant = "none"
	lsdNamespace lsdGrant = "one_namespace" // ns x
	lsdNames     lsdGrant = "one_name"      // y in ns x
	lsdCluster   lsdGrant = "whole_cluster"
)

// lsdSeen is what an answer says: which of the two objects it holds (y is in ns x, w in
// ns z), and whether it is a refusal.
type lsdSeen struct{ y, w, refused bool }

var (
	lsdRefused = lsdSeen{refused: true}
	lsdEmpty   = lsdSeen{}
	lsdOnlyY   = lsdSeen{y: true}
	lsdBoth    = lsdSeen{y: true, w: true}
)

func lsdLook(b []byte) lsdSeen {
	return lsdSeen{
		y:       s425Has(b, s425SentinelY),
		w:       s425Has(b, s425SentinelW),
		refused: bytes.Contains(bytes.ToLower(b), []byte("forbidden")),
	}
}

// lsdLog hands the messages about configmaps to on.
type lsdLog struct{ on func(msg string) }

func (lsdLog) Enabled(context.Context, slog.Level) bool { return true }
func (l lsdLog) Handle(_ context.Context, r slog.Record) error {
	about := false
	r.Attrs(func(a slog.Attr) bool {
		about = a.Key == "gvr" && a.Value.String() == s425CMs.String()
		return !about
	})
	if about {
		l.on(r.Message)
	}
	return nil
}
func (l lsdLog) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l lsdLog) WithGroup(string) slog.Handler      { return l }

type lsdWorld struct {
	state string
	saURL string
	dials atomic.Int64 // requests to the apiserver with snowplow's login
	mu    sync.Mutex
	said  []string
}

func (w *lsdWorld) count(msg string) (n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, m := range w.said {
		if m == msg {
			n++
		}
	}
	return n
}

func (w *lsdWorld) story() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return strings.Join(w.said, " -> ")
}

func lsdRA(path, header string, filtered bool) *unstructured.Unstructured {
	cr := s425RA(path)
	stage := cr.Object["spec"].(map[string]any)["api"].([]any)[0].(map[string]any)
	if header != "" {
		stage["headers"] = []any{header}
	}
	if filtered {
		stage["userAccessFilter"] = map[string]any{"verb": "get", "group": "", "resource": "configmaps"}
	}
	return cr
}

// newLSDWorld has a real watcher in state over y and w, the RESTAction cr, and group's
// grant on configmaps. Both groups, snowplow and the tenant account may read RESTActions.
func newLSDWorld(t *testing.T, state string, cr *unstructured.Unstructured, group string, grant lsdGrant) *lsdWorld {
	t.Helper()
	s425Env(t)
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	cache.ResetRBACSubGenForTest()
	cache.ResetPendingSubGenBumpsForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)
	w := &lsdWorld{state: state}

	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	kinds := map[schema.GroupVersionResource]string{h1RAGVR: "RESTActionList", h1WidgetGVR: "PanelList", s425CMs: "ConfigMapList"}
	for _, k := range []string{"Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"} {
		kinds[schema.GroupVersionResource{Group: lsdRBAC, Version: "v1", Resource: strings.ToLower(k) + "s"}] = k + "List"
	}
	groupOf := func(g string) rbacv1.Subject {
		return rbacv1.Subject{Kind: "Group", APIGroup: lsdRBAC, Name: g}
	}
	crb := func(name, role string, s rbacv1.Subject) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
			Subjects: []rbacv1.Subject{s}, RoleRef: rbacv1.RoleRef{APIGroup: lsdRBAC, Kind: "ClusterRole", Name: role}}
	}
	cms := rbacv1.PolicyRule{Verbs: []string{"get", "list"}, APIGroups: []string{""}, Resources: []string{"configmaps"}}
	if grant == lsdNames {
		cms.ResourceNames = []string{s425ObjY}
	}
	seed := []runtime.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "ra-reader"}, Rules: []rbacv1.PolicyRule{{
			Verbs: []string{"get", "list"}, APIGroups: []string{h1RAGVR.Group}, Resources: []string{h1RAGVR.Resource}}}},
		crb("lsd-ra-portal", "ra-reader", groupOf(s425Group)),
		crb("lsd-ra-other", "ra-reader", groupOf(lsdOther)),
		crb("lsd-ra-snowplow", "ra-reader", rbacv1.Subject{Kind: "ServiceAccount", Namespace: "krateo-system", Name: "snowplow-s425"}),
		crb("lsd-ra-tenant", "ra-reader", rbacv1.Subject{Kind: "ServiceAccount", Namespace: "tenant-a", Name: "ci"}),
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "cm-reader"}, Rules: []rbacv1.PolicyRule{cms}},
		cr.DeepCopy(),
		s425CM(s425NSAllowed, s425ObjY, s425SentinelY),
		s425CM(s425NSDenied, s425ObjW, s425SentinelW),
	}
	switch grant {
	case lsdCluster:
		seed = append(seed, crb("lsd-cm", "cm-reader", groupOf(group)))
	case lsdNamespace, lsdNames:
		seed = append(seed, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: s425NSAllowed, Name: "lsd-cm", UID: "uid-lsd-cm"},
			Subjects:   []rbacv1.Subject{groupOf(group)},
			RoleRef:    rbacv1.RoleRef{APIGroup: lsdRBAC, Kind: "ClusterRole", Name: "cm-reader"}})
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, kinds, seed...)
	gate := make(chan struct{})
	var once sync.Once
	letIn := func() { once.Do(func() { close(gate) }) }
	if state != lsdSyncs {
		letIn()
	}
	dyn.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-gate
		return false, nil, nil
	})

	wctx, wcancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(wctx, dyn)
	if err != nil {
		wcancel()
		t.Fatalf("SETUP: NewResourceWatcher: %v", err)
	}
	prev := cache.Global()
	t.Cleanup(func() {
		letIn() // a LIST that is still held would keep the watcher from stopping
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
	sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, 20*time.Second); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	ready := func(gvr schema.GroupVersionResource) {
		if _, ch := rw.EnsureResourceType(gvr); ch != nil {
			select {
			case <-ch:
			case <-sctx.Done():
				t.Fatalf("SETUP: the informer of %s did not sync", gvr.Resource)
			}
		}
		if !rw.IsServable(gvr) {
			t.Fatalf("SETUP: %s must be servable", gvr.Resource)
		}
	}
	ready(h1RAGVR)
	if state != lsdSyncs {
		ready(s425CMs)
	}
	rw.WaitQuietForTest(t)
	cache.RebuildRBACSnapshotForTest(rw)
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	cache.SetGlobal(rw)
	w.saURL = s425SAServer(t, &w.dials).URL
	t.Cleanup(restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: w.saURL, Token: s425SAToken()}, nil
	}))
	cache.Deps().SetRefreshHook(func(string, schema.GroupVersionResource) {}) // nothing is renewed here
	t.Cleanup(func() { cache.Deps().SetRefreshHook(nil) })

	quiesceDefaultSummaryForTest(t)
	old := slog.Default()
	slog.SetDefault(slog.New(lsdLog{on: func(msg string) {
		w.mu.Lock()
		w.said = append(w.said, msg)
		w.mu.Unlock()
		switch {
		case state == lsdSyncs && msg == lsdNotReady:
			letIn()
		case state == lsdReturns && msg == lsdNotThere:
			rw.MarkWatchRecovered(s425CMs)
		}
	}}))
	t.Cleanup(func() { slog.SetDefault(old) })
	// Last: while its LIST is held, the made-up apiserver answers nothing else.
	switch state {
	case lsdSyncs:
		rw.EnsureResourceType(s425CMs)
		if rw.IsSynced(s425CMs) {
			t.Fatal("SETUP: the type must not be synced yet")
		}
	case lsdReturns:
		rw.FireWatchError(s425CMs)
		if rw.IsServable(s425CMs) {
			t.Fatal("SETUP: the type must not be servable yet")
		}
	}
	return w
}

// wentAs checks that the read met the informer in the world's state and was answered from
// it, without a request.
func (w *lsdWorld) wentAs(t *testing.T) {
	t.Helper()
	declined := map[string]string{lsdSyncs: lsdNotReady, lsdReturns: lsdNotThere}[w.state]
	if declined != "" && w.count(declined) == 0 {
		t.Fatalf("SETUP: the informer path did not decline the read: %s", w.story())
	}
	if !cache.Global().IsServable(s425CMs) {
		t.Fatal("SETUP: the type is not servable after the read")
	}
	if n := w.dials.Load(); n != 0 {
		t.Fatalf("RED: %d requests to the apiserver for a type that is servable, want none", n)
	}
}

// serve is one /call of a person with groups.
func (w *lsdWorld) serve(t *testing.T, cr *unstructured.Unstructured, groups []string) []byte {
	t.Helper()
	var dials atomic.Int64
	srv := s425UserServer(t, &dials)
	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: cr.DeepCopy()}
	})
	defer restore()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: s425Carol, Groups: groups}))
	rec := httptest.NewRecorder()
	h := &restActionHandler{authnNS: s425AuthnNS, saRC: &rest.Config{Host: srv.URL}}
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
	if n := dials.Load(); n != 0 {
		t.Fatalf("SETUP: %d requests with the person's login, want the stored answer", n)
	}
	return rec.Body.Bytes()
}

type lsdCase struct {
	name     string
	grant    lsdGrant
	path     string
	filtered bool
	want     lsdSeen
}

var lsdCases = []lsdCase{
	{"none/a_namespace", lsdNone, lsdInX, false, lsdRefused},
	{"none/everywhere", lsdNone, lsdAll, false, lsdRefused},
	{"one_namespace/it", lsdNamespace, lsdInX, false, lsdOnlyY},
	{"one_namespace/another", lsdNamespace, lsdInZ, false, lsdRefused},
	{"one_namespace/everywhere", lsdNamespace, lsdAll, false, lsdRefused},
	{"one_name/it", lsdNames, lsdNameY, false, lsdOnlyY},
	{"one_name/its_namespace", lsdNames, lsdInX, false, lsdRefused},
	{"whole_cluster/everywhere", lsdCluster, lsdAll, false, lsdBoth},
	{"whole_cluster/a_namespace", lsdCluster, lsdInZ, false, lsdSeen{w: true}},
	{"filter/none/everywhere", lsdNone, lsdAll, true, lsdEmpty},
	{"filter/one_namespace/everywhere", lsdNamespace, lsdAll, true, lsdOnlyY},
	{"filter/one_namespace/another", lsdNamespace, lsdInZ, true, lsdEmpty},
	{"filter/one_name/everywhere", lsdNames, lsdAll, true, lsdOnlyY},
	{"filter/whole_cluster/everywhere", lsdCluster, lsdAll, true, lsdBoth},
}

func TestListSameDecision_WhateverTheInformersState(t *testing.T) {
	for _, state := range []string{lsdReady, lsdSyncs, lsdReturns} {
		for _, c := range lsdCases {
			t.Run(state+"/"+c.name, func(t *testing.T) {
				cr := lsdRA(c.path, "", c.filtered)
				w := newLSDWorld(t, state, cr, s425Group, c.grant)
				_, cell := s425Seed(t, seedTarget{Groups: []string{s425Group}}, cr, w.saURL)
				if cell == nil {
					t.Fatal("RED: the seed stored nothing")
				}
				if got := lsdLook(cell); got != c.want {
					t.Fatalf("RED: stored %+v, want %+v: %s", got, c.want, s425Trunc(cell))
				}
				w.wentAs(t)
				if got := lsdLook(w.serve(t, cr, []string{s425Group})); got != c.want {
					t.Fatalf("RED: served %+v, want %+v", got, c.want)
				}
			})
		}
	}
}

func TestListSameDecision_WhateverTheForm(t *testing.T) {
	for form, header := range map[string]string{"table": lsdTable, "partial": lsdPartial} {
		for _, c := range lsdCases {
			t.Run(form+"/"+c.name, func(t *testing.T) {
				cr := lsdRA(c.path, header, c.filtered)
				w := newLSDWorld(t, lsdReady, cr, s425Group, c.grant)
				_, cell := s425Seed(t, seedTarget{Groups: []string{s425Group}}, cr, w.saURL)
				if cell == nil {
					t.Fatal("RED: the seed stored nothing")
				}
				if got := lsdLook(cell); got != c.want {
					t.Fatalf("RED: stored %+v, want %+v: %s", got, c.want, s425Trunc(cell))
				}
				w.wentAs(t)
				if got := lsdLook(w.serve(t, cr, []string{s425Group})); got != c.want {
					t.Fatalf("RED: served %+v, want %+v", got, c.want)
				}
			})
		}
	}
}

// Who the seed resolves as: several groups, a tenant's account, and snowplow itself, whose
// read stays whole.
func TestListSameDecision_WhoeverItIsPreparedFor(t *testing.T) {
	both := []string{s425Group, lsdOther}
	for _, c := range []struct {
		name string
		who  seedTarget
		path string
		want lsdSeen
	}{
		{"the_second_group_may", seedTarget{Groups: both}, lsdInX, lsdOnlyY},
		{"neither_group_may", seedTarget{Groups: both}, lsdInZ, lsdRefused},
		{"only_the_first_group", seedTarget{Groups: []string{s425Group}}, lsdInX, lsdRefused},
		{"a_tenants_account", seedTarget{Username: s425TenantSA}, lsdInX, lsdRefused},
		{"snowplow_itself", seedTarget{Username: s425SnowplowSA}, lsdAll, lsdBoth},
	} {
		for _, state := range []string{lsdReady, lsdSyncs, lsdReturns} {
			if state == lsdReady && c.who.Username == s425SnowplowSA {
				continue // its rights in this fixture are none: only the later read is under test
			}
			t.Run(c.name+"/"+state, func(t *testing.T) {
				cr := lsdRA(c.path, "", false)
				w := newLSDWorld(t, state, cr, lsdOther, lsdNamespace)
				_, cell := s425Seed(t, c.who, cr, w.saURL)
				if got := lsdLook(cell); cell == nil || got != c.want {
					t.Fatalf("RED: stored %+v, want %+v: %s", got, c.want, s425Trunc(cell))
				}
				w.wentAs(t)
				if c.who.Username == "" {
					if got := lsdLook(w.serve(t, cr, c.who.Groups)); got != c.want {
						t.Fatalf("RED: served %+v, want %+v", got, c.want)
					}
				}
			})
		}
	}
}

// A widget's data comes from its RESTAction, resolved inside the widget's own resolve.
func TestListSameDecision_ForAWidget(t *testing.T) {
	for _, state := range []string{lsdReady, lsdSyncs, lsdReturns} {
		for _, c := range lsdCases {
			t.Run(state+"/"+c.name, func(t *testing.T) {
				cr := lsdRA(c.path, "", c.filtered)
				w := newLSDWorld(t, state, cr, s425Group, c.grant)
				tok := s425SAToken()
				saRC := &rest.Config{Host: w.saURL, BearerToken: tok}
				ctx := withCohortSeedContext(context.Background(), seedTarget{Groups: []string{s425Group}},
					endpoints.Endpoint{ServerURL: w.saURL, Token: tok}, saRC)
				out, err := apiref.Resolve(ctx, apiref.ResolveOptions{RC: saRC, AuthnNS: s425AuthnNS, PerPage: -1, Page: -1,
					ApiRef: templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: s425RAName, Namespace: h1NS},
						APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}})
				if err != nil {
					t.Fatalf("SETUP: apiref.Resolve: %v", err)
				}
				if got := lsdLook([]byte(fmt.Sprint(out))); got != c.want {
					t.Fatalf("RED: the widget's data is %+v, want %+v: %s", got, c.want, s425Trunc([]byte(fmt.Sprint(out))))
				}
				w.wentAs(t)
			})
		}
	}
}

// A renewal asks the informer once and then lists at the apiserver. Here the informer comes
// back while that LIST is under way: the list is decided by the same right.
func TestListSameDecision_ARenewalWhileTheInformerReturns(t *testing.T) {
	for _, c := range []struct {
		name  string
		grant lsdGrant
		want  lsdSeen
	}{
		{"none", lsdNone, lsdRefused},
		{"one_namespace", lsdNamespace, lsdOnlyY},
	} {
		t.Run(c.name, func(t *testing.T) {
			cr := lsdRA(lsdInX, "", false)
			w := newLSDWorld(t, lsdReturns, cr, s425Group, c.grant)
			rw := cache.Global()
			apiserver, err := url.Parse(w.saURL)
			if err != nil {
				t.Fatalf("SETUP: %v", err)
			}
			var asked atomic.Int64 // LISTs of the type that reached the apiserver
			front := httptest.NewServer(http.HandlerFunc(func(rec http.ResponseWriter, req *http.Request) {
				if req.URL.Path == lsdInX {
					asked.Add(1)
					rw.MarkWatchRecovered(s425CMs)
				}
				httputil.NewSingleHostReverseProxy(apiserver).ServeHTTP(rec, req)
			}))
			t.Cleanup(front.Close)
			w.saURL = front.URL
			seedCtx, _ := s425Seed(t, seedTarget{Groups: []string{s425Group}}, cr, w.saURL)
			w.wentAs(t)
			key := s425Key(t, seedCtx)
			e, ok := cache.ResolvedCache().Get(key)
			if !ok || e.Inputs == nil || !e.SeededAtBoot {
				t.Fatal("SETUP: no answer of the seed is stored to renew")
			}
			for _, k := range cache.ResolvedCache().KeysForTest() {
				if k != key {
					cache.ResolvedCache().DeleteForTest(k) // the kept whole list would answer
				}
			}
			rw.FireWatchError(s425CMs)
			if rw.IsServable(s425CMs) {
				t.Fatal("SETUP: the type must not be servable when the renewal begins")
			}
			restore := setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
				return resolveRestActionForRefresh(cache.WithBackgroundResolve(ctx),
					objects.Result{GVR: h1RAGVR, Unstructured: cr.DeepCopy()}, in, s425AuthnNS)
			})
			defer restore()
			tok := s425SAToken()
			if err := resolveAndPopulateL1(context.Background(), *e.Inputs,
				&endpoints.Endpoint{ServerURL: w.saURL, Token: tok}, &rest.Config{Host: w.saURL, BearerToken: tok}); err != nil {
				t.Fatalf("SETUP: the renewal: %v", err)
			}
			if n := asked.Load(); n != 1 || !rw.IsServable(s425CMs) {
				t.Fatalf("SETUP: the informer did not return during the renewal's LIST: %d LISTs, servable=%v", n, rw.IsServable(s425CMs))
			}
			if e, ok = cache.ResolvedCache().Get(key); !ok {
				t.Fatal("RED: the renewal left nothing stored")
			}
			if e.SeededAtBoot {
				t.Fatal("SETUP: the stored answer is still the one of the seed")
			}
			if got := lsdLook(e.RawJSON); got != c.want {
				t.Fatalf("RED: renewed %+v, want %+v: %s", got, c.want, s425Trunc(e.RawJSON))
			}
		})
	}
}
