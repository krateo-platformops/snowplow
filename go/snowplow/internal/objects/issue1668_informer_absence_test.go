package objects

// issue1668_informer_absence_test.go — #1668: a GET of an object a SERVABLE
// informer does not hold, for a caller the in-process evaluator ALLOWS, is
// answered 404 by the informer with no apiserver round trip. A DENY is never
// answered locally (the apiserver authorizes through webhooks snowplow cannot
// see, and a local 403 for a missing object beside the apiserver's answer for an
// existing one would be a timing oracle): denied or undecided, missing or
// existing, the read goes to the apiserver.
//
//	A  allowed miss -> 404, ZERO apiserver requests, not_found counted
//	D  denied miss and denied hit BOTH dial the apiserver, same path, same body
//	I  IAM-style: the in-process RBAC denies, the apiserver allows -> served by it
//	R  a resourceNames grant: the granted name is answered, any other dials
//	P  a pre-sync miss falls through (the apiserver is asked)
//	C  an object created later is served at once
//	B  the 404 equals, byte for byte, what getFromAPIServer returns
//	G  a background identity (rbac.WithBackgroundIdentity) is decided the same way
//	S  the S7 shape: GET of the caller's own ConfigMap: before the grant the
//	   apiserver answers (403), with the grant and no object a local 404 with
//	   zero calls, after create the object
//	U  fall-throughs: no identity; a namespaced GVR with no namespace; cluster scope
//	N  an evaluator error (no published snapshot) falls through
//	L  the outcome label set is closed; the log carries no identity

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/absence"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

const (
	u1668Allowed = "u1668-gets-restactions"
	u1668Named   = "u1668-gets-only-this"
	u1668Denied  = "u1668-has-no-grant"
	ns1668       = "team-b"
	s7Ns1668     = "krateo-user-layouts"
	s7User1668   = "alice"
	// first 16 hex of sha256("alice")
	s7Name1668 = "dashboard-2bd806c97f0e00af"
)

var cmGVR1668 = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

type absence1668 struct {
	rw    *cache.ResourceWatcher
	dyn   *dynamicfake.FakeDynamicClient
	srv   *httptest.Server
	calls *atomic.Int64
	// status is what the fake apiserver answers an object GET with.
	status atomic.Int64
}

func clusterRole1668(name, group, resource string, names ...string) *rbacv1.ClusterRole {
	return &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{group}, Resources: []string{resource}, Verbs: []string{"get"}, ResourceNames: names}},
	}
}

func binding1668(ns, name, user, role string) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: user}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: role},
	}
}

// the apiserver's own bodies for an object GET it refuses and one it cannot find
func apiserverBody1668(code int, gr, name, user, group, resource, ns string) string {
	if code == http.StatusNotFound {
		return `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"` + gr + ` \"` + name + `\" not found","reason":"NotFound","details":{"name":"` + name + `","group":"` + group + `","kind":"` + resource + `"},"code":404}`
	}
	return `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"` + gr + ` \"` + name + `\" is forbidden: User \"` + user + `\" cannot get resource \"` + resource + `\" in API group \"` + group + `\" in the namespace \"` + ns + `\"","reason":"Forbidden","details":{"name":"` + name + `","group":"` + group + `","kind":"` + resource + `"},"code":403}`
}

// newAbsence1668 builds a cache-on watcher whose RBAC snapshot is published and
// whose restactions and configmaps informers are synced (or only restactions
// left unregistered when preSync), over a fake apiserver that counts EVERY
// request it receives.
func newAbsence1668(t *testing.T, preSync bool, extra ...runtime.Object) *absence1668 {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	prev := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prev) })

	h := &absence1668{calls: &atomic.Int64{}}
	h.status.Store(http.StatusNotFound)
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		p := r.URL.Path
		switch {
		case p == "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case p == "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"templates.krateo.io",` +
				`"versions":[{"groupVersion":"templates.krateo.io/v1","version":"v1"}],` +
				`"preferredVersion":{"groupVersion":"templates.krateo.io/v1","version":"v1"}}]}`))
		case p == "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"v1","resources":[` +
				`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list"]}]}`))
		case p == "/apis/templates.krateo.io/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"templates.krateo.io/v1","resources":[` +
				`{"name":"restactions","singularName":"restaction","namespaced":true,"kind":"RESTAction","verbs":["get","list"]}]}`))
		default:
			name := p[strings.LastIndex(p, "/")+1:]
			code := int(h.status.Load())
			if code == http.StatusOK {
				_, _ = w.Write([]byte(`{"apiVersion":"templates.krateo.io/v1","kind":"RESTAction","metadata":{"namespace":"` + ns1668 + `","name":"` + name + `"},"spec":{"marker":"from-the-apiserver"}}`))
				return
			}
			w.WriteHeader(code)
			_, _ = w.Write([]byte(apiserverBody1668(code, "restactions.templates.krateo.io", name, u1668Denied, "templates.krateo.io", "restactions", ns1668)))
		}
	}))
	t.Cleanup(h.srv.Close)

	seed := append([]runtime.Object{
		clusterRole1668("ra-getter", serveTestGVR.Group, serveTestGVR.Resource),
		clusterRole1668("ra-getter-named", serveTestGVR.Group, serveTestGVR.Resource, "only-this"),
		binding1668(ns1668, "allowed", u1668Allowed, "ra-getter"),
		binding1668(ns1668, "named", u1668Named, "ra-getter-named"),
		newServeTestObject(ns1668, "present", "m"),
	}, extra...)
	lk := serveTestListKinds()
	lk[cmGVR1668] = "ConfigMapList"
	h.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(serveTestScheme(), lk, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), h.dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	h.rw = rw
	t.Cleanup(func() {
		rw.Stop()
		time.Sleep(50 * time.Millisecond)
	})
	gvrs := []schema.GroupVersionResource{cmGVR1668}
	if !preSync {
		gvrs = append(gvrs, serveTestGVR)
	}
	for _, g := range gvrs {
		added, syncCh := rw.EnsureResourceType(g)
		if !added {
			t.Fatalf("EnsureResourceType(%v): not added", g)
		}
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("informer %v did not sync", g)
		}
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(wctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	waitOwnRBACPublish(t, rw)
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	resetServeCounters()
	absence.ResetForTest()
	return h
}

// ctx is a caller's context, wired so that a fall-through would reach h.srv.
func (h *absence1668) ctx(user string) context.Context {
	return h.wire(ctxWithUser(user))
}

func (h *absence1668) wire(ctx context.Context) context.Context {
	return xcontext.BuildContext(ctx,
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: h.srv.URL, Token: "t"}))
}

func ref1668(ns, name string) templatesv1.ObjectReference { return serveTestRef(ns, name) }

func cmRef1668(ns, name string) templatesv1.ObjectReference {
	return templatesv1.ObjectReference{
		Reference:  templatesv1.Reference{Name: name, Namespace: ns},
		APIVersion: "v1", Resource: "configmaps",
	}
}

func absence1668Count(outcome string) uint64 { return InformerAbsenceSnapshot()[outcome] }

func errJSON1668(t *testing.T, res Result) string {
	t.Helper()
	if res.Err == nil {
		t.Fatalf("no error in result")
	}
	b, err := json.Marshal(res.Err)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestIssue1668_A_AllowedAbsenceIs404WithNoApiserverCall(t *testing.T) {
	h := newAbsence1668(t, false)
	res := Get(h.ctx(u1668Allowed), ref1668(ns1668, "app-theme"))
	if res.Err == nil || res.Err.Code != http.StatusNotFound || string(res.Err.Reason) != "NotFound" {
		t.Fatalf("want the 404 NotFound, got %+v", res.Err)
	}
	if res.Unstructured != nil || res.PerIdentityDenied {
		t.Errorf("a 404 serves nothing and is not a deny: %+v", res)
	}
	if n := h.calls.Load(); n != 0 {
		t.Errorf("RED: the absence made %d apiserver request(s), want 0", n)
	}
	if got := absence1668Count("not_found"); got != 1 {
		t.Errorf("not_found = %d, want 1", got)
	}
	if s := ObjectsGetStatsSnapshot(); s.ApiserverFallthrough != 0 {
		t.Errorf("a decided absence is not an apiserver fall-through: %+v", s)
	}
}

// D — a denied caller's read of a MISSING object and of an EXISTING one take the
// same path: both reach the apiserver, whose body they both return. Nothing is
// answered locally, so timing and body say nothing about existence.
func TestIssue1668_D_DeniedMissAndDeniedHitBothDialTheApiserver(t *testing.T) {
	h := newAbsence1668(t, false)
	h.status.Store(http.StatusForbidden) // the apiserver's own answer to a caller with no grant
	ctx := h.ctx(u1668Denied)

	missing := Get(ctx, ref1668(ns1668, "app-theme"))
	afterMiss := h.calls.Load()
	if afterMiss == 0 {
		t.Fatalf("RED: a denied read of a missing object was answered locally (0 apiserver requests)")
	}
	existing := Get(ctx, ref1668(ns1668, "present"))
	if h.calls.Load() <= afterMiss {
		t.Fatalf("RED: a denied read of an existing object did not reach the apiserver")
	}
	for name, res := range map[string]Result{"missing": missing, "existing": existing} {
		if res.Err == nil || res.Err.Code != http.StatusForbidden || res.Unstructured != nil {
			t.Fatalf("%s: want the apiserver's 403, got %+v", name, res.Err)
		}
	}
	if s := InformerAbsenceSnapshot(); s["not_found"] != 0 || s["denied_deferred"] != 1 {
		t.Errorf("the denied miss is counted once as deferred and never as an answer: %v", s)
	}
}

// I — GKE authorizes through IAM, a webhook authorizer snowplow's in-process
// RBAC cannot see: the caller is denied here and allowed there. The apiserver
// serves it (a local deny would have been spurious).
func TestIssue1668_I_AnIAMOnlyAllowIsServedByTheApiserver(t *testing.T) {
	h := newAbsence1668(t, false)
	h.status.Store(http.StatusOK)
	res := Get(h.ctx(u1668Denied), ref1668(ns1668, "iam-granted"))
	if res.Err != nil || res.Unstructured == nil {
		t.Fatalf("RED: an IAM-allowed caller was not served by the apiserver: %+v", res.Err)
	}
	if got, _, _ := unstructuredString(res.Unstructured.Object, "spec", "marker"); got != "from-the-apiserver" {
		t.Errorf("served %v, want the apiserver's object", res.Unstructured.Object)
	}
	if h.calls.Load() == 0 {
		t.Errorf("the read never reached the apiserver")
	}
}

func TestIssue1668_R_AResourceNamesGrantDecidesPerName(t *testing.T) {
	h := newAbsence1668(t, false)
	ctx := h.ctx(u1668Named)
	if res := Get(ctx, ref1668(ns1668, "only-this")); res.Err == nil || res.Err.Code != http.StatusNotFound {
		t.Fatalf("the granted name must answer 404, got %+v", res.Err)
	}
	if n := h.calls.Load(); n != 0 {
		t.Fatalf("RED: the granted name made %d apiserver request(s), want 0", n)
	}
	if res := Get(ctx, ref1668(ns1668, "something-else")); res.Err == nil || h.calls.Load() == 0 {
		t.Fatalf("a name outside resourceNames must go to the apiserver (calls %d), got %+v", h.calls.Load(), res.Err)
	}
}

func TestIssue1668_P_APreSyncMissFallsThrough(t *testing.T) {
	h := newAbsence1668(t, true) // restactions not registered: not servable
	res := Get(h.ctx(u1668Allowed), ref1668(ns1668, "app-theme"))
	if h.calls.Load() == 0 {
		t.Fatalf("RED: a miss on a not-yet-servable informer must ask the apiserver, which was never called (res=%+v)", res.Err)
	}
	if got := absence1668Count("not_found") + absence1668Count("forbidden"); got != 0 {
		t.Errorf("a pre-sync miss must not be answered from the informer, counted %d", got)
	}
}

func TestIssue1668_C_AnObjectCreatedLaterIsServedAtOnce(t *testing.T) {
	h := newAbsence1668(t, false)
	ctx := h.ctx(u1668Allowed)
	if res := Get(ctx, ref1668(ns1668, "late")); res.Err == nil || res.Err.Code != http.StatusNotFound {
		t.Fatalf("before the create: want 404, got %+v", res.Err)
	}
	if _, err := h.dyn.Resource(serveTestGVR).Namespace(ns1668).Create(context.Background(),
		newServeTestObject(ns1668, "late", "m-late"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		res := Get(ctx, ref1668(ns1668, "late"))
		if res.Err == nil && res.Unstructured != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the created object was never served; last=%+v", res.Err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := h.calls.Load(); n != 0 {
		t.Errorf("RED: %d apiserver request(s), want 0", n)
	}
}

// B — the 404 equals the apiserver's: the same Status the dial returns for the
// apiserver's own 404 of the same read.
func TestIssue1668_B_The404EqualsTheApiservers(t *testing.T) {
	h := newAbsence1668(t, false)
	const name = "app-theme"

	// 404
	ours := Get(h.ctx(u1668Allowed), ref1668(ns1668, name))
	if n := h.calls.Load(); n != 0 {
		t.Fatalf("ours dialled %d time(s)", n)
	}
	h.status.Store(http.StatusNotFound)
	theirs := getFromAPIServer(h.ctx(u1668Allowed), ref1668(ns1668, name))
	if a, b := errJSON1668(t, ours), errJSON1668(t, theirs); a != b {
		t.Errorf("404 body differs\n ours:   %s\n apiserver: %s", a, b)
	}
}

// G — the identity a background resolve runs under (the prewarm seed, the
// refresher) is built by rbac.WithBackgroundIdentity and decided the same way.
func TestIssue1668_G_ABackgroundIdentityIsDecidedTheSameWay(t *testing.T) {
	h := newAbsence1668(t, false)
	allowed := h.wire(rbac.WithBackgroundIdentity(context.Background(), u1668Allowed, nil))
	denied := h.wire(rbac.WithBackgroundIdentity(context.Background(), u1668Denied, []string{"some-group"}))
	if res := Get(allowed, ref1668(ns1668, "app-theme")); res.Err == nil || res.Err.Code != http.StatusNotFound {
		t.Fatalf("allowed background identity: want 404, got %+v", res.Err)
	}
	if n := h.calls.Load(); n != 0 {
		t.Fatalf("RED: the allowed background identity made %d apiserver request(s), want 0", n)
	}
	h.status.Store(http.StatusForbidden)
	if res := Get(denied, ref1668(ns1668, "app-theme")); res.Err == nil || res.Err.Code != http.StatusForbidden || h.calls.Load() == 0 {
		t.Fatalf("denied background identity: want the apiserver's 403 (calls %d), got %+v", h.calls.Load(), res.Err)
	}
}

// S — the S7 shape: an RA GET stage on the caller's own ConfigMap, named by a
// digest of the username. 403 before the grant, 404 before the object exists,
// the object after.
func TestIssue1668_S7_OwnConfigMapShape(t *testing.T) {
	h := newAbsence1668(t, false)
	ctx := h.ctx(s7User1668)
	ref := cmRef1668(s7Ns1668, s7Name1668)

	// Before the grant the apiserver answers (here: its own 403 for the
	// ConfigMap), whether or not the object exists.
	h.status.Store(http.StatusForbidden)
	if res := Get(ctx, ref); res.Err == nil || res.Err.Code != http.StatusForbidden || h.calls.Load() == 0 {
		t.Fatalf("before the grant: want the apiserver's 403 (calls %d), got %+v", h.calls.Load(), res.Err)
	}

	// the grant: a ClusterRole on exactly that name, bound in the namespace
	for _, o := range []*rbacv1.ClusterRole{clusterRole1668("own-cm", "", "configmaps", s7Name1668)} {
		mustCreate1668(t, h, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}, "", o)
	}
	mustCreate1668(t, h, schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}, s7Ns1668,
		binding1668(s7Ns1668, "own-cm", s7User1668, "own-cm"))
	waitFor1668(t, "the grant", func() bool {
		cache.RebuildRBACSnapshotForTest(h.rw)
		res := Get(ctx, ref)
		return res.Err != nil && res.Err.Code == http.StatusNotFound && res.Err.Message != "" && !strings.Contains(res.Err.Message, "forbidden")
	})
	// With the grant and no object: a local 404, zero further apiserver calls.
	before := h.calls.Load()
	if res := Get(ctx, ref); res.Err == nil || res.Err.Code != http.StatusNotFound {
		t.Fatalf("granted, no object: want 404, got %+v", res.Err)
	}
	if n := h.calls.Load(); n != before {
		t.Errorf("RED: the granted 404 made %d apiserver request(s)", n-before)
	}

	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": s7Ns1668, "name": s7Name1668},
		"data":     map[string]any{"layout": "x"},
	}}
	if _, err := h.dyn.Resource(cmGVR1668).Namespace(s7Ns1668).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor1668(t, "the object", func() bool {
		res := Get(ctx, ref)
		return res.Err == nil && res.Unstructured != nil
	})
}

func mustCreate1668(t *testing.T, h *absence1668, gvr schema.GroupVersionResource, ns string, o runtime.Object) {
	t.Helper()
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(o)
	if err != nil {
		t.Fatal(err)
	}
	var cerr error
	if ns == "" {
		_, cerr = h.dyn.Resource(gvr).Create(context.Background(), &unstructured.Unstructured{Object: u}, metav1.CreateOptions{})
	} else {
		_, cerr = h.dyn.Resource(gvr).Namespace(ns).Create(context.Background(), &unstructured.Unstructured{Object: u}, metav1.CreateOptions{})
	}
	if cerr != nil {
		t.Fatal(cerr)
	}
}

func waitFor1668(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// U — whenever the verdict is not trustworthy the read dials as before.
func TestIssue1668_U_UndecidedVerdictsFallThrough(t *testing.T) {
	t.Run("no identity", func(t *testing.T) {
		h := newAbsence1668(t, false)
		_ = Get(h.wire(context.Background()), ref1668(ns1668, "app-theme"))
		if h.calls.Load() == 0 {
			t.Fatalf("RED: no identity must fall through to the apiserver")
		}
	})
	t.Run("namespaced GVR, no namespace", func(t *testing.T) {
		h := newAbsence1668(t, false)
		prev := absence.ScopeFn
		absence.ScopeFn = func(schema.GroupVersionResource) (bool, error) { return true, nil }
		t.Cleanup(func() { absence.ScopeFn = prev })
		_ = Get(h.ctx(u1668Allowed), ref1668("", "app-theme"))
		if h.calls.Load() == 0 {
			t.Fatalf("RED: a namespaced GVR with no namespace must fall through")
		}
	})
	t.Run("cluster-scoped GVR, no namespace", func(t *testing.T) {
		h := newAbsence1668(t, false)
		prev := absence.ScopeFn
		absence.ScopeFn = func(schema.GroupVersionResource) (bool, error) { return false, nil }
		t.Cleanup(func() { absence.ScopeFn = prev })
		// the allowed user has only a namespaced binding: denied at cluster scope,
		// so the read goes to the apiserver (never a local 403)
		h.status.Store(http.StatusForbidden)
		res := Get(h.ctx(u1668Allowed), ref1668("", "app-theme"))
		if res.Err == nil || res.Err.Code != http.StatusForbidden || h.calls.Load() == 0 {
			t.Fatalf("want the apiserver's 403 (calls %d), got %+v", h.calls.Load(), res.Err)
		}
	})
}

// L — the counter's labels are a closed set, and the decision logs no identity.
func TestIssue1668_L_ClosedLabelsAndNoIdentityInLogs(t *testing.T) {
	if len(InformerAbsenceOutcomes) != 2 || InformerAbsenceOutcomes[0] != "not_found" || InformerAbsenceOutcomes[1] != "denied_deferred" {
		t.Fatalf("outcome set = %v", InformerAbsenceOutcomes)
	}
	if len(InformerAbsenceSnapshot()) != len(InformerAbsenceOutcomes) {
		t.Fatalf("snapshot keys %v do not match the closed set", InformerAbsenceSnapshot())
	}
	h := newAbsence1668(t, false)
	var buf bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	for _, user := range []string{u1668Allowed, u1668Denied} {
		ctx := xcontext.BuildContext(h.ctx(user), xcontext.WithLogger(lg))
		_ = Get(ctx, ref1668(ns1668, "app-theme"))
	}
	if strings.Contains(buf.String(), u1668Allowed) || strings.Contains(buf.String(), u1668Denied) {
		t.Errorf("RED: the log carries an identity:\n%s", buf.String())
	}
}

// N — an evaluator ERROR (no RBAC snapshot published) is not a verdict: even a
// caller who would be allowed is sent to the apiserver.
func TestIssue1668_N_AnEvaluatorErrorFallsThrough(t *testing.T) {
	h := newAbsence1668(t, false)
	cache.PublishRBACSnapshotForTest(nil) // the watcher stays; no RBAC snapshot is published
	t.Cleanup(func() { cache.RebuildRBACSnapshotForTest(h.rw) })
	if res, ok := answerAbsence(h.ctx(u1668Allowed), serveTestGVR, ns1668, "app-theme"); ok {
		t.Fatalf("RED: an evaluator error was answered: %+v", res.Err)
	}
	_ = Get(h.ctx(u1668Allowed), ref1668(ns1668, "app-theme"))
	if h.calls.Load() == 0 {
		t.Fatalf("RED: the read must reach the apiserver")
	}
}
