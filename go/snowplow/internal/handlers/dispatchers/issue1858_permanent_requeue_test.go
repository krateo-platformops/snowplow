//go:build unit

package dispatchers

// issue1858_permanent_requeue_test.go — #1858 falsifiers, end to end.
//
// A RESTAction whose LIST stage reads an API group the cluster does not serve,
// seeded through the REAL seedOneRestaction (real restactions.Resolve, real
// branch-C dispatch, a fake apiserver that answers what a real one answers for
// an unserved group: discovery without the group, and 404 for its paths),
// inside the REAL engine (processScope → seedScopeYielding →
// classifyEngineSeedErr → finalizeBootReEnqueue). The seams: the RESTAction CR
// fetch (seedObjectsGetFn), the RA target GVR (restActionTargetGVRFn), the
// cohort enumerator (enumeratePrewarmTargetsForGVRFn) and the scope budget
// (never a deadline). The walk is not run: the scope handler hands
// seedScopeYielding the refs a walk would have harvested.
//
// Every engine arm runs a LOCAL engine (newTestEngine). The process singleton's
// queue is watched too: before #1858 a gvr-discovered or keep-warm pass
// enqueued its boot re-walk there unconditionally (the legacy tail), so a boot
// scope appearing on it is the defect.
//
// Item 1a: a seed whose read's TYPE is not served is a permanent answer (no
// failed set, no re-queue, INFO once per discovery epoch, no ERROR stage line);
// a 404 for a missing OBJECT of a served type keeps the operational retry path.
// Item 3: one re-queue rule for every pass kind, progress measured on the
// failing set, so a cohort key rotation before every boot pass (a binding ADD)
// no longer keeps the re-walks going.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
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
	k8stesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

const (
	// A LIST of a group the apiserver does not serve, no continueOnError, and a
	// filter that reads the step: the resolve FAILS with the step's 404.
	t1858UnservedRA   = "t1858-unserved-filtered"
	t1858UnservedPath = "/apis/agents.example.io/v1alpha2/namespaces/x/agents"
	// The same shape on a SERVED type: a GET of a configmap that does not exist.
	// The 404 is a missing OBJECT (it may appear later): stays operational.
	t1858MissingObjRA   = "t1858-missing-object"
	t1858MissingObjPath = "/api/v1/namespaces/x/configmaps/t1858-not-there"
	// A deterministic OPERATIONAL failer on a served type: the filter errors.
	t1858JQFailRA = "t1858-jq-failer"
	// A healthy RESTAction beside them.
	t1858HealthyRA = "t1858-healthy"
	// Review F6: the unserved LIST first, then a GET the apiserver answers 503
	// (retryable). Neither declares continueOnError.
	t1858MixedRA         = "t1858-unserved-plus-503"
	t1858UnavailablePath = "/api/v1/namespaces/x/configmaps/t1858-unavailable"
	// Review R2-1: the unserved LIST, then a stage that fails another way: a
	// truncation (its endpointRef Secret does not exist), a userAccessFilter
	// on a POST (refused, #1281), a write a background resolve does not send.
	t1858TruncRA      = "t1858-unserved-plus-truncation"
	t1858UAFRefusedRA = "t1858-unserved-plus-uaf-post"
	t1858WriteRA      = "t1858-unserved-plus-write"
	// The body a real apiserver returns for a path of an unserved group.
	t1858NotFoundBody = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",` +
		`"message":"the server could not find the requested resource","reason":"NotFound","details":{},"code":404}`
)

type t1858Server struct {
	srv         *httptest.Server
	unservedLst atomic.Int64 // the unserved stage's LIST itself
}

func newT1858Server(t *testing.T) *t1858Server {
	t.Helper()
	s := &t1858Server{}
	tok := s425SAToken()
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ") != tok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if body, ok := t1858Discovery(r.URL.Path); ok {
			_, _ = w.Write([]byte(body))
			return
		}
		if r.URL.Path == t1858UnservedPath {
			s.unservedLst.Add(1)
		}
		if r.URL.Path == t1858UnavailablePath {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"ServiceUnavailable","code":503}`))
			return
		}
		if body, ok := s425Objects(r.URL.Path); ok {
			b, _ := json.Marshal(body)
			_, _ = w.Write(b)
			return
		}
		// Every other path, the unserved group's included: the apiserver's 404.
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(t1858NotFoundBody))
	}))
	t.Cleanup(s.srv.Close)
	return s
}

// t1858Discovery answers the discovery documents of the served groups (core,
// rbac, templates.krateo.io); agents.example.io is absent.
func t1858Discovery(path string) (string, bool) {
	gv := func(g, v string) string {
		return `{"groupVersion":"` + g + "/" + v + `","version":"` + v + `"}`
	}
	switch path {
	case "/api":
		return `{"kind":"APIVersions","versions":["v1"],"serverAddressByClientCIDRs":[]}`, true
	case "/apis":
		return `{"kind":"APIGroupList","apiVersion":"v1","groups":[` +
			`{"name":"rbac.authorization.k8s.io","versions":[` + gv("rbac.authorization.k8s.io", "v1") + `],"preferredVersion":` + gv("rbac.authorization.k8s.io", "v1") + `},` +
			`{"name":"templates.krateo.io","versions":[` + gv("templates.krateo.io", "v1") + `],"preferredVersion":` + gv("templates.krateo.io", "v1") + `}]}`, true
	case "/api/v1":
		return `{"kind":"APIResourceList","groupVersion":"v1","resources":[` +
			`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list","watch"]}]}`, true
	case "/apis/rbac.authorization.k8s.io/v1":
		return `{"kind":"APIResourceList","groupVersion":"rbac.authorization.k8s.io/v1","resources":[` +
			`{"name":"clusterrolebindings","namespaced":false,"kind":"ClusterRoleBinding","verbs":["get","list","watch"]},` +
			`{"name":"clusterroles","namespaced":false,"kind":"ClusterRole","verbs":["get","list","watch"]},` +
			`{"name":"rolebindings","namespaced":true,"kind":"RoleBinding","verbs":["get","list","watch"]},` +
			`{"name":"roles","namespaced":true,"kind":"Role","verbs":["get","list","watch"]}]}`, true
	case "/apis/templates.krateo.io/v1":
		return `{"kind":"APIResourceList","groupVersion":"templates.krateo.io/v1","resources":[` +
			`{"name":"restactions","namespaced":true,"kind":"RESTAction","verbs":["get","list","watch"]}]}`, true
	}
	return "", false
}

func t1858RA(name, filter string, stages ...map[string]any) *unstructured.Unstructured {
	api := make([]any, 0, len(stages))
	for _, s := range stages {
		api = append(api, s)
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": name, "namespace": h1NS},
		"spec":       map[string]any{"api": api},
	}}
	if filter != "" {
		_ = unstructured.SetNestedField(u.Object, filter, "spec", "filter")
	}
	return u
}

func t1858Ref(name string) templatesv1.ObjectReference {
	return templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: name, Namespace: h1NS},
		APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}
}

// t1858Dyn is the fixture's fake apiserver client, so an arm can ADD an RBAC
// object through the real informer path.
var t1858Dyn *dynamicfake.FakeDynamicClient

// t1858World installs the fixture: the s425 RBAC world (group "portal" may read
// configmaps in ns x; snowplow's own SA serves un-narrowed), the CRs behind
// seedObjectsGetFn, and the fake apiserver.
func t1858World(t *testing.T) (*t1858Server, endpoints.Endpoint, *rest.Config) {
	t.Helper()
	s425Env(t)
	t1858BuildWatcher(t)
	srv := newT1858Server(t)
	crs := map[string]*unstructured.Unstructured{
		t1858UnservedRA: t1858RA(t1858UnservedRA, `{names: (.agents.items | map(.metadata.name))}`,
			map[string]any{"name": "agents", "path": t1858UnservedPath}),
		t1858MixedRA: t1858RA(t1858MixedRA, `{names: (.agents.items | map(.metadata.name)), cm: .unavailable}`,
			map[string]any{"name": "agents", "path": t1858UnservedPath},
			map[string]any{"name": "unavailable", "path": t1858UnavailablePath}),
		t1858TruncRA: t1858RA(t1858TruncRA, `{names: (.agents.items | map(.metadata.name))}`,
			map[string]any{"name": "agents", "path": t1858UnservedPath},
			map[string]any{"name": "ext", "path": "/api/v1/namespaces/x/configmaps",
				"endpointRef": map[string]any{"name": "t1858-no-such-endpoint", "namespace": "krateo-system"}}),
		t1858UAFRefusedRA: t1858RA(t1858UAFRefusedRA, `{names: (.agents.items | map(.metadata.name))}`,
			map[string]any{"name": "agents", "path": t1858UnservedPath},
			map[string]any{"name": "uafpost", "path": "/api/v1/namespaces/x/configmaps", "verb": "POST",
				"userAccessFilter": map[string]any{"verb": "list", "resource": "configmaps"}}),
		t1858WriteRA: t1858RA(t1858WriteRA, `{names: (.agents.items | map(.metadata.name))}`,
			map[string]any{"name": "agents", "path": t1858UnservedPath},
			map[string]any{"name": "write", "path": "/api/v1/namespaces/x/configmaps", "verb": "POST",
				"payload": `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"t1858-w"}}`}),
		t1858MissingObjRA: t1858RA(t1858MissingObjRA, `{names: (.cm.items | map(.metadata.name))}`,
			map[string]any{"name": "cm", "path": t1858MissingObjPath}),
		t1858JQFailRA: t1858RA(t1858JQFailRA, `{x: (.cms.items | error("t1858 deterministic filter error"))}`,
			map[string]any{"name": "cms", "path": s425PathListX()}),
		t1858HealthyRA: t1858RA(t1858HealthyRA, "",
			map[string]any{"name": "cms", "path": s425PathListX(), "continueOnError": true}),
	}
	prev := seedObjectsGetFn
	seedObjectsGetFn = func(_ context.Context, ref templatesv1.ObjectReference) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: crs[ref.Name].DeepCopy()}
	}
	t.Cleanup(func() { seedObjectsGetFn = prev })
	tok := s425SAToken()
	saEP := endpoints.Endpoint{ServerURL: srv.srv.URL, Token: tok}
	restoreSA := restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		ep := saEP
		return &ep, nil
	})
	t.Cleanup(restoreSA)
	return srv, saEP, &rest.Config{Host: srv.srv.URL, BearerToken: tok}
}

func t1858BuildWatcher(t *testing.T) {
	t.Helper()
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	cache.ResetRBACSubGenForTest()
	cache.ResetPendingSubGenBumpsForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)

	const rbacAPI = "rbac.authorization.k8s.io"
	crbGVR := schema.GroupVersionResource{Group: rbacAPI, Version: "v1", Resource: "clusterrolebindings"}
	crGVR := schema.GroupVersionResource{Group: rbacAPI, Version: "v1", Resource: "clusterroles"}
	rbGVR := schema.GroupVersionResource{Group: rbacAPI, Version: "v1", Resource: "rolebindings"}
	rGVR := schema.GroupVersionResource{Group: rbacAPI, Version: "v1", Resource: "roles"}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		h1RAGVR: "RESTActionList", h1WidgetGVR: "PanelList",
		crbGVR: "ClusterRoleBindingList", crGVR: "ClusterRoleList",
		rbGVR: "RoleBindingList", rGVR: "RoleList", s425CMs: "ConfigMapList",
	}
	crb := func(name, uid string, s rbacv1.Subject) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid)},
			Subjects:   []rbacv1.Subject{s},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacAPI, Kind: "ClusterRole", Name: "ra-reader"},
		}
	}
	seed := []runtime.Object{
		&rbacv1.ClusterRole{
			ObjectMeta: metav1.ObjectMeta{Name: "ra-reader"},
			Rules: []rbacv1.PolicyRule{{Verbs: []string{"get", "list"},
				APIGroups: []string{h1RAGVR.Group}, Resources: []string{h1RAGVR.Resource}}},
		},
		crb("s425-portal-ra", "uid-s425-portal", rbacv1.Subject{Kind: "Group", APIGroup: rbacAPI, Name: s425Group}),
		crb("s425-snowplow-ra", "uid-s425-snowplow", rbacv1.Subject{Kind: "ServiceAccount", Namespace: "krateo-system", Name: "snowplow-s425"}),
		&rbacv1.Role{
			ObjectMeta: metav1.ObjectMeta{Namespace: s425NSAllowed, Name: "cm-reader"},
			Rules:      []rbacv1.PolicyRule{{Verbs: []string{"get", "list"}, APIGroups: []string{""}, Resources: []string{"configmaps"}}},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: s425NSAllowed, Name: "portal-cm", UID: types.UID("uid-s425-rb-portal")},
			Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: rbacAPI, Name: s425Group}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacAPI, Kind: "Role", Name: "cm-reader"},
		},
		s425CM(s425NSAllowed, s425ObjY, s425SentinelY),
		s425CM(s425NSDenied, s425ObjW, s425SentinelW),
	}
	// Should an informer be spawned for the unserved group, its LIST gets what a
	// real apiserver answers (404), never a fake-client panic.
	agentsGVR := schema.GroupVersionResource{Group: "agents.example.io", Version: "v1alpha2", Resource: "agents"}
	listKinds[agentsGVR] = "AgentList"
	wctx, wcancel := context.WithCancel(context.Background())
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	t1858Dyn = dyn
	dyn.PrependReactor("*", "agents", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewGenericServerResponse(404, "list", agentsGVR.GroupResource(), "", "", 0, false)
	})
	// The configmaps informer's LIST is refused: it never syncs, so branch C
	// (the SA *rest.Config) serves every configmaps stage.
	dyn.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(s425CMs.GroupResource(), "", nil)
	})
	rw, err := cache.NewResourceWatcher(wctx, dyn)
	if err != nil {
		wcancel()
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, 5*time.Second); err != nil {
		rw.Stop()
		wcancel()
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	rw.WaitQuietForTest(t) // the RBAC handlers know the first LISTs: none of them moves a key later
	cache.RebuildRBACSnapshotForTest(rw)
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() {
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
}

// t1858AddBinding ADDs a ClusterRoleBinding naming the group-only cohort (a
// roll applying a binding; #253: an ADD never skips).
func t1858AddBinding(t *testing.T, name string) {
	t.Helper()
	crb := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: s425Group}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "ra-reader"},
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(crb)
	if err != nil {
		t.Fatalf("to unstructured: %v", err)
	}
	gvr := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
	if _, err := t1858Dyn.Resource(gvr).Create(context.Background(), &unstructured.Unstructured{Object: m}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create binding: %v", err)
	}
}

func t1858CohortSA() cache.PrewarmTarget {
	return cache.PrewarmTarget{BindingUID: "C:uid-s425-snowplow", Subject: cache.SubjectIdentity{Username: s425SnowplowSA},
		GVR: h1RAGVR, Verb: "list", CollapsedBindings: 1}
}

func t1858CohortGroup() cache.PrewarmTarget {
	return cache.PrewarmTarget{BindingUID: "C:uid-s425-portal", Subject: cache.SubjectIdentity{Groups: []string{s425Group}},
		GVR: h1RAGVR, Verb: "list", CollapsedBindings: 2}
}

func t1858CountLines(text, msg, level string) int {
	n := 0
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, `"msg":"`+msg+`"`) {
			continue
		}
		if level == "" || strings.Contains(line, `"level":"`+level+`"`) {
			n++
		}
	}
	return n
}

// ── Item 1a: one seed unit ───────────────────────────────────────────────────

// seedOnce seeds ra once for the un-narrowed SA cohort and returns its error.
func t1858SeedOnce(t *testing.T, ra string) error {
	t.Helper()
	_, saEP, saRC := t1858World(t)
	ctx := withCohortSeedContext(context.Background(), seedTarget{Username: s425SnowplowSA}, saEP, saRC)
	return seedOneRestaction(ctx, t1858Ref(ra), s425AuthnNS, seedModeBoot)
}

// A read of an UNSERVED type is a permanent answer: discovery, asked by the
// seed's classifier, says not served, and it is not an operational failure. RED on main
// (the 404 fell to the operational default; no typed verdict on the chain).
func TestIssue1858_UnservedTypeSeed_IsNotOperational(t *testing.T) {
	err := t1858SeedOnce(t, t1858UnservedRA)
	if err == nil {
		t.Fatalf("PRE: the unserved-type RESTAction's resolve must fail (its filter reads the failed step)")
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("the apiserver's 404 must still be on the chain (status mapping unchanged); got %v", err)
	}
	if !restactionsapi.NotServedAnswer(context.Background(), err) {
		t.Fatalf("discovery must answer not served for the seed error's read; chain: %v", err)
	}
	if got := classifySeedErr(context.Background(), err); got == seedFailOperational {
		t.Fatalf("an unserved type is a permanent answer, not an operational failure; classifySeedErr = operational")
	}
}

// The precision side: a 404 for a missing OBJECT of a SERVED type (discovery
// lists configmaps) keeps the operational retry path — the object may appear.
func TestIssue1858_MissingObjectOfServedType_StaysOperational(t *testing.T) {
	err := t1858SeedOnce(t, t1858MissingObjRA)
	if err == nil {
		t.Fatalf("PRE: the missing-object RESTAction's resolve must fail (its filter reads the failed step)")
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("PRE: the failure must be the apiserver's 404; got %v", err)
	}
	if restactionsapi.NotServedAnswer(context.Background(), err) {
		t.Fatalf("a missing object of a served type must NOT be a not-served answer; chain: %v", err)
	}
	if got := classifySeedErr(context.Background(), err); got != seedFailOperational {
		t.Fatalf("a missing object may appear later: it must stay operational (retried); classifySeedErr = %d", got)
	}
}

// Review F6: a unit is not-served only when EVERY failure of its resolve is a
// read of an unserved type. Here the unserved LIST fails first and a GET fails
// with a retryable 503 after it: the unit stays operational (re-queued). RED on
// 3f2ed407 (the first failing stage decided the unit: not-served).
func TestIssue1858_NotServedPlus503_StaysOperational(t *testing.T) {
	err := t1858SeedOnce(t, t1858MixedRA)
	if err == nil {
		t.Fatalf("PRE: the mixed RESTAction's resolve must fail")
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("PRE: the reported (first) failure must be the unserved LIST's 404; got %v", err)
	}
	if got := classifySeedErr(context.Background(), err); got != seedFailOperational {
		t.Fatalf("a unit with a retryable failure beside a not-served read must stay operational; classifySeedErr = %d (%v)", got, err)
	}
}

// Review R2-1: the failures that are not item errors decide too. After the
// unserved LIST (a not-served candidate, reported as the resolve's failure),
// a later stage fails: a truncating exit (its endpointRef cannot be resolved:
// operational, maybe transient), a refusal of a userAccessFilter on a POST, a
// write a background resolve does not send. Each keeps the unit operational
// (re-queued). The first two each fail when their own record is dropped (the
// truncation record in resolve.go; uaf_non_read.go). The write is refused
// through its item error (recordItemErrorAs), so it does not reach the
// unsent-write catch-all (undialled_write.go); that record and the
// access-stage exit (taken only on a caller cancellation) have no arm.
func TestIssue1858_NotServedPlusNonItemFailure_StaysOperational(t *testing.T) {
	for _, c := range []struct{ ra, record string }{
		{t1858TruncRA, "the truncation record (resolve.go, runStageTraced exit)"},
		{t1858UAFRefusedRA, "the userAccessFilter refusal record (uaf_non_read.go)"},
		{t1858WriteRA, "the write's item-error record (recordItemErrorAs)"},
	} {
		t.Run(c.ra, func(t *testing.T) {
			err := t1858SeedOnce(t, c.ra)
			if err == nil {
				t.Fatalf("PRE: the resolve must fail")
			}
			if !apierrors.IsNotFound(err) {
				t.Fatalf("PRE: the reported (first) failure must be the unserved LIST's 404; got %v", err)
			}
			if got := classifySeedErr(context.Background(), err); got != seedFailOperational {
				t.Fatalf("a later non-item failure must keep the unit operational (%s); classifySeedErr = %d (%v)", c.record, got, err)
			}
		})
	}
}

// ── The engine ───────────────────────────────────────────────────────────────

type t1858Run struct {
	kinds          []prewarmScopeKind
	opFail         []int
	errStageLines  []int
	unservedLists  []int64
	notServedLines int
	converged      int
	singletonBoots int
	logText        string
}

func (r t1858Run) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "passes=%d converged_with_skips=%d not_served_lines=%d singleton_boot_enqueues=%d\n",
		len(r.kinds), r.converged, r.notServedLines, r.singletonBoots)
	for i := range r.kinds {
		fmt.Fprintf(&b, "  pass %2d kind=%-14s operational_failure=%d ERROR-stage-lines=%d unserved-list-dials=%d\n",
			i+1, r.kinds[i], r.opFail[i], r.errStageLines[i], r.unservedLists[i])
	}
	return b.String()
}

// t1858Engine drives a LOCAL engine synchronously. triggers fire in order, each
// once the queue drained. before(pass, kind) runs at the top of every pass.
// maxPasses caps the total (a non-converging RED).
func t1858Engine(t *testing.T, raNames []string, triggers []prewarmScopeKind, maxPasses int,
	before func(t *testing.T, e *prewarmEngine, pass int, kind prewarmScopeKind)) t1858Run {
	t.Helper()
	srv, saEP, saRC := t1858World(t)
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	zeroCustomerInFlight()
	resetFirstNavLatchForTest()
	buf := captureDefaultSlogForTest(t, slog.LevelDebug)

	prevTO := prewarmScopeTimeoutFn
	prewarmScopeTimeoutFn = func(prewarmScope) time.Duration { return time.Hour }
	t.Cleanup(func() { prewarmScopeTimeoutFn = prevTO })
	prevGVR := restActionTargetGVRFn
	restActionTargetGVRFn = func(context.Context, templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
		return h1RAGVR, raTargetFound
	}
	t.Cleanup(func() { restActionTargetGVRFn = prevGVR })
	prevEnum := enumeratePrewarmTargetsForGVRFn
	enumeratePrewarmTargetsForGVRFn = func(schema.GroupVersionResource, string) []cache.PrewarmTarget {
		return []cache.PrewarmTarget{t1858CohortSA(), t1858CohortGroup()}
	}
	t.Cleanup(func() { enumeratePrewarmTargetsForGVRFn = prevEnum })

	// The process singleton: a boot scope enqueued there by a pass of this
	// local engine is the pre-#1858 legacy tail. Drained on cleanup.
	single := prewarmEngineSingleton()
	singleBefore := single.queue.Len()
	t.Cleanup(func() {
		for single.queue.Len() > singleBefore {
			s, _ := single.queue.Get()
			single.queue.Done(s)
			single.queue.Forget(s)
		}
	})

	var refs []templatesv1.ObjectReference
	for _, n := range raNames {
		refs = append(refs, t1858Ref(n))
	}
	e := newTestEngine()
	e.yieldPoll = 2 * time.Millisecond
	var run t1858Run
	pass := 0
	e.scopeHandler = func(ctx context.Context, s prewarmScope) error {
		pass++
		if before != nil {
			before(t, e, pass, s.kind)
		}
		mode := seedModeBoot
		switch s.kind {
		case scopeKindGVRDiscovered:
			mode = seedModeGVRDiscovered
		case scopeKindKeepwarm:
			mode = seedModeKeepwarm
		}
		_, rctx := engineBootRewalkCtx(ctx, rePrewarmDeps{saEP: saEP, saRC: saRC, authnNS: s425AuthnNS})
		l0, off := srv.unservedLst.Load(), len(buf.String())
		err := seedScopeYielding(rctx, refs, nil, saEP, saRC, s425AuthnNS, mode)
		txt := buf.String()[off:]
		run.kinds = append(run.kinds, s.kind)
		run.unservedLists = append(run.unservedLists, srv.unservedLst.Load()-l0)
		run.opFail = append(run.opFail, t1858CountLines(txt, "prewarm.engine.seed.operational_failure", ""))
		run.errStageLines = append(run.errStageLines, t1858CountLines(txt, "api call response failure", "ERROR"))
		return err
	}

	ctx := context.Background()
	for _, trig := range triggers {
		e.enqueueScope(prewarmScope{kind: trig})
		for e.queue.Len() > 0 && pass < maxPasses {
			s, shutdown := e.queue.Get()
			if shutdown {
				break
			}
			e.processScope(ctx, s)
		}
	}
	run.logText = buf.String()
	run.converged = t1858CountLines(run.logText, "prewarm.engine.boot.converged_with_skips", "")
	run.notServedLines = t1858CountLines(run.logText, "prewarm.engine.seed.not_served", "INFO")
	run.singletonBoots = single.queue.Len() - singleBefore
	return run
}

func t1858Sum(xs []int) int {
	n := 0
	for _, x := range xs {
		n += x
	}
	return n
}

// Item 1a, the engine: one roll (a gvr-discovered pass) with a healthy unit and
// a unit that reads an unserved type. The unserved unit is answered, so the
// pass completes with no re-walk anywhere, no operational_failure line and no
// ERROR stage line; one INFO not_served line names it. RED on main: the pass
// enqueued a boot re-walk on the singleton (legacy tail) and logged an
// operational_failure and an ERROR stage line per cohort.
func TestIssue1858_OneRoll_UnservedType_NoRequeue_NoError(t *testing.T) {
	run := t1858Engine(t, []string{t1858HealthyRA, t1858UnservedRA},
		[]prewarmScopeKind{scopeKindGVRDiscovered}, 30, nil)
	t.Logf("one roll, unserved-type unit:\n%s", run)
	if len(run.kinds) != 1 || run.singletonBoots != 0 {
		t.Fatalf("an unserved type must not re-queue: want 1 pass and no boot scope on any engine; got %d passes, %d singleton boot enqueues\n%s",
			len(run.kinds), run.singletonBoots, run)
	}
	if n := t1858Sum(run.opFail); n != 0 {
		t.Fatalf("an unserved type is not an operational failure: want 0 operational_failure lines, got %d\n%s", n, run)
	}
	if n := t1858Sum(run.errStageLines); n != 0 {
		t.Fatalf("an unserved type's stage line must log below ERROR: got %d ERROR lines\n%s", n, run)
	}
	if run.notServedLines != 1 {
		t.Fatalf("the not-served answer must be logged once (INFO) for the unit: got %d\n%s", run.notServedLines, run)
	}
	if run.unservedLists[0] == 0 {
		t.Fatalf("PRE: the unserved stage must have been read this pass (item 2, not dialling it, is #1825's)")
	}
}

// Item 1a, logging: three triggers under one discovery epoch log the unit's
// not-served answer ONCE; a new discovery epoch logs it once more. RED on main
// (no not_served line at all; operational lines every pass instead).
func TestIssue1858_NotServedLoggedOncePerDiscoveryEpoch(t *testing.T) {
	run := t1858Engine(t, []string{t1858HealthyRA, t1858UnservedRA},
		[]prewarmScopeKind{scopeKindGVRDiscovered, scopeKindGVRDiscovered, scopeKindGVRDiscovered, scopeKindGVRDiscovered}, 30,
		func(_ *testing.T, e *prewarmEngine, pass int, _ prewarmScopeKind) {
			if pass == 4 {
				e.gvrEpoch.Add(1) // a type new to the process was discovered
			}
		})
	t.Logf("four triggers, epoch bumped before the fourth:\n%s", run)
	if len(run.kinds) != 4 {
		t.Fatalf("want exactly one pass per trigger (no re-walk for a permanent answer); got %d\n%s", len(run.kinds), run)
	}
	if run.notServedLines != 2 {
		t.Fatalf("want the not-served line once per discovery epoch (2 epochs → 2 lines); got %d\n%s", run.notServedLines, run)
	}
	if n := t1858Sum(run.opFail); n != 0 {
		t.Fatalf("want 0 operational_failure lines; got %d\n%s", n, run)
	}
}

// Item 3 (arm B4): boot passes over a healthy unit and a DETERMINISTIC
// operational failer (a filter error on a served type), with a ClusterRoleBinding
// naming the group-only cohort ADDED before every boot pass. The real informer
// → rebuild → sub-gen flush rotates that cohort's key, so its healthy cell is
// Put under a NEW key every pass. Progress is measured on the failing set, so
// the re-walks converge after bootMaxNoProgressPasses no-progress passes. RED on
// main: the seeded-key set grew every pass, the bound never tripped (cap hit).
func TestIssue1858_B4_KeyRotationEveryBootPass_Converges(t *testing.T) {
	const capPasses = 12
	run := t1858Engine(t, []string{t1858HealthyRA, t1858JQFailRA}, []prewarmScopeKind{scopeKindBoot}, capPasses,
		func(t *testing.T, _ *prewarmEngine, pass int, _ prewarmScopeKind) {
			groups := cache.WithAuthenticatedGroup("", []string{s425Group})
			before := cache.RBACSubGenForSubject("", groups)
			t1858AddBinding(t, fmt.Sprintf("t1858-crb-%d", pass))
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if cache.RBACSubGenForSubject("", groups) != before {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatalf("PRE: the binding ADD before pass %d must rotate the group cohort's key", pass)
		})
	t.Logf("B4 (binding ADD before every boot pass, deterministic failer):\n%s", run)
	if want := bootMaxNoProgressPasses + 1; len(run.kinds) != want || run.converged != 1 {
		t.Fatalf("the re-walks must converge: want %d passes and 1 converged_with_skips; got %d passes, %d converged\n%s",
			want, len(run.kinds), run.converged, run)
	}
	if n := t1858Sum(run.opFail); n == 0 {
		t.Fatalf("PRE: the failer must fail operationally every pass")
	}
}

// Item 3 (arm B3 and the trigger kinds): a deterministic failer under a
// gvr-discovered trigger, then two more gvr-discovered triggers and a keep-warm
// tick. The first trigger's series converges (the trigger's pass + the
// bootMaxNoProgressPasses re-walks); every later gvr-discovered pass attempts
// the unit once and enqueues NO re-walk on any engine, the keep-warm tick
// (which visits no cohort in this harness) enqueues nothing, and
// converged_with_skips is logged once. RED on main: the gvr-discovered pass took the legacy tail, so
// every trigger enqueued a boot re-walk (on the singleton) and each new series
// re-ran the retries.
func TestIssue1858_B3_LaterTriggersDoNotRestartTheSeries(t *testing.T) {
	run := t1858Engine(t, []string{t1858HealthyRA, t1858JQFailRA},
		[]prewarmScopeKind{scopeKindGVRDiscovered, scopeKindGVRDiscovered, scopeKindGVRDiscovered, scopeKindKeepwarm}, 30, nil)
	t.Logf("B3 (three rolls and a keep-warm tick, deterministic failer):\n%s", run)
	want := []prewarmScopeKind{scopeKindGVRDiscovered, scopeKindBoot, scopeKindBoot,
		scopeKindGVRDiscovered, scopeKindGVRDiscovered, scopeKindKeepwarm}
	if fmt.Sprint(run.kinds) != fmt.Sprint(want) {
		t.Fatalf("pass sequence: want %v, got %v\n%s", want, run.kinds, run)
	}
	if run.singletonBoots != 0 {
		t.Fatalf("no pass may enqueue a boot re-walk on another engine (the legacy tail): got %d\n%s", run.singletonBoots, run)
	}
	if run.converged != 1 {
		t.Fatalf("converged_with_skips must be logged once for the series; got %d\n%s", run.converged, run)
	}
}
