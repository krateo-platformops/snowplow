package api

// provisional_1787_test.go — #1787 resolver arms: a read the informer pivot
// declines ONLY because the type's informer is registered and not servable yet
// is a PROVISIONAL read. Its dial is recorded exactly as before (same body,
// same counts on the stage-error, definite and external sinks) and counted
// apart, so that the Put gate stores the resolve as a provisional cell and
// never as an ordinary one (cache/provisional.go). Driven through the REAL api.Resolve, under a resolve
// scope as every origin sets one, against a REAL ResourceWatcher whose
// configmaps LIST is held (a reactor on the dynamic fake).
//
//	P1   the requester's OWN dial (branch E, the /call shape) answers a named
//	     object's NotFound: a provisional stage error and external touch; the
//	     verdict stores a provisional cell (a full list declines as it did).
//	P1g  it answers an existing object: a provisional external touch.
//	P1q  it answers a list: the same.
//	P1s  without a resolve scope the pivot's reason is not carried: nothing is
//	     provisional (the verdicts of main).
//	P2   branch C (SA dial, background identity) after the pre-dial
//	     authorization allowed the read answers NotFound: provisional, not
//	     external.
//	P2g  branch C answers an existing object. The dial records nothing else (no
//	     stage error, no external touch), which is why it used to be stored as
//	     an ordinary cell: a provisional read, stored as a provisional cell (a
//	     full list: declined, awaits_servable).
//	P2b  a stage that does not declare continueOnError: not provisional.
//	P3   the same read once the type is servable is the DEFINITE answer of #1080.
//	P4   the pivot's decision stands: a type that turns servable while the dial
//	     is in flight was still awaited (an object, a list); a NotFound the
//	     watcher can vouch for by then is the definite one.
//	P5   a read the pivot declines for another reason (a query the informer
//	     cannot reproduce) is not provisional, cold type or not.
//	PU   unit: the conditions of pivotAwaits, provisionalNotFound,
//	     requesterOwnDial and typedNotFound.

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// coldWatcher1787 is watcher1080's watcher with the configmaps informer
// REGISTERED and its LIST held: the type is not servable until release.
func coldWatcher1787(t *testing.T) (release func()) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	kinds := dispatchTestListKinds()
	kinds[cmGVR677] = "ConfigMapList"
	kinds[ktGVR677] = "KubernetesTargetList"
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dispatchTestScheme(), kinds, rbacSeed677()...)
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	dyn.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		select {
		case <-gate:
		case <-time.After(60 * time.Second):
		}
		return false, nil, nil // the default tracker answers
	})
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(func() { rw.Stop(); time.Sleep(50 * time.Millisecond) })
	t.Cleanup(release) // before the Stop above
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(ctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	rw.EnsureResourceType(cmGVR677)
	if !rw.IsRegistered(cmGVR677) || rw.IsServable(cmGVR677) {
		t.Fatal("PRE: configmaps must be registered and not servable")
	}
	return release
}

func waitServable1787(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cache.Global().IsServable(cmGVR677) {
		if time.Now().After(deadline) {
			t.Fatal("configmaps did not become servable after the release")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// scoped1787 is a resolve's ctx as every origin builds one: the scope is what
// the pivot's fall-through reason rides on.
func scoped1787(ctx context.Context, scope string) context.Context {
	return cache.WithFallthroughScope(ctx, scope)
}

// resolveOwnDial1787 is resolveAsUser1080 without its watcher (the caller
// installed one), under the /call scope unless scope is "".
func resolveOwnDial1787(t *testing.T, url, scope string, stages ...*templates.API) (map[string]any, sinks681) {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(snt681User) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, snt681User),
			Data: map[string][]byte{"server-url": []byte(url), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	ctx := ctxWithUser(snt681User, snt681Group)
	if scope != "" {
		ctx = scoped1787(ctx, scope)
	}
	ctx, s := withSinks681(ctx)
	dict := Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: url}, AuthnNS: "krateo-system", Items: stages,
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1787"})
	return dict, s
}

// resolveBranchC1787 is resolveBranchC1080 under the refresher's scope.
func resolveBranchC1787(t *testing.T, stages ...*templates.API) (map[string]any, sinks681, *fakeAPI677) {
	t.Helper()
	scope677(t)
	resetInternalClientCacheForTest()
	t.Cleanup(resetInternalClientCacheForTest)
	f, rc := newFakeAPI677(t)
	f.missing["ghost"] = true
	ctx := cache.WithInternalRESTConfig(scoped1787(ctxWithUser("u677"), cache.ScopeRefresher), rc)
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: rc.Host})
	ctx, s := withSinks681(ctx)
	dict := Resolve(context.WithoutCancel(ctx), ResolveOptions{
		RC: rc, Items: stages, RESTActionNamespace: "krateo-system", RESTActionName: "ra1787",
	})
	return dict, s, f
}

func verdict1787(s sinks681) cache.PutVerdict {
	return cache.PutGateVerdict(cache.PutGateSinks{Stage: s.stage, Forbidden: s.forb, External: s.ext}, "restactions")
}

func fullListVerdict1787(s sinks681) cache.PutVerdict {
	return cache.PutGateVerdict(cache.PutGateSinks{Stage: s.stage, Forbidden: s.forb, External: s.ext}, cache.CacheEntryClassRAFullList)
}

const (
	other1787 = "/api/v1/namespaces/team-a/configmaps/other"
	list1787  = "/api/v1/namespaces/team-a/configmaps"
)

// wantProvisional1787 requires the sinks of one resolve: the stage errors, the
// definite counters and the external touches (what they were before #1787) and
// the provisional counts beside them.
func wantProvisional1787(t *testing.T, arm string, s sinks681, stage, forbStage, forbExt, ext, provStage, provExt int64) {
	t.Helper()
	ps, pe := s.forb.Provisional()
	if s.stage.Count() != stage || s.forb.Stage() != forbStage || s.forb.External() != forbExt || s.ext.Count() != ext || ps != provStage || pe != provExt {
		t.Fatalf("%s RED: stage=%d forb.stage=%d forb.external=%d ext=%d provisional=%d/%d, want %d/%d/%d/%d and %d/%d",
			arm, s.stage.Count(), s.forb.Stage(), s.forb.External(), s.ext.Count(), ps, pe, stage, forbStage, forbExt, ext, provStage, provExt)
	}
}

func TestIssue1787_P1_OwnDial404OfAColdType_IsProvisional_RecordedAsBefore(t *testing.T) {
	coldWatcher1787(t)
	srv, dials := userAPI681(t)
	dict, s := resolveOwnDial1787(t, srv.URL, cache.ScopeCallRestactions, stage681("ghost", ghost1080))
	if dials.Load() != 1 {
		t.Fatalf("PRE: the 404 must come from the requester's own dial (dials=%d)", dials.Load())
	}
	if cache.Global().IsServable(cmGVR677) {
		t.Fatal("PRE: configmaps must still be cold")
	}
	wantProvisional1787(t, "P1", s, 1, 0, 0, 1, 1, 1)
	if cache.DenialOnly(s.stage, s.forb, s.ext, "restactions") || cache.GenuineExternal(s.ext, s.forb) != 1 {
		t.Fatal("P1 RED: a provisional read changed DenialOnly or GenuineExternal")
	}
	// The body is the apiserver's own, not the canonical definite one.
	got := jsonOf(t, accumulatedFirst(dict["ghostErr"]))
	if !strings.Contains(got, `"reason":"NotFound"`) || got == jsonOf(t, canonicalGhost1080()) {
		t.Fatalf("P1 RED: the provisional answer's body is not the apiserver's own: %s", got)
	}
	if v := verdict1787(s); !v.Provisional() || v.DenialOnly() {
		t.Fatalf("P1 RED: the resolve must be stored as a provisional cell, got %+v", v)
	}
	if v := fullListVerdict1787(s); v.Store() || !v.Permanent() || v.Reason() != cache.PutReasonStageError {
		t.Fatalf("P1 RED: the full list must stay the permanent stage-error decline, got %+v", v)
	}
}

func TestIssue1787_P1g_P1q_OwnDialReadOfAColdType_IsProvisional_RecordedAsBefore(t *testing.T) {
	for name, path := range map[string]string{"P1g existing object": other1787, "P1q list": list1787} {
		t.Run(name, func(t *testing.T) {
			coldWatcher1787(t)
			srv, dials := userAPI681(t)
			dict, s := resolveOwnDial1787(t, srv.URL, cache.ScopeCallRestactions, stage681("read", path))
			if dials.Load() != 1 || cache.Global().IsServable(cmGVR677) {
				t.Fatalf("PRE: the read must be the requester's own dial of a cold type (dials=%d)", dials.Load())
			}
			if dict["read"] == nil || dict["readErr"] != nil {
				t.Fatalf("PRE: the dial must have answered: %v", dict)
			}
			wantProvisional1787(t, name, s, 0, 0, 0, 1, 0, 1)
			if cache.GenuineExternal(s.ext, s.forb) != 1 {
				t.Fatalf("%s RED: a provisional read changed GenuineExternal", name)
			}
			if v := verdict1787(s); !v.Provisional() {
				t.Fatalf("%s RED: the resolve must be stored as a provisional cell, got %+v", name, v)
			}
			if v := fullListVerdict1787(s); v.Store() || !v.Permanent() || v.Reason() != cache.PutReasonExternal {
				t.Fatalf("%s RED: the full list must stay the permanent external decline, got %+v", name, v)
			}
		})
	}
}

func TestIssue1787_P1s_WithoutAResolveScopeNothingIsProvisional(t *testing.T) {
	coldWatcher1787(t)
	srv, _ := userAPI681(t)
	_, s := resolveOwnDial1787(t, srv.URL, "", stage681("ghost", ghost1080), stage681("read", other1787))
	wantProvisional1787(t, "P1s", s, 1, 0, 0, 2, 0, 0)
	if v := verdict1787(s); v.Store() || v.Reason() != cache.PutReasonStageError {
		t.Fatalf("P1s RED: an unscoped resolve was stored: %+v", v)
	}
}

func TestIssue1787_P2_BranchC_AuthorizedNotFoundOfAColdType_IsProvisional(t *testing.T) {
	coldWatcher1787(t)
	_, s, f := resolveBranchC1787(t, stage681("ghost", ghost1080))
	if f.dials.Load() != 1 {
		t.Fatalf("PRE: branch C must dial the SA client once (dials=%d)", f.dials.Load())
	}
	wantProvisional1787(t, "P2", s, 1, 0, 0, 0, 1, 0)
	if v := verdict1787(s); !v.Provisional() {
		t.Fatalf("P2 RED: the resolve must be stored as a provisional cell, got %+v", v)
	}
	if v := fullListVerdict1787(s); v.Store() || v.Permanent() || v.Reason() != cache.PutReasonStageError {
		t.Fatalf("P2 RED: the full list must stay the transient stage-error decline, got %+v", v)
	}
}

// P2g — the background's read of an object that EXISTS, of a type that is not
// servable yet. Nothing else is recorded for it, so before the rule the Put
// gate stored it as an ordinary cell, served with nothing to invalidate it.
func TestIssue1787_P2g_BranchC_ExistingObjectOfAColdType_IsProvisional(t *testing.T) {
	coldWatcher1787(t)
	dict, s, f := resolveBranchC1787(t, stage681("read", other1787))
	if f.dials.Load() != 1 || cache.Global().IsServable(cmGVR677) {
		t.Fatalf("PRE: branch C must dial the SA client once for a cold type (dials=%d)", f.dials.Load())
	}
	if dict["read"] == nil || dict["readErr"] != nil {
		t.Fatalf("PRE: the dial must have answered the object: %v", dict)
	}
	wantProvisional1787(t, "P2g", s, 0, 0, 0, 0, 0, 0)
	v := verdict1787(s)
	if v.Store() && !v.Provisional() {
		t.Fatalf("P2g RED: the background's answer of a type that is not servable yet is stored as an ORDINARY cell: %+v", v)
	}
	if !v.Provisional() {
		t.Fatalf("P2g RED: the resolve must be stored as a provisional cell, got %+v", v)
	}
	if v := fullListVerdict1787(s); v.Store() || v.Permanent() || v.Reason() != cache.PutReasonAwaitsServable {
		t.Fatalf("P2g RED: a full list of a type that is not servable yet must be a transient awaits_servable decline, got %+v", v)
	}
}

func TestIssue1787_P2b_NoContinueOnError_IsNotProvisional(t *testing.T) {
	coldWatcher1787(t)
	strict := &templates.API{Name: "ghost", Path: ghost1080, Verb: ptr.To(http.MethodGet), ErrorKey: ptr.To("ghostErr")}
	_, s, _ := resolveBranchC1787(t, strict)
	wantProvisional1787(t, "P2b", s, 1, 0, 0, 0, 0, 0)
	if v := verdict1787(s); v.Store() {
		t.Fatalf("P2b RED: a stage that does not declare continueOnError was stored: %+v", v)
	}
}

func TestIssue1787_P3_OnceServableTheSameReadIsDefinite(t *testing.T) {
	release := coldWatcher1787(t)
	release()
	waitServable1787(t)
	_, s, _ := resolveBranchC1787(t, stage681("ghost", ghost1080))
	if ps, pe := s.forb.Provisional(); s.stage.Count() != 1 || s.forb.Stage() != 1 || ps != 0 || pe != 0 {
		t.Fatalf("P3 RED: stage=%d forb.stage=%d provisional=%d/%d, want the definite 1/1 and 0/0", s.stage.Count(), s.forb.Stage(), ps, pe)
	}
	if v := verdict1787(s); !v.Store() || !v.DenialOnly() || v.Provisional() {
		t.Fatalf("P3 RED: the definite answer must store as a denial-only cell, got %+v", v)
	}
}

// P4 — the requester's apiserver answers only AFTER the type has turned
// servable: the dial was chosen while it was cold, and that decision stands.
func TestIssue1787_P4_ThePivotsDecisionStandsWhenTheTypeTurnsServableDuringTheDial(t *testing.T) {
	for _, c := range []struct {
		name, id, path string
		definite       bool
	}{
		{"existing object", "read", other1787, false},
		{"list", "read", list1787, false},
		{"named 404 the watcher vouches for by then", "ghost", ghost1080, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			release := coldWatcher1787(t)
			var dials atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				dials.Add(1)
				release()
				for deadline := time.Now().Add(10 * time.Second); !cache.Global().IsServable(cmGVR677) && time.Now().Before(deadline); {
					time.Sleep(5 * time.Millisecond)
				}
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/ghost") {
					w.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
					return
				}
				_, _ = fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"team-a","name":"other"}}`)
			}))
			t.Cleanup(srv.Close)
			_, s := resolveOwnDial1787(t, srv.URL, cache.ScopeCallRestactions, stage681(c.id, c.path))
			if dials.Load() != 1 || !cache.Global().IsServable(cmGVR677) {
				t.Fatalf("PRE: one dial, answered after the type turned servable (dials=%d)", dials.Load())
			}
			if c.definite {
				wantProvisional1787(t, "P4 "+c.name, s, 1, 1, 1, 1, 0, 0)
				if v := verdict1787(s); !v.Store() || !v.DenialOnly() || v.Provisional() {
					t.Fatalf("P4 RED: a NotFound the watcher vouches for must store as the definite cell, got %+v", v)
				}
				return
			}
			wantProvisional1787(t, "P4 "+c.name, s, 0, 0, 0, 1, 0, 1)
			if v := verdict1787(s); !v.Provisional() {
				t.Fatalf("P4 RED: the read chosen while the type was cold is not provisional once it turned servable during the dial: %+v", v)
			}
		})
	}
}

func TestIssue1787_P5_AReadThePivotDeclinesForAnotherReasonIsNotProvisional(t *testing.T) {
	coldWatcher1787(t)
	srv, dials := userAPI681(t)
	_, s := resolveOwnDial1787(t, srv.URL, cache.ScopeCallRestactions, stage681("read", list1787+"?limit=5"))
	if dials.Load() != 1 {
		t.Fatalf("PRE: the read must be dialled (dials=%d)", dials.Load())
	}
	wantProvisional1787(t, "P5", s, 0, 0, 0, 1, 0, 0)
	if v := verdict1787(s); v.Store() || v.Reason() != cache.PutReasonExternal {
		t.Fatalf("P5 RED: a read the informer would not answer once servable was stored: %+v", v)
	}
}

func TestIssue1787_PU_Conditions(t *testing.T) {
	release := coldWatcher1787(t)
	call := func(path string, coe bool) httpcall.RequestOptions {
		return httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet)}, ContinueOnError: coe}
	}
	resolve := scoped1787(context.Background(), cache.ScopeCallRestactions)
	notSynced := cache.WithFallthroughReason(resolve, cache.ReasonInformerNotSynced)

	// pivotAwaits: the reason the pivot stamped for this call, a parseable path,
	// a registered informer.
	if a := pivotAwaits(resolve, notSynced, call(ghost1080, true)); !a.ok || !a.named || a.gvr != cmGVR677 {
		t.Fatalf("PU RED: a named GET the pivot declined as not synced: %+v", a)
	}
	if a := pivotAwaits(resolve, notSynced, call(list1787, true)); !a.ok || a.named || a.gvr != cmGVR677 {
		t.Fatalf("PU RED: a LIST the pivot declined as not synced: %+v", a)
	}
	for name, a := range map[string]awaitedRead{
		"no reason": pivotAwaits(context.Background(), resolve, call(ghost1080, true)),
		// A nested in-process resolve runs on its outer stage's ctx, which may
		// carry that stage's fall-through reason: a ctx the pivot returned as
		// it got it says nothing about this call.
		"a reason the pivot did not stamp": pivotAwaits(notSynced, notSynced, call(ghost1080, true)),
		"another reason":                   pivotAwaits(resolve, cache.WithFallthroughReason(resolve, cache.ReasonInformerListQuery), call(ghost1080, true)),
		"get-miss":                         pivotAwaits(resolve, cache.WithFallthroughReason(resolve, cache.ReasonGetMissLetApiserver404), call(ghost1080, true)),
		// The pivot's other servability reason: an informer that HAS synced.
		"not servable":     pivotAwaits(resolve, cache.WithFallthroughReason(resolve, cache.ReasonInformerNotServable), call(ghost1080, true)),
		"unscoped":         pivotAwaits(context.Background(), cache.WithFallthroughReason(context.Background(), cache.ReasonInformerNotSynced), call(ghost1080, true)),
		"unregistered gvr": pivotAwaits(resolve, notSynced, call("/apis/core.krateo.io/v1alpha1/kubernetestargets/ghost", true)),
		"unparseable":      pivotAwaits(resolve, notSynced, call("/charts/index.yaml", true)),
	} {
		if a != (awaitedRead{}) {
			t.Errorf("PU RED (%s): awaited %+v, want nothing", name, a)
		}
	}

	// provisionalNotFound: N1 / N2's conditions on the call, minus the watcher.
	named, list := pivotAwaits(resolve, notSynced, call(ghost1080, true)), pivotAwaits(resolve, notSynced, call(list1787, true))
	if !named.provisionalNotFound(call(ghost1080, true)) {
		t.Error("PU RED: a named GET's NotFound in a continueOnError stage is not provisional")
	}
	if named.provisionalNotFound(call(ghost1080, false)) {
		t.Error("PU RED (no_continue_on_error): provisional")
	}
	if list.provisionalNotFound(call(list1787, true)) {
		t.Error("PU RED (list): provisional")
	}
	if (awaitedRead{}).provisionalNotFound(call(ghost1080, true)) {
		t.Error("PU RED (not awaited): provisional")
	}

	// requesterOwnDial: the F2 / N1 provenance.
	ctx := context.Background()
	if !requesterOwnDial(ctx, &templates.API{Name: "s"}) {
		t.Error("PU RED: a stage with no endpointRef on a non-SA dial is the requester's own")
	}
	if requesterOwnDial(ctx, nil) || requesterOwnDial(ctx, &templates.API{Name: "s", EndpointRef: &templates.Reference{Name: "github"}}) ||
		requesterOwnDial(cache.WithServiceAccountDial(ctx), &templates.API{Name: "s"}) {
		t.Error("PU RED: a nil stage, an endpointRef stage or an SA dial read as the requester's own dial")
	}

	// typedNotFound: the apiserver's typed 404.
	if !typedNotFound(&response.Status{Code: 404, Reason: response.StatusReasonNotFound}) {
		t.Error("PU RED: the typed 404")
	}
	for name, res := range map[string]*response.Status{
		"nil": nil, "no_reason": {Code: 404}, "5xx": {Code: 500, Reason: response.StatusReasonInternalError},
		"403": {Code: 403, Reason: response.StatusReasonForbidden},
	} {
		if typedNotFound(res) {
			t.Errorf("PU RED (%s): read as a typed NotFound", name)
		}
	}

	// The pivot's not-synced decision stands once the type is servable.
	release()
	waitServable1787(t)
	if a := pivotAwaits(resolve, notSynced, call(ghost1080, true)); !a.ok {
		t.Error("PU RED: the not-synced decision was withdrawn once the type turned servable")
	}
	if a := pivotAwaits(resolve, cache.WithFallthroughReason(resolve, cache.ReasonInformerNotServable), call(ghost1080, true)); a.ok {
		t.Error("PU RED: a not-servable fall-through (a synced informer) is awaited")
	}
}
