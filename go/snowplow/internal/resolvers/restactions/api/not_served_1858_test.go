package api

// not_served_1858_test.go — #1858 item 1a: a branch-C NotFound records a
// not-served CANDIDATE for free; discovery (cache.KindForGVR, #1564) is asked
// only by a consumer of the answer, at most once per read, and says "not
// served" only when it is authoritative (review F3). A resolve's failure
// carries the candidates only when every failure is one (review F6).

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// discoveryFake answers one group/version's discovery document with status
// and body, and counts the reads.
func discoveryFake(t *testing.T, gvPath string, status int, body string) (*rest.Config, *atomic.Int64) {
	t.Helper()
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != gvPath {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(notFoundStatus1858))
			return
		}
		reads.Add(1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return &rest.Config{Host: srv.URL}, &reads
}

var gvr1858 = schema.GroupVersionResource{Group: "agents.example.io", Version: "v1alpha2", Resource: "agents"}

const notFoundStatus1858 = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`

func readNotFound1858() error {
	return apierrors.NewNotFound(gvr1858.GroupResource(), "")
}

func resetPlurals1858(t *testing.T) {
	t.Helper()
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
}

func listing1858(names ...string) string {
	out := `{"kind":"APIResourceList","groupVersion":"agents.example.io/v1alpha2","resources":[`
	for i, n := range names {
		if i > 0 {
			out += ","
		}
		out += `{"name":"` + n + `","namespaced":true,"kind":"X","verbs":["list"]}`
	}
	return out + `]}`
}

func TestNotServedAnswer_1858(t *testing.T) {
	const gvPath = "/apis/agents.example.io/v1alpha2"
	cases := []struct {
		name          string
		status        int
		body          string
		readErr       error
		wantNotServed bool
		wantReads     int64
	}{
		{"group/version document is a 404: not served", http.StatusNotFound, notFoundStatus1858, readNotFound1858(), true, 1},
		{"document read, resource not listed: not served", http.StatusOK, listing1858("models"), readNotFound1858(), true, 1},
		{"document lists the resource: a missing OBJECT", http.StatusOK, listing1858("agents"), readNotFound1858(), false, 1},
		{"discovery unreadable (503): unknown", http.StatusServiceUnavailable, `{}`, readNotFound1858(), false, 1},
		{"not a NotFound: no candidate, discovery not read", http.StatusNotFound, notFoundStatus1858,
			apierrors.NewInternalError(errors.New("boom")), false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resetPlurals1858(t)
			rc, reads := discoveryFake(t, gvPath, c.status, c.body)
			err := notServedCandidateOf(rc, gvr1858, c.readErr)
			if n := reads.Load(); n != 0 {
				t.Fatalf("recording the candidate must send nothing; %d discovery reads", n)
			}
			// The read's own error is unchanged in text and status.
			if err.Error() != c.readErr.Error() || apierrors.IsNotFound(err) != apierrors.IsNotFound(c.readErr) {
				t.Fatalf("the read's error changed: %v", err)
			}
			if got := NotServedAnswer(context.Background(), err); got != c.wantNotServed {
				t.Fatalf("NotServedAnswer = %v, want %v", got, c.wantNotServed)
			}
			if n := reads.Load(); n != c.wantReads {
				t.Fatalf("discovery document reads = %d, want %d", n, c.wantReads)
			}
		})
	}
}

// A known answer is remembered on the read (the stage line's question and the
// classifier's share one discovery read); an unknown one is not (a later
// consumer asks again). Mutant killed: no memo on the read (2 reads).
func TestNotServedAnswer_OncePerRead_1858(t *testing.T) {
	resetPlurals1858(t)
	rc, reads := discoveryFake(t, "/apis/agents.example.io/v1alpha2", http.StatusNotFound, notFoundStatus1858)
	err := notServedCandidateOf(rc, gvr1858, readNotFound1858())
	for i := 0; i < 2; i++ {
		if !NotServedAnswer(context.Background(), err) {
			t.Fatalf("ask %d: want not served", i+1)
		}
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("a decided read asks discovery once; got %d reads", n)
	}

	rc, reads = discoveryFake(t, "/apis/agents.example.io/v1alpha2", http.StatusServiceUnavailable, `{}`)
	err = notServedCandidateOf(rc, gvr1858, readNotFound1858())
	for i := 0; i < 2; i++ {
		if NotServedAnswer(context.Background(), err) {
			t.Fatalf("ask %d: an unreadable discovery is never not-served", i+1)
		}
	}
	if n := reads.Load(); n != 2 {
		t.Fatalf("an unknown answer is not remembered; want 2 reads, got %d", n)
	}
}

// Served answers cost no discovery request: a built-in type (a missing
// ConfigMap) is answered from KindForGVR's built-in table, and a type
// discovery already listed in this process from its cache. Mutant killed:
// asking discovery for a built-in type (reads would be 1).
func TestNotServedAnswer_ServedFromMemory_1858(t *testing.T) {
	resetPlurals1858(t)
	rc, reads := discoveryFake(t, "/api/v1", http.StatusOK, `{"kind":"APIResourceList","groupVersion":"v1","resources":[]}`)
	cm := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	err := notServedCandidateOf(rc, cm, apierrors.NewNotFound(cm.GroupResource(), "gone"))
	if NotServedAnswer(context.Background(), err) || reads.Load() != 0 {
		t.Fatalf("a built-in type's NotFound: want served with no discovery read; got %d reads", reads.Load())
	}

	rc, reads = discoveryFake(t, "/apis/agents.example.io/v1alpha2", http.StatusOK, listing1858("agents"))
	for i := 0; i < 2; i++ {
		// A new read each time (a new candidate): the type's listing is shared.
		if NotServedAnswer(context.Background(), notServedCandidateOf(rc, gvr1858, readNotFound1858())) {
			t.Fatalf("read %d: a listed type is served", i+1)
		}
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("a type discovery listed once is answered from memory after: want 1 read, got %d", n)
	}
}

// StageFailure.Err keeps the candidates on the error it rebuilds (the code,
// reason and message stay the apiserver's 404).
func TestStageFailureErr_CarriesCandidates_1858(t *testing.T) {
	resetPlurals1858(t)
	rc, _ := discoveryFake(t, "/apis/agents.example.io/v1alpha2", http.StatusNotFound, notFoundStatus1858)
	item := notServedCandidateOf(rc, gvr1858, readNotFound1858())
	sf := newStageItemFailure("agents", nil, item).failure
	sf.notServed = candidatesOf(item)
	err := sf.Err("ns", "ra")
	if !apierrors.IsNotFound(err) {
		t.Fatalf("StageFailure.Err must still be the apiserver's 404; got %v", err)
	}
	if !NotServedAnswer(context.Background(), err) {
		t.Fatalf("StageFailure.Err must carry the candidates")
	}
	plain := newStageItemFailure("agents", nil, readNotFound1858()).failure
	if NotServedAnswer(context.Background(), plain.Err("ns", "ra")) {
		t.Fatalf("a failure with no candidates is never a not-served answer")
	}
}

// liveResolve1858 resolves one stage that LISTs an unserved group through
// branch C (the internal rest config: what a live token-less public request,
// the refresher and the seed all use), and counts the object reads and the
// group/version discovery reads the apiserver saw.
func liveResolve1858(t *testing.T, ctxMod func(context.Context) context.Context) (obj, disco *atomic.Int64, failure *StageFailure, rec *rec711, ctx context.Context) {
	t.Helper()
	// The #677 world (resource watcher, RBAC snapshot, scope resolver), with the
	// unserved group's informer LIST answered as a real apiserver does (404).
	t.Setenv("CACHE_ENABLED", "true")
	kinds := dispatchTestListKinds()
	kinds[cmGVR677] = "ConfigMapList"
	kinds[ktGVR677] = "KubernetesTargetList"
	kinds[gvr1858] = "AgentList"
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dispatchTestScheme(), kinds, rbacSeed677()...)
	dyn.PrependReactor("*", "agents", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(gvr1858.GroupResource(), "")
	})
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(func() { rw.Stop(); time.Sleep(50 * time.Millisecond) })
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(wctx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	scope677(t)
	resetInternalClientCacheForTest()
	t.Cleanup(resetInternalClientCacheForTest)
	resetFailureNotedForTest()
	t.Cleanup(resetFailureNotedForTest)
	prevResident := failureResidentFn
	failureResidentFn = func(string) (bool, bool) { return false, true }
	t.Cleanup(func() { failureResidentFn = prevResident })
	resetPlurals1858(t)
	obj, disco = &atomic.Int64{}, &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/apis/agents.example.io/v1alpha2":
			disco.Add(1)
		case strings.HasPrefix(r.URL.Path, "/apis/agents.example.io/v1alpha2/"):
			obj.Add(1)
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(notFoundStatus1858))
	}))
	t.Cleanup(srv.Close)
	rc := &rest.Config{Host: srv.URL}
	rec = &rec711{}
	ctx = cache.WithInternalRESTConfig(ctxWithUser("u677"), rc)
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: rc.Host})
	ctx = cache.WithL1KeyContext(ctx, "cell-1858-live")
	ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(slog.New(rec)))
	ctx = ctxMod(ctx)
	_, failure = ResolveWithFailure(context.WithoutCancel(ctx), ResolveOptions{
		RC: rc, Items: []*templates.API{stage1476("agents", "/apis/agents.example.io/v1alpha2/agents", false)},
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1858",
	})
	if obj.Load() == 0 || failure == nil {
		t.Fatalf("PRE: the stage must read the unserved group and fail (object reads %d, failure %v)", obj.Load(), failure)
	}
	return obj, disco, failure, rec, ctx
}

// Review F3: a resolve whose caller does not consume the not-served answer (a
// live request) pays NO discovery request for a NotFound, and its failure line
// keeps its level. RED on 3f2ed407 (the dispatch asked discovery on every
// NotFound: 1 extra read, and the line at INFO).
func TestNotServed_LiveNotFound_NoDiscoveryRead_1858(t *testing.T) {
	_, disco, failure, rec, _ := liveResolve1858(t, func(c context.Context) context.Context { return c })
	if n := disco.Load(); n != 0 {
		t.Fatalf("a live NotFound must not ask discovery: %d discovery reads", n)
	}
	if lv := failureLevels1476(rec); len(lv) != 1 || lv[0] != slog.LevelError {
		t.Fatalf("a live NotFound's failure line keeps its level (ERROR); got %v", lv)
	}
	// The answer is still there for a consumer that asks for it later.
	if !NotServedAnswer(context.Background(), failure.Err("krateo-system", "ra1858")) || disco.Load() != 1 {
		t.Fatalf("a consumer asking afterwards gets the answer with one discovery read; got %d", disco.Load())
	}
}

// A resolve whose caller consumes the answer (the seed): the failure line asks
// discovery once and logs at INFO, and the caller's own question reuses that
// read.
func TestNotServed_ConsumerNotFound_OneDiscoveryRead_1858(t *testing.T) {
	_, disco, failure, rec, ctx := liveResolve1858(t, WithNotServedConsumer)
	if lv := failureLevels1476(rec); len(lv) != 1 || lv[0] != slog.LevelInfo {
		t.Fatalf("a consumer's not-served failure line logs at INFO; got %v", lv)
	}
	if !NotServedAnswer(ctx, failure.Err("krateo-system", "ra1858")) {
		t.Fatalf("the consumer's question: want not served")
	}
	if n := disco.Load(); n != 1 {
		t.Fatalf("the line and the classifier share one discovery read; got %d", n)
	}
}
