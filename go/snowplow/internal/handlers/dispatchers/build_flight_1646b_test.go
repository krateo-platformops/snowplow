package dispatchers

// build_flight_1646b_test.go — #1646 review round 1:
//
//	J7/J8 the flight ends at the Put decision (or when the leader knows it will
//	      not Put), not at handler exit.
//	J9    a different identity with its OWN eligible key never waits on a flight.
//	J10   after a join, a seed re-applies the mode's OWN skip rule (one per mode).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// ── J9: a DIFFERENT identity with its OWN eligible key ──────────────────────

// j1646TwoUserWatcher is h1BuildWatcher with a second binding: bob holds his
// own ClusterRoleBinding on the same role, so bob derives an ELIGIBLE key that
// differs from alice's (a different first-match BindingUID).
func j1646TwoUserWatcher(t *testing.T) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)
	crbGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
	crGVR := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		h1RAGVR:     "RESTActionList",
		h1WidgetGVR: "PanelList",
		crbGVR:      "ClusterRoleBindingList",
		crGVR:       "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}: "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:        "RoleList",
	}
	rule := []rbacv1.PolicyRule{{
		Verbs:     []string{"get", "list"},
		APIGroups: []string{h1RAGVR.Group, h1WidgetGVR.Group},
		Resources: []string{h1RAGVR.Resource, h1WidgetGVR.Resource},
	}}
	bind := func(name, user string) *rbacv1.ClusterRoleBinding {
		return &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
			Subjects:   []rbacv1.Subject{{Kind: "User", Name: user}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "j1646-reader"},
		}
	}
	seed := []runtime.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "j1646-reader"}, Rules: rule},
		bind("j1646-alice", h1User), bind("j1646-bob", "bob"),
	}
	wctx, wcancel := context.WithCancel(context.Background())
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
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
	cache.RebuildRBACSnapshotForTest(rw)
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() {
		rw.Stop()
		wcancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
}

func TestJ1646_ADifferentIdentityWithItsOwnEligibleKeyNeverWaitsOnAnotherFlight(t *testing.T) {
	j1646TwoUserWatcher(t)
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	e := &j1646Env{t: t, entered: make(chan struct{}, 16), gate: make(chan struct{})}
	resolved := &templatesv1.RESTAction{}
	resolved.SetName(h1RAName)
	resolved.SetNamespace(h1NS)
	restore := installRAFakes(t, h1RAUnstructured(), func() bool { return true },
		func(ctx context.Context, _ restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
			e.resolve.Add(1)
			e.entered <- struct{}{}
			select {
			case <-e.gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return resolved, nil
		})
	t.Cleanup(restore)

	alice, bob := h1ReqCtx(h1User), h1ReqCtx("bob")
	ka, _, ina := dispatchCacheLookupKey(alice, "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, h1RAName, -1, -1, nil)
	kb, _, inb := dispatchCacheLookupKey(bob, "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, h1RAName, -1, -1, nil)
	if !serveFromCacheEligible(ina) || !serveFromCacheEligible(inb) || ka == "" || kb == "" || ka == kb {
		t.Fatalf("PRECONDITION: alice and bob must derive two ELIGIBLE, DIFFERENT keys (alice=%q bob=%q)", ka, kb)
	}
	adone := make(chan *httptest.ResponseRecorder, 1)
	go func() { adone <- e.serve(alice, nil) }()
	<-e.entered // alice's build is in flight
	if !buildInFlight(ka) || buildInFlight(kb) {
		t.Fatalf("only alice's own key is in flight")
	}
	bdone := make(chan *httptest.ResponseRecorder, 1)
	go func() { bdone <- e.serve(bob, nil) }()
	select {
	case <-e.entered: // bob resolved at once: he did not wait on alice's flight
	case <-time.After(15 * time.Second):
		t.Fatal("J9 RED: bob never started his own resolve: he is waiting on alice's flight")
	}
	if buildJoinTotal.Load() != 0 || buildJoinWaiting.Load() != 0 {
		t.Fatalf("a different identity must never join another's flight: joined=%d waiting=%d",
			buildJoinTotal.Load(), buildJoinWaiting.Load())
	}
	close(e.gate)
	a, b := <-adone, <-bdone
	if a.Code != 200 || b.Code != 200 {
		t.Fatalf("codes %d %d", a.Code, b.Code)
	}
	if got := e.resolve.Load(); got != 2 {
		t.Fatalf("resolves=%d, want one per identity", got)
	}
}

// ── J7 / J8: the flight ends at the Put decision, not at handler exit ───────

// blockingWriter parks the handler's first body write until released: the
// stand-in for a slow client, which is what keeps a handler alive after its
// Put decision.
type blockingWriter struct {
	*httptest.ResponseRecorder
	writing chan struct{}
	release chan struct{}
	once    atomic.Bool
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{ResponseRecorder: httptest.NewRecorder(), writing: make(chan struct{}), release: make(chan struct{})}
}

func (w *blockingWriter) Write(b []byte) (int, error) {
	if w.once.CompareAndSwap(false, true) {
		close(w.writing)
		<-w.release
	}
	return w.ResponseRecorder.Write(b)
}

func (e *j1646Env) serveWith(ctx context.Context, w http.ResponseWriter) {
	req := httptest.NewRequest("GET", "/call", nil).WithContext(ctx)
	RESTAction().ServeHTTP(w, req)
}

func TestJ1646_TheFlightEndsAtThePutDecision_JoinerHitsWhileTheLeaderIsStillWriting(t *testing.T) {
	e := j1646Setup(t)
	ctx := h1ReqCtx(h1User)
	lw := newBlockingWriter()
	ldone := make(chan struct{})
	go func() { e.serveWith(ctx, lw); close(ldone) }()
	<-e.entered
	joiner := make(chan *httptest.ResponseRecorder, 1)
	go func() { joiner <- e.serve(ctx, nil) }()
	l1646WaitFor(t, "the joiner to wait", func() bool { return buildJoinWaiting.Load() == 1 })
	close(e.gate)
	<-lw.writing // the leader stored its cell and is now writing to a slow client
	select {
	case r := <-joiner:
		if r.Code != 200 {
			t.Fatalf("joiner %d", r.Code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("J7 RED: the joiner is still waiting while the leader only writes its response; the flight must end at the Put decision")
	}
	if got := e.resolve.Load(); got != 1 {
		t.Fatalf("resolves=%d, want 1", got)
	}
	close(lw.release)
	<-ldone
}

func TestJ1646_TheFlightEndsWhenTheLeaderKnowsItWillNotPut_ResolveError(t *testing.T) {
	e := j1646Setup(t)
	var calls atomic.Int64
	fail := func() error {
		if calls.Add(1) == 1 {
			return errors.New("leader boom")
		}
		return nil
	}
	e.failFn.Store(&fail)
	ctx := h1ReqCtx(h1User)
	lw := newBlockingWriter()
	ldone := make(chan struct{})
	go func() { e.serveWith(ctx, lw); close(ldone) }()
	<-e.entered
	joiner := make(chan *httptest.ResponseRecorder, 1)
	go func() { joiner <- e.serve(ctx, nil) }()
	l1646WaitFor(t, "the joiner to wait", func() bool { return buildJoinWaiting.Load() == 1 })
	close(e.gate)
	<-lw.writing // the leader failed and is writing its error to a slow client
	select {
	case r := <-joiner:
		if r.Code != 200 {
			t.Fatalf("joiner %d", r.Code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("J8 RED: the joiner waits for the failed leader's response write; it must be woken when the leader knows it will not Put")
	}
	close(lw.release)
	<-ldone
}

// ── J10: the seeds re-apply the mode's OWN skip rule after a join ───────────

// j1646Handle answers only what seedSkipDecision asks of a handle: one entry
// and the store clock.
type j1646Handle struct {
	cacheHandle
	entry *cache.ResolvedEntry
	now   time.Time
}

func (h *j1646Handle) GetNoTouch(string) (*cache.ResolvedEntry, bool) { return h.entry, h.entry != nil }
func (h *j1646Handle) Now() time.Time                                   { return h.now }

func TestJ1646_ASeedAfterAJoinAppliesTheModesOwnSkipRule(t *testing.T) {
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	now := time.Now()
	young := &cache.ResolvedEntry{CreatedAt: now}
	old := &cache.ResolvedEntry{CreatedAt: now.Add(-100 * keepwarmAgeSkipThreshold())}
	cases := []struct {
		name  string
		mode  seedScopeMode
		entry *cache.ResolvedEntry
		skip  bool
	}{
		{"boot/live", seedModeBoot, young, true},
		{"boot/absent", seedModeBoot, nil, false},
		{"rbac-shift/live", seedModeRBACShift, young, true},
		{"rbac-shift/absent", seedModeRBACShift, nil, false},
		{"keepwarm/young", seedModeKeepwarm, young, true},
		{"keepwarm/old-is-re-resolved", seedModeKeepwarm, old, false},
		{"keepwarm/absent", seedModeKeepwarm, nil, false},
		// F4-C3: gvr-discovered never skips a live cell (it must re-resolve to
		// record the dep edge against the newly registered GVR).
		{"gvr-discovered/live-never-skips", seedModeGVRDiscovered, young, false},
		{"gvr-discovered/absent", seedModeGVRDiscovered, nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := &j1646Handle{entry: c.entry, now: now}
			end, leader := beginBuild("k-" + c.name)
			if !leader {
				t.Fatal("leader")
			}
			res := make(chan bool, 1)
			go func() {
				res <- seedAwaitInFlightBuild(context.Background(), c.mode, h, "k-"+c.name, "widgets", "ns/n")
			}()
			l1646WaitFor(t, "the seed to join", func() bool { return buildJoinWaiting.Load() == 1 })
			end()
			if got := <-res; got != c.skip {
				t.Fatalf("mode %v entry=%v: skip=%v, want %v (the mode's own seedSkipDecision rule)", c.mode, c.entry != nil, got, c.skip)
			}
		})
	}
	// No flight in progress: never skips.
	if seedAwaitInFlightBuild(context.Background(), seedModeBoot, &j1646Handle{entry: young, now: now}, "none", "widgets", "ns/n") {
		t.Fatal("without a flight the join step must not skip")
	}
}
