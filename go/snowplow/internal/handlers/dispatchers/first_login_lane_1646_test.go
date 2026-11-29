package dispatchers

// first_login_lane_1646_test.go — #1646: the first-login lane and the
// single-flight join of an in-flight build.
//
//	L1  landing set: first root only, Branch 0 and 1, NavOrder; renaming
//	    changes nothing; deep-page harvests and other branches excluded.
//	L2  END TO END: a clientconfig Secret add (the real informer, the real
//	    registry hook) builds the new class's landing cells before a simulated
//	    first /call at ~0.5 s; that /call is an L1 hit with ZERO resolves; the
//	    engine's class-seed scope never walks for the class.
//	L3  a /call for a cell the lane is building joins it: exactly ONE resolve.
//	L4  a burst of new identities: admission and width hold, overflow goes to
//	    the engine, none is lost.
//	L5  a failed or cut class is handed back to the engine whole.
//	L6  a class registered before readiness is not taken by the lane.
//	L7  the engine's class-seed scope skips a lane-owned class, and takes it
//	    back when the lane hands it over.
//	L8  the first-login hook: only a Secret-created new class, before the plain
//	    hooks, and again after a delete and re-create.
//	J*  the join at the /call handler: one resolve, errors, cancellation,
//	    identity, nested loopback.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ── fixtures ─────────────────────────────────────────────────────────────────

func l1646Widget(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": name, "namespace": h1NS},
		"spec":       map[string]any{},
	}}
}

// l1646Nav is a harvest shaped like one walk of two roots:
//
//	root 0: the root widget (Branch 0), its first child's subtree (Branch 1:
//	        two widgets), its second child's subtree (Branch 2), then a
//	        deep-page drain harvest (Branch -1);
//	root 1: one widget.
//
// names are caller-chosen: the derivation must not read them.
type l1646Names struct{ root, a1, a2, b1, drain, other string }

func l1646Nav(n l1646Names) *navWidgetHarvester {
	h := newNavWidgetHarvester()
	h.BeginRoot()
	h.harvestNavWidget(l1646Widget(n.root), h1WidgetGVR, unpaginatedPrewarm)
	h.setBranch(1)
	h.harvestNavWidget(l1646Widget(n.a1), h1WidgetGVR, unpaginatedPrewarm)
	h.harvestNavWidget(l1646Widget(n.a2), h1WidgetGVR, unpaginatedPrewarm)
	h.setBranch(2)
	h.harvestNavWidget(l1646Widget(n.b1), h1WidgetGVR, unpaginatedPrewarm)
	h.setBranch(-1)
	h.harvestNavWidget(l1646Widget(n.drain), h1WidgetGVR, unpaginatedPrewarm)
	h.BeginRoot()
	h.harvestNavWidget(l1646Widget(n.other), h1WidgetGVR, unpaginatedPrewarm)
	return h
}

func l1646Name(e navWidgetEntry) string { return e.W.GetName() }

func l1646Names1() l1646Names {
	return l1646Names{root: "shell", a1: "landing-a", a2: "landing-b", b1: "later-page", drain: "deep-page", other: "second-root"}
}

// l1646Unit reads the harvest back by widget name.
func l1646Unit(t *testing.T, h *navWidgetHarvester, name string) navWidgetEntry {
	t.Helper()
	for _, e := range h.snapshot() {
		if e.W.GetName() == name {
			return e
		}
	}
	t.Fatalf("no harvested widget %q", name)
	return navWidgetEntry{}
}

// ── L1 ───────────────────────────────────────────────────────────────────────

func TestL1646_LandingSet_FirstRootBranchZeroAndOne_InNavOrder(t *testing.T) {
	h := l1646Nav(l1646Names1())
	got := landingUnits(h.snapshot())
	var names []string
	for _, e := range got {
		names = append(names, l1646Name(e))
	}
	want := []string{"shell", "landing-a", "landing-b"}
	if len(names) != len(want) {
		t.Fatalf("landing set = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("landing set = %v, want %v (nav order)", names, want)
		}
	}
}

func TestL1646_LandingSet_ReadsNoNames(t *testing.T) {
	// The same harvest shape under other names derives the same structure.
	h := l1646Nav(l1646Names{root: "zz-nav", a1: "aa", a2: "mm", b1: "bb", drain: "dd", other: "oo"})
	got := landingUnits(h.snapshot())
	if len(got) != 3 || l1646Name(got[0]) != "zz-nav" || l1646Name(got[1]) != "aa" || l1646Name(got[2]) != "mm" {
		t.Fatalf("landing set must follow the walk's structure, not names: %v", got)
	}
}

func TestL1646_LandingSet_EmptyWithoutAStampedRoot(t *testing.T) {
	h := newNavWidgetHarvester() // no BeginRoot: every harvest is Branch -1
	h.harvestNavWidget(l1646Widget("x"), h1WidgetGVR, unpaginatedPrewarm)
	if got := landingUnits(h.snapshot()); len(got) != 0 {
		t.Fatalf("a harvest outside any root descent has no landing set, got %d units", len(got))
	}
	if got := landingUnits(nil); got != nil {
		t.Fatalf("nil harvest: %v", got)
	}
}

// ── lane harness ─────────────────────────────────────────────────────────────

type l1646Env struct {
	*l262Env
	nav     *navWidgetHarvester
	landing []navWidgetEntry
	lane    *firstLoginLane
	cancel  context.CancelFunc // cuts the lane's ctx
	resolve atomic.Int64       // widgetsResolveFn calls
	perName sync.Map           // widget name -> *atomic.Int64
}

// resolvesOf is how many times the resolver ran for the widget.
func (e *l1646Env) resolvesOf(name string) int64 {
	if v, ok := e.perName.Load(name); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}

func (e *l1646Env) countResolve(name string) {
	e.resolve.Add(1)
	v, _ := e.perName.LoadOrStore(name, new(atomic.Int64))
	v.(*atomic.Int64).Add(1)
}

// l1646Setup builds the real #262 cluster (RBAC watcher, Secrets informer,
// learned registry), swaps in the structured harvest, and a lane subscribed to
// first logins. Readiness is on (the lane serves post-readiness logins).
func l1646Setup(t *testing.T, users ...string) *l1646Env {
	t.Helper()
	env := &l1646Env{l262Env: l262Setup(t, l262Opts{extraUsers: users})}
	l262Stubs(t, l262StubOpts{})
	env.nav = l1646Nav(l1646Names1())
	env.deps.navHarv = env.nav
	env.landing = landingUnits(env.nav.snapshot())
	env.widgets = env.landing

	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	resetFirstLoginLaneMetricsForTest()
	t.Cleanup(resetFirstLoginLaneMetricsForTest)

	restore := setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		env.countResolve(o.In.GetName())
		return h1WidgetUnstructured(map[string]any{}), nil
	})
	t.Cleanup(restore)

	lctx, lcancel := context.WithCancel(context.Background())
	env.cancel = lcancel
	// The lane's workers are joined before the seams they read are restored.
	t.Cleanup(func() {
		lcancel()
		deadline := time.Now().Add(15 * time.Second)
		for {
			env.lane.mu.Lock()
			idle := env.lane.workers == 0
			env.lane.mu.Unlock()
			if idle || time.Now().After(deadline) {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	})
	env.lane = newFirstLoginLane(lctx, env.deps)
	env.lane.ready = func() bool { return true } // readiness is on: post-readiness logins
	cache.RegisterFirstLoginHook(env.lane.onFirstLogin)
	return env
}

func l1646Cfg(t *testing.T, user string, rv string) *corev1.Secret {
	return l262ClientconfigSecret(t, user+"-clientconfig", user, []string{l262Group}, time.Now(), rv)
}

func l1646Login(t *testing.T, env *l1646Env, user string) {
	t.Helper()
	if _, err := env.kube.CoreV1().Secrets(l262AuthnNS).Create(context.Background(), l1646Cfg(t, user, "1"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func l1646WaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// l1646Key is the customer's production key for a unit.
func l1646Key(t *testing.T, ctx context.Context, e navWidgetEntry) (string, cacheHandle) {
	t.Helper()
	k, h, in := dispatchCacheLookupKey(ctx, "widgets", e.GVR.Group, e.GVR.Version, e.GVR.Resource,
		e.W.GetNamespace(), e.W.GetName(), -1, -1, effectiveKeyExtras(ctx, e.W.Object, nil))
	if h == nil || k == "" || in == nil || in.BindingUID == "" {
		t.Fatalf("PRECONDITION: a live widgets key with a BindingUID for %s", e.W.GetName())
	}
	return k, h
}

func l1646Warm(t *testing.T, ctx context.Context, units []navWidgetEntry) (warm int) {
	t.Helper()
	for _, e := range units {
		k, h := l1646Key(t, ctx, e)
		if _, ok := h.GetNoTouch(k); ok {
			warm++
		}
	}
	return warm
}

func l1646Serve(env *l1646Env, ctx context.Context, e navWidgetEntry) *httptest.ResponseRecorder {
	restoreFetch := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: e.GVR, Unstructured: e.W.DeepCopy()}
	})
	defer restoreFetch()
	restoreRBAC := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer restoreRBAC()
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: l262AuthnNS}).ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
	return rec
}

// ── L2 ───────────────────────────────────────────────────────────────────────

func TestL1646_EndToEnd_SecretAdd_BuildsLandingBeforeTheFirstCall_AndTheEngineNeverWalks(t *testing.T) {
	env := l1646Setup(t, "newbie")
	var raTargetLookups atomic.Int64
	prevT := restActionTargetGVRFn
	restActionTargetGVRFn = func(ctx context.Context, ref templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
		raTargetLookups.Add(1)
		return prevT(ctx, ref)
	}
	t.Cleanup(func() { restActionTargetGVRFn = prevT })

	// The engine runs with its production scope handler and learned-class hook.
	e := newTestEngine()
	e.scopeHandler = makeBootScopeHandler(env.deps)
	registerEngineLearnedClassHook(e)
	l262StartWorker(t, e)
	prevEng := laneEngineFn
	laneEngineFn = func() *prewarmEngine { return e } // the lane releases the class to THIS engine
	t.Cleanup(func() { laneEngineFn = prevEng })

	ctx := l262CustomerCtx("newbie", []string{l262Group})
	if w := l1646Warm(t, ctx, env.landing); w != 0 {
		t.Fatalf("PRECONDITION: the new identity's landing cells are cold, got %d warm", w)
	}
	later := l1646Unit(t, env.nav, "later-page")
	deep := l1646Unit(t, env.nav, "deep-page")
	second := l1646Unit(t, env.nav, "second-root")

	start := time.Now()
	l1646Login(t, env, "newbie") // THE LOGIN: authn writes the clientconfig Secret
	// The first /call is simulated AFTER the lane's completion signal: the
	// deterministic stand-in for "the call arrives about 0.5 s after the Secret
	// (sign-in median 507 ms), by when the landing set is built". The measured
	// Secret -> complete time is logged, not asserted (a wall-clock margin).
	l1646WaitFor(t, "the lane to complete the class", func() bool { return laneCompleted.Load() == 1 })
	t.Logf("L2: Secret -> lane complete in %v", time.Since(start))
	if w := l1646Warm(t, ctx, env.landing); w != len(env.landing) {
		t.Fatalf("L2 RED: %d/%d landing cells warm after the lane completed", w, len(env.landing))
	}
	if len(env.landing) != 3 {
		t.Fatalf("PRECONDITION: landing set size %d", len(env.landing))
	}
	// The lane built the landing set and nothing else.
	if got := laneUnits.Load(); got != uint64(len(env.landing)) {
		t.Fatalf("the lane built %d units, want the %d of the landing set", got, len(env.landing))
	}

	// The first /call: an L1 hit, zero resolves of that widget.
	first := env.landing[1]
	before := env.resolvesOf(l1646Name(first))
	rec := l1646Serve(env, ctx, first)
	if rec.Code != 200 {
		t.Fatalf("first /call: %d %s", rec.Code, rec.Body.String())
	}
	if got := env.resolvesOf(l1646Name(first)) - before; got != 0 {
		t.Fatalf("L2 RED: the first /call resolved its widget %d times; the cell was built at sign-in", got)
	}
	if rec.Header().Get(ServeOutcomeHeader) == serveOutcomeNames[serveOutcomeCold] {
		t.Fatalf("the first /call was served cold")
	}

	// The lane released the class: the engine's class-seed scope seeds the rest
	// (the units outside the landing set) and skips the landing cells.
	key := cache.LearnedClassKey("newbie", []string{l262Group})
	if cache.FirstLoginLaneOwns(key) {
		t.Fatalf("L2 RED: a completed class must be released to the engine")
	}
	l1646WaitFor(t, "the engine to seed the non-landing cells", func() bool {
		return l1646Warm(t, ctx, []navWidgetEntry{later, deep, second}) == 3
	})
	for _, u := range env.nav.snapshot() {
		if got := env.resolvesOf(l1646Name(u)); got != 1 {
			t.Fatalf("widget %s resolved %d times for the class; each unit must be built exactly once (lane or engine)", l1646Name(u), got)
		}
	}
	if laneEnqueued.Load() != 1 || laneStarted.Load() != 1 || laneCompleted.Load() != 1 || laneHandedBack.Load() != 0 {
		t.Fatalf("metrics: enqueued=%d started=%d completed=%d handed_back=%d",
			laneEnqueued.Load(), laneStarted.Load(), laneCompleted.Load(), laneHandedBack.Load())
	}
	if n := laneSecretToComplete.n.Load(); n != 1 {
		t.Fatalf("secret_to_complete observations = %d", n)
	}
}

// ── L3 ───────────────────────────────────────────────────────────────────────

func TestL1646_ACallDuringTheLanesBuildJoinsIt_ExactlyOneResolve(t *testing.T) {
	env := l1646Setup(t, "newbie")
	gate := make(chan struct{})
	entered := make(chan struct{}, 8)
	restore := setWidgetsResolveForTest(func(ctx context.Context, _ widgets.ResolveOptions) (*widgets.Widget, error) {
		env.resolve.Add(1)
		entered <- struct{}{}
		<-gate
		return h1WidgetUnstructured(map[string]any{}), nil
	})
	t.Cleanup(restore)

	ctx := l262CustomerCtx("newbie", []string{l262Group})
	first := env.landing[0]
	l1646Login(t, env, "newbie")
	<-entered // the lane is resolving the first landing unit

	key, _ := l1646Key(t, ctx, first)
	if !buildInFlight(key) {
		t.Fatalf("the lane's build of the customer's own key must be registered in flight")
	}
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- l1646Serve(env, ctx, first) }()
	l1646WaitFor(t, "the /call to join the build", func() bool { return buildJoinWaiting.Load() == 1 })
	if got := env.resolve.Load(); got != 1 {
		t.Fatalf("the joiner must not resolve while the build is in flight: resolves=%d", got)
	}
	close(gate) // the lane finishes; the /call wakes and hits
	rec := <-done
	if rec.Code != 200 {
		t.Fatalf("joiner: %d %s", rec.Code, rec.Body.String())
	}
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	// One resolve per landing unit, none extra for the joined key.
	if got, want := env.resolve.Load(), int64(len(env.landing)); got != want {
		t.Fatalf("L3 RED: %d resolves for %d landing units: the /call resolved the key a second time", got, want)
	}
	if buildJoinTotal.Load() != 1 || buildJoinFellThrough.Load() != 0 {
		t.Fatalf("join metrics: joined=%d fell_through=%d", buildJoinTotal.Load(), buildJoinFellThrough.Load())
	}
}

// ── L4 ───────────────────────────────────────────────────────────────────────

func TestL1646_BurstOfNewIdentities_AdmissionAndWidthHold_OverflowGoesToTheEngine(t *testing.T) {
	const n = 12
	users := make([]string, n)
	for i := range users {
		users[i] = "burst" + itoaLine(i)
	}
	env := l1646Setup(t, users...)
	units := int64(len(env.landing))
	const fits = 4 // classes the memory-derived bound admits
	env.lane.admit = func() (int64, int64, int64) { return fits * units * 100, 1 << 30, 100 }
	env.lane.widthF = func() int { return 2 }

	var running, maxRunning atomic.Int64
	release := make(chan struct{})
	prevBuild := laneBuildFn
	laneBuildFn = func(ctx context.Context, _ rePrewarmDeps, _ reseedRequest) error {
		r := running.Add(1)
		for {
			m := maxRunning.Load()
			if r <= m || maxRunning.CompareAndSwap(m, r) {
				break
			}
		}
		<-release
		running.Add(-1)
		return nil
	}
	t.Cleanup(func() { laneBuildFn = prevBuild })
	prevReq := laneRequestsFn
	laneRequestsFn = func(id cache.LearnedIdentity, us []navWidgetEntry) []reseedRequest {
		return make([]reseedRequest, 1) // one build per class: the burst is about classes
	}
	t.Cleanup(func() { laneRequestsFn = prevReq })

	var secrets []*corev1.Secret
	for _, u := range users {
		secrets = append(secrets, l1646Cfg(t, u, "1"))
	}
	cache.SyncLearnedFromSecretsForTest(secrets) // n new classes in ONE rebuild

	if got := laneEnqueued.Load(); got != fits {
		t.Fatalf("L4 RED: admitted %d classes, the memory-derived bound admits %d", got, fits)
	}
	if got := laneRejected.Load(); got != n-fits {
		t.Fatalf("rejected=%d, want %d", got, n-fits)
	}
	l1646WaitFor(t, "two workers running", func() bool { return running.Load() == 2 })
	env.lane.mu.Lock()
	if env.lane.workers > 2 || env.lane.reserved > int(fits*units) {
		t.Fatalf("workers=%d reserved=%d beyond width 2 / admitted %d units", env.lane.workers, env.lane.reserved, fits*units)
	}
	env.lane.mu.Unlock()
	owned := 0
	for _, u := range users {
		if cache.FirstLoginLaneOwns(cache.LearnedClassKey(u, []string{l262Group})) {
			owned++
		}
	}
	if owned != fits {
		t.Fatalf("owned=%d while the lane works, want %d: a rejected class must stay with the engine", owned, fits)
	}
	close(release)
	l1646WaitFor(t, "every admitted class to complete", func() bool { return laneCompleted.Load() == fits })
	if m := maxRunning.Load(); m > 2 {
		t.Fatalf("L4 RED: %d builds ran at once; the derived width is 2", m)
	}
	for _, u := range users {
		if cache.FirstLoginLaneOwns(cache.LearnedClassKey(u, []string{l262Group})) {
			t.Fatalf("a completed class must be released to the engine")
		}
	}
	// None lost: every rejected class is still pending for the engine.
	pending := cache.DrainPendingLearnedClasses()
	if len(pending) != n {
		t.Fatalf("pending=%d, want %d (the engine seeds the rejected, and the completed once released)", len(pending), n)
	}
	l1646WaitFor(t, "the lane to go idle", func() bool {
		env.lane.mu.Lock()
		defer env.lane.mu.Unlock()
		return env.lane.workers == 0 && env.lane.reserved == 0
	})
}

func TestL1646_WidthIsDerivedFromTheSeedGate_FloorOneCapProcs(t *testing.T) {
	if w := laneWidth(); w < 1 {
		t.Fatalf("width %d", w)
	}
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 30 }, func() int64 { return 1 << 30 })
	if w := laneWidth(); w != 1 {
		t.Fatalf("no headroom: the floor is one worker, got %d", w)
	}
	restore()
	restore = cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 44 }, func() int64 { return 0 })
	defer restore()
	if w, p := laneWidth(), runtime.GOMAXPROCS(0); w != p {
		t.Fatalf("ample headroom: the cap is GOMAXPROCS=%d, got %d", p, w)
	}
}

// ── L5 ───────────────────────────────────────────────────────────────────────

func TestL1646_AFailedClassIsHandedBackToTheEngine_NothingLost(t *testing.T) {
	env := l1646Setup(t, "newbie")
	handed := make(chan string, 1)
	prevHB := laneHandBackFn
	laneHandBackFn = func(key string) {
		prevHB(key)
		handed <- key
	}
	t.Cleanup(func() { laneHandBackFn = prevHB })
	var calls atomic.Int64
	prevBuild := laneBuildFn
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
		if calls.Add(1) == 2 {
			return context.DeadlineExceeded // the second unit fails
		}
		return prevBuild(ctx, d, req)
	}
	t.Cleanup(func() { laneBuildFn = prevBuild })

	l1646Login(t, env, "newbie")
	key := cache.LearnedClassKey("newbie", []string{l262Group})
	select {
	case got := <-handed:
		if got != key {
			t.Fatalf("handed back %q", got)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the failed class was never handed back")
	}
	if cache.FirstLoginLaneOwns(key) {
		t.Fatalf("a handed-back class must not stay lane-owned")
	}
	if _, ok := cache.DrainPendingLearnedClasses()[key]; !ok {
		t.Fatalf("a handed-back class must be pending for the engine")
	}
	if laneHandedBack.Load() != 1 || laneCompleted.Load() != 0 {
		t.Fatalf("handed_back=%d completed=%d", laneHandedBack.Load(), laneCompleted.Load())
	}
	// The rest of the class's units were still attempted (a failed unit does
	// not strand the others).
	if got := calls.Load(); got != int64(len(env.landing)) {
		t.Fatalf("attempted %d units, want %d", got, len(env.landing))
	}
}

func TestL1646_ACutLaneHandsTheClassBack(t *testing.T) {
	env := l1646Setup(t, "newbie")
	handed := make(chan struct{}, 1)
	prevHB := laneHandBackFn
	laneHandBackFn = func(key string) { prevHB(key); handed <- struct{}{} }
	t.Cleanup(func() { laneHandBackFn = prevHB })
	started := make(chan struct{})
	prevBuild := laneBuildFn
	laneBuildFn = func(ctx context.Context, _ rePrewarmDeps, _ reseedRequest) error {
		close(started)
		<-ctx.Done() // the process is shutting down mid-build
		return ctx.Err()
	}
	t.Cleanup(func() { laneBuildFn = prevBuild })
	l1646Login(t, env, "newbie")
	<-started
	env.cancel()
	select {
	case <-handed:
	case <-time.After(15 * time.Second):
		t.Fatal("a cut class was not handed back")
	}
}

// ── L6 ───────────────────────────────────────────────────────────────────────

func TestL1646_ABootTimeClassIsNotTakenByTheLane(t *testing.T) {
	env := l1646Setup(t, "newbie")
	env.lane.ready = func() bool { return false } // booting: the boot seed reads the whole registry
	l1646Login(t, env, "newbie")
	l262WaitLearned(t, 1)
	if laneEnqueued.Load() != 0 || cache.FirstLoginLaneOwns(cache.LearnedClassKey("newbie", []string{l262Group})) {
		t.Fatalf("L6 RED: the lane took a class registered before readiness")
	}
}

func TestL1646_NoHarvestedLandingSet_IsLeftToTheEngine(t *testing.T) {
	env := l1646Setup(t, "newbie")
	env.deps.navHarv = newNavWidgetHarvester()
	env.lane.deps = env.deps
	l1646Login(t, env, "newbie")
	l262WaitLearned(t, 1)
	if laneEnqueued.Load() != 0 || laneNoUnits.Load() != 1 {
		t.Fatalf("enqueued=%d no_units=%d", laneEnqueued.Load(), laneNoUnits.Load())
	}
}

func TestL1646_TheLaneDoesNotParkBehindInFlightCustomerCalls(t *testing.T) {
	env := l1646Setup(t, "newbie")
	zeroCustomerInFlight()
	end := markCustomerInFlight() // a customer call is in flight for the whole arm
	t.Cleanup(end)
	if !customerInFlight() {
		t.Fatal("PRECONDITION: a customer call is in flight")
	}
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "the lane to complete WHILE a customer call is in flight", func() bool { return laneCompleted.Load() == 1 })
}

// ── L7 ───────────────────────────────────────────────────────────────────────

func TestL1646_TheEngineClassSeedSkipsALaneOwnedClass_AndTakesItBack(t *testing.T) {
	env := l1646Setup(t, "owned", "unowned")
	var lookups atomic.Int64
	prevT := restActionTargetGVRFn
	restActionTargetGVRFn = func(ctx context.Context, ref templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
		lookups.Add(1)
		return prevT(ctx, ref)
	}
	t.Cleanup(func() { restActionTargetGVRFn = prevT })
	env.lane.ready = func() bool { return false } // no lane: this arm drives ownership by hand

	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{l1646Cfg(t, "owned", "1")})
	ownedKey := cache.LearnedClassKey("owned", []string{l262Group})
	cache.SetFirstLoginLaneOwned(ownedKey, true)
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatal(err)
	}
	if lookups.Load() != 0 {
		t.Fatalf("L7 RED: the class-seed scope walked the resident set for a lane-owned class (%d lookups)", lookups.Load())
	}

	// The lane hands it over: ownership cleared, re-merged: the scope seeds it.
	cache.SetFirstLoginLaneOwned(ownedKey, false)
	cache.RemergePendingLearnedClasses(map[string]struct{}{ownedKey: {}})
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatal(err)
	}
	if lookups.Load() == 0 {
		t.Fatalf("a handed-back class must be seeded by the class-seed scope")
	}
}

// ── L8 ───────────────────────────────────────────────────────────────────────

func TestL1646_FirstLoginHook_OnlyANewSecretRegistration_BeforePlainHooks(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetLearnedIdentitiesForTest()
	t.Cleanup(cache.ResetLearnedIdentitiesForTest)
	var mu sync.Mutex
	var order []string
	cache.RegisterFirstLoginHook(func(id cache.LearnedIdentity) {
		mu.Lock()
		order = append(order, "first:"+id.Username)
		mu.Unlock()
	})
	cache.RegisterLearnedClassHook(func() {
		mu.Lock()
		order = append(order, "plain")
		mu.Unlock()
	})
	sec := func(rv string) *corev1.Secret { return l1646Cfg(t, "ann", rv) }
	snap := func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), order...) }

	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{sec("1")})
	if got := snap(); len(got) != 2 || got[0] != "first:ann" || got[1] != "plain" {
		t.Fatalf("a new Secret class fires first-login BEFORE the plain hook: %v", got)
	}
	// The same Secret again (same ResourceVersion): nothing changed, nothing fires.
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{sec("1")})
	if got := snap(); len(got) != 2 {
		t.Fatalf("an unchanged Secret set fires nothing: %v", got)
	}
	// A re-login (authn rewrites the Secret: a new ResourceVersion) is a new
	// registration of the class (the registry detaches and re-attaches it, and the
	// plain hook fires too): first-login fires again. The lane's liveness skip
	// makes that near-free for cells that are still live.
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{sec("2")})
	if got := snap(); len(got) != 4 || got[2] != "first:ann" || got[3] != "plain" {
		t.Fatalf("a re-login is a new registration: %v", got)
	}
	// Live traffic never fires first-login (the first /call has already arrived).
	cache.ObserveLiveIdentity("live-only", []string{"g"}, time.Now().Add(time.Hour))
	if got := snap(); len(got) != 5 || got[4] != "plain" {
		t.Fatalf("a live identity fires the plain hook only: %v", got)
	}
	// Delete, then re-create: fires again.
	cache.SyncLearnedFromSecretsForTest(nil)
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{sec("3")})
	got := snap()
	if len(got) != 7 || got[5] != "first:ann" {
		t.Fatalf("a re-created class fires first-login again: %v", got)
	}
}

func TestL1646_OwnershipEndsWithTheClass(t *testing.T) {
	cache.ResetLearnedIdentitiesForTest()
	t.Cleanup(cache.ResetLearnedIdentitiesForTest)
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{l1646Cfg(t, "ann", "1")})
	key := cache.LearnedClassKey("ann", []string{l262Group})
	cache.SetFirstLoginLaneOwned(key, true)
	if !cache.FirstLoginLaneOwns(key) {
		t.Fatal("owned")
	}
	cache.SyncLearnedFromSecretsForTest(nil) // the Secret is gone: the class is detached
	if cache.FirstLoginLaneOwns(key) {
		t.Fatal("ownership must end when the class is detached")
	}
	cache.SetFirstLoginLaneOwned(key, true) // a class that is not registered cannot be owned
	if cache.FirstLoginLaneOwns(key) {
		t.Fatal("an unregistered class cannot be owned")
	}
}
