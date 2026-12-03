package dispatchers

// first_login_lane_claims_1728fix_test.go — #1718 review findings on #1728.
//
//	F1  a customer promoted the Nav claim and is still building it: the lane
//	    waits for that flight and reads its cell, it never resolves the Menu
//	    beside it; when the flight ends with no cell (a failed build) the lane
//	    falls back to exactly one direct resolve
//	F2  a unit parked on the real admission gate whose cell another path stored
//	    meanwhile skips past the gate (the post-gate skip re-ask), for the widget
//	    leg (seedOneWidget, via the lane) and for the RESTAction leg
//	    (seedOneRestaction)

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
)

// l1728GateSeams installs the admission-gate seams (a ceiling so small that a
// second unit cannot be admitted beside a first) and returns hold: it takes the
// gate and returns its (idempotent) release. A unit that starts while the gate
// is held parks on the REAL seed gate.
func l1728GateSeams(t *testing.T) (hold func() (release func())) {
	t.Helper()
	resetSeedBoundForTest() // the uncalibrated estimate: one unit weighs the whole ceiling
	t.Cleanup(resetSeedBoundForTest)
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 20 }, func() int64 { return 0 })
	t.Cleanup(restore)
	return func() func() {
		holderRelease, err := enterSeedUnit(context.Background(), "test-holder")
		if err != nil {
			t.Error(err)
			return func() {}
		}
		released := false
		release := func() {
			if !released {
				released = true
				holderRelease()
			}
		}
		t.Cleanup(release)
		return release
	}
}

// l1728ParkLaneAtTheNav makes the lane's Nav unit (and only it: the shell units
// before it pass) park on the real gate with its claim unstarted. The returned
// channel yields the gate's release once the lane is parked.
func l1728ParkLaneAtTheNav(t *testing.T) <-chan func() {
	t.Helper()
	hold := l1728GateSeams(t)
	out := make(chan func(), 1)
	prev := laneMenuObjectFn
	laneMenuObjectFn = func(ctx context.Context, d rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
		out <- hold()
		return prev(ctx, d, id, u)
	}
	t.Cleanup(func() { laneMenuObjectFn = prev })
	return out
}

// l1728CountDirectMenuResolves counts the lane's DIRECT Menu resolves (the
// fallback laneResolveMenuFn), the resolve a joined customer build must make
// unnecessary.
func l1728CountDirectMenuResolves(t *testing.T) *atomic.Int64 {
	t.Helper()
	var n atomic.Int64
	prev := laneResolveMenuFn
	laneResolveMenuFn = func(ctx context.Context, d rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
		n.Add(1)
		return prev(ctx, d, id, u)
	}
	t.Cleanup(func() { laneResolveMenuFn = prev })
	return &n
}

// l1728CustomerMidNavBuild parks the lane's Nav unit on the gate with its claim
// unstarted, then has a customer promote it and start (and hold) its own build.
// It returns the customer's pending response, the gate that releases the
// customer's resolve, and the lane's gate release.
func l1728CustomerMidNavBuild(t *testing.T, env *l1646Env, g *l1718Gates) (done <-chan *httptest.ResponseRecorder, navGate chan struct{}, releaseLane func()) {
	t.Helper()
	parked := l1728ParkLaneAtTheNav(t)
	navGate = g.hold("nav")
	nav := l1718Unit(t, env, "nav")
	l1646Login(t, env, "newbie")
	releaseLane = <-parked
	l1646WaitFor(t, "the lane's Nav unit to park on the gate", func() bool { return l1718GateWaiters() > 0 })
	l1718WaitClaim(t, l1718KeyOf(t, nav))
	done = l1718Async(env, l1718Ctx(), nav) // promotes the claim, builds it itself
	g.waitEntered(t, "nav")
	return done, navGate, releaseLane
}

func TestL1728_F1_TheLaneWaitsForACustomersNavBuild_NeverResolvesBesideIt(t *testing.T) {
	env, g := l1718Setup(t)
	direct := l1728CountDirectMenuResolves(t)
	done, navGate, releaseLane := l1728CustomerMidNavBuild(t, env, g)
	releaseLane() // the lane's Nav unit gets through the gate: its claim is promoted, it builds nothing
	l1646WaitFor(t, "the lane to join the customer's flight", func() bool { return buildJoinWaiting.Load() == 1 })
	if got := direct.Load(); got != 0 {
		t.Fatalf("the lane resolved the Menu beside the customer's build: %d direct resolves", got)
	}
	close(navGate)
	l1718Recv(t, "customer /call", done)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := env.resolvesOf("nav"); got != 1 {
		t.Fatalf("the Nav was resolved %d times, want exactly the customer's one", got)
	}
	if got := direct.Load(); got != 0 {
		t.Fatalf("the lane resolved the Menu directly %d times, want 0 (it used the customer's cell)", got)
	}
	l1718AtMostOnce(t, env)
	l1718NoLandingFlights(t, env)
}

func TestL1728_F1_WhenTheCustomersBuildLeavesNoCell_TheLaneResolvesDirectlyExactlyOnce(t *testing.T) {
	env, g := l1718Setup(t)
	direct := l1728CountDirectMenuResolves(t)
	g.mu.Lock()
	g.failOne["nav"] = true // the customer's build fails
	g.mu.Unlock()
	done, navGate, releaseLane := l1728CustomerMidNavBuild(t, env, g)
	releaseLane()
	l1646WaitFor(t, "the lane to join the customer's flight", func() bool { return buildJoinWaiting.Load() == 1 })
	if got := direct.Load(); got != 0 {
		t.Fatalf("the lane resolved before the customer's build ended: %d direct resolves", got)
	}
	close(navGate)
	select { // the customer's failed /call answers; its status is not under test
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("the customer's /call hung")
	}
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := direct.Load(); got != 1 {
		t.Fatalf("%d direct Menu resolves, want exactly one fallback after the customer's build left no cell", got)
	}
	l1718NoLandingFlights(t, env)
}

func TestL1728_F1_WhenTheCustomersPutIsDeclined_TheLaneResolvesDirectlyExactlyOnce(t *testing.T) {
	env, g := l1718Setup(t)
	direct := l1728CountDirectMenuResolves(t)
	g.mu.Lock()
	g.declineOne["nav"] = true // the customer's build completes, its Put is declined: no cell
	g.mu.Unlock()
	done, navGate, releaseLane := l1728CustomerMidNavBuild(t, env, g)
	releaseLane()
	l1646WaitFor(t, "the lane to join the customer's flight", func() bool { return buildJoinWaiting.Load() == 1 })
	if got := direct.Load(); got != 0 {
		t.Fatalf("the lane resolved before the customer's build ended: %d direct resolves", got)
	}
	close(navGate)
	l1718Recv(t, "customer /call", done) // the build completed: the customer is served 200
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := direct.Load(); got != 1 {
		t.Fatalf("%d direct Menu resolves, want exactly one fallback after the customer's Put was declined", got)
	}
	l1718NoLandingFlights(t, env)
}

// ── F2 ───────────────────────────────────────────────────────────────────────

func TestL1728_F2_AWidgetUnitParkedOnTheGate_SkipsWhenAnotherPathStoredItsCell(t *testing.T) {
	env, _ := l1718Setup(t)
	parked := l1728ParkLaneAtTheNav(t)
	nav := l1718Unit(t, env, "nav")
	ctx := l1718Ctx()
	key, handle, in := dispatchCacheLookupKey(ctx, "widgets", nav.GVR.Group, nav.GVR.Version, nav.GVR.Resource,
		nav.W.GetNamespace(), nav.W.GetName(), -1, -1, effectiveKeyExtras(ctx, nav.W.Object, nil))
	if handle == nil || key == "" || in == nil {
		t.Fatal("PRECONDITION: a live widgets key")
	}
	raw, err := json.Marshal(l1646StdMenu())
	if err != nil {
		t.Fatal(err)
	}
	l1646Login(t, env, "newbie")
	release := <-parked
	l1646WaitFor(t, "the Nav unit to park on the gate", func() bool { return l1718GateWaiters() > 0 })
	f := l1718WaitClaim(t, key)
	if f.state.Load() != flightClaimed {
		t.Fatalf("PRECONDITION: the parked unit holds an UNSTARTED claim, state=%d", f.state.Load())
	}
	// another path (not a customer promotion) stores the Nav's cell meanwhile
	putFixture(handle, key, &cache.ResolvedEntry{RawJSON: raw, Inputs: in})
	release()
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := env.resolvesOf("nav"); got != 0 {
		t.Fatalf("the parked unit resolved a key whose cell was already live: resolves(nav)=%d", got)
	}
	if s := l1718Stats(); s.UnitsReleasedBuilt == 0 {
		t.Fatalf("the skipped unit's claim was not released unbuilt: %+v", s)
	}
	l1718NoLandingFlights(t, env)
}

func TestL1728_F2_ARestactionUnitParkedOnTheGate_SkipsWhenAnotherPathStoredItsCell(t *testing.T) {
	watcher1483Seed(t)
	release := l1728GateSeams(t)()
	origGet, origPut := seedObjectsGetFn, seedRestactionResolveAndPutFn
	t.Cleanup(func() { seedObjectsGetFn, seedRestactionResolveAndPutFn = origGet, origPut })
	seedObjectsGetFn = func(context.Context, templatesv1.ObjectReference) objects.Result { return fetchedRestaction(false) }
	tails := make(chan struct{}, 4)
	seedRestactionResolveAndPutFn = func(
		_, _ context.Context, _ *templatesv1.RESTAction, _ templatesv1.ObjectReference,
		_, _ string, _ cacheHandle, _ *cache.ResolvedKeyInputs, _ objects.Result,
		_ *cache.StageErrorSink, _ *cache.ExternalTouchedSink,
	) error {
		tails <- struct{}{}
		return nil
	}
	ref := templatesv1.ObjectReference{
		Reference:  templatesv1.Reference{Name: "hub-spoke-ra", Namespace: "krateo-system"},
		APIVersion: restActionGVR.Group + "/" + restActionGVR.Version,
		Resource:   restActionGVR.Resource,
	}
	ctx := seedCohortCtx(s1483Allowed)
	key, handle, in := dispatchCacheLookupKey(ctx, "restactions", restActionGVR.Group, restActionGVR.Version,
		ref.Resource, ref.Namespace, ref.Name, -1, -1, nil)
	if handle == nil || key == "" || in == nil || in.BindingUID == "" {
		t.Fatal("PRECONDITION: a live restactions key with a BindingUID")
	}
	errc := make(chan error, 1)
	go func() { errc <- seedOneRestaction(ctx, ref, "krateo-system", seedModeKeepwarm) }()
	l1646WaitFor(t, "the unit to park on the gate", func() bool { return l1718GateWaiters() > 0 })
	putFixture(handle, key, &cache.ResolvedEntry{RawJSON: []byte(`{"ok":true}`), Inputs: in})
	release()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("seedOneRestaction: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the unit never returned")
	}
	if n := len(tails); n != 0 {
		t.Fatalf("the parked unit resolved a key whose cell was already live: %d resolve tails", n)
	}
}

// ── F3 ───────────────────────────────────────────────────────────────────────

// The customer that took a claim over is cancelled mid-build while three
// joiners wait on its flight: all three wake (through the flight's end, not
// their own ctx), each resolves for itself, nothing hangs and no flight or
// claim is left.
func TestL1728_F3_ThePromotersCtxCancelledMidBuild_WakesEveryJoiner_EachResolvesForItself(t *testing.T) {
	env, g := l1718Setup(t)
	lead := g.hold("ishell") // park the lane on an earlier unit: chip's claim stays unstarted
	chipGate := g.hold("chip")
	chip := l1718Unit(t, env, "chip")
	key := l1718KeyOf(t, chip)
	l1646Login(t, env, "newbie")
	g.waitEntered(t, "ishell")
	l1718WaitClaim(t, key)

	pctx, pcancel := context.WithCancel(l1718Ctx())
	defer pcancel()
	promoter := l1718Async(env, pctx, chip) // promotes chip's claim and builds it
	g.waitEntered(t, "chip")

	const joiners = 3
	var outs [joiners]<-chan *httptest.ResponseRecorder
	for i := range outs {
		outs[i] = l1718Async(env, l1718Ctx(), chip)
	}
	l1646WaitFor(t, "three joiners to wait on the promoter's flight", func() bool { return buildJoinWaiting.Load() == joiners })

	pcancel() // the promoter's request is cancelled mid-build
	select {  // its status is not under test
	case <-promoter:
	case <-time.After(15 * time.Second):
		t.Fatal("the cancelled promoter never returned")
	}
	// every joiner wakes through the flight's end, none through its own ctx
	l1646WaitFor(t, "every joiner to wake", func() bool { return buildJoinWaiting.Load() == 0 })
	if n := buildJoinCancelled.Load(); n != 0 {
		t.Fatalf("%d joiners left through their own ctx, not through the flight's end", n)
	}
	close(chipGate) // the joiners resolve for themselves
	for i, o := range outs {
		l1718Recv(t, "joiner "+string(rune('0'+i)), o)
	}
	if got := env.resolvesOf("chip"); got != 1+joiners {
		t.Fatalf("resolves(chip)=%d, want the cancelled promoter's one plus one per joiner (%d)", got, 1+joiners)
	}
	close(lead)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	l1718NoLandingFlights(t, env)
}
