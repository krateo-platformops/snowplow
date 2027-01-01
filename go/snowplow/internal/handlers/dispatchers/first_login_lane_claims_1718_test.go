package dispatchers

// first_login_lane_claims_1718_test.go — #1718: the lane claims its landing
// keys before building, a customer /call joins or takes over a claim instead of
// resolving cold, and every exit of a lane job ends every claim.
//
//	C1  a /call at each lane stage (before the Nav, during the Nav, during an
//	    earlier unit, during its own unit, after) is served once, never resolves
//	    a claimed key a second time, never waits behind an unrelated unit
//	C2  a lane killed at each step releases its waiters and its claims
//	C3  demand promotion builds the key once
//	C4  key parity: the claimed key is the key the customer's /call mints and
//	    the unit's Put stores under, for a paginated landing widget
//	C5  the counters move as specified
//	C6  a promoted claim ends with its request, hit or not: no later waiter hangs
//	C7  a unit parked on the seed admission gate is promotable

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ── harness ──────────────────────────────────────────────────────────────────

type l1718Gates struct {
	env        *l1646Env
	mu         sync.Mutex
	gate       map[string]chan struct{}
	failOne    map[string]bool // the named widget's NEXT resolve fails (after its gate)
	declineOne map[string]bool // the named widget's NEXT request resolve completes but touches an external endpoint, so its Put is declined
	entered    chan string
}

// hold makes the resolver of the named widget block until the returned
// channel is closed or the resolving ctx ends.
func (g *l1718Gates) hold(name string) chan struct{} {
	ch := make(chan struct{})
	g.mu.Lock()
	g.gate[name] = ch
	g.mu.Unlock()
	return ch
}

func (g *l1718Gates) stub(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
	name := o.In.GetName()
	g.env.countResolve(name)
	g.entered <- name
	g.mu.Lock()
	ch := g.gate[name]
	g.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	g.mu.Lock()
	fail := g.failOne[name]
	delete(g.failOne, name)
	g.mu.Unlock()
	if fail {
		return nil, errors.New("injected resolve failure")
	}
	g.mu.Lock()
	decline := g.declineOne[name]
	g.mu.Unlock()
	if sink := cache.ExternalTouchedSinkFromContext(ctx); decline && sink != nil {
		g.mu.Lock()
		delete(g.declineOne, name)
		g.mu.Unlock()
		sink.Bump() // the resolve touched an external endpoint: the Put gate declines the cell
	}
	u := navWidgetEntry{GVR: h1WidgetGVR, Namespace: o.In.GetNamespace(), Name: name}
	if l1646IsMenu(g.env.nav, u) {
		return &unstructured.Unstructured{Object: l1646StdMenu()}, nil
	}
	return &unstructured.Unstructured{Object: l1646AnswerOf(g.env.nav, u)}, nil
}

func (g *l1718Gates) waitEntered(t *testing.T, name string) {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case n := <-g.entered:
			if n == name {
				return
			}
		case <-deadline:
			t.Fatalf("the resolver never entered %q", name)
		}
	}
}

// l1718Setup is the lane harness with the REAL way to an answer (what the unit's build
// resolved, else its cell) and a gated resolver.
func l1718Setup(t *testing.T) (*l1646Env, *l1718Gates) {
	t.Helper()
	env := l1646Setup(t, "newbie")
	prevMenu := laneAnswerFn
	laneAnswerFn = laneAnswerOf
	t.Cleanup(func() { laneAnswerFn = prevMenu })
	cache.ResetFirstLoginLaneStatsForTest()
	t.Cleanup(cache.ResetFirstLoginLaneStatsForTest)
	g := &l1718Gates{env: env, gate: map[string]chan struct{}{}, failOne: map[string]bool{}, declineOne: map[string]bool{}, entered: make(chan string, 4096)}
	t.Cleanup(setWidgetsResolveForTest(g.stub))
	t.Cleanup(setFetchObjectForTest(func(req *http.Request) objects.Result {
		for _, e := range env.landing {
			if e.Name == req.URL.Query().Get("u") {
				return objects.Result{GVR: e.GVR, Unstructured: liveObj(e)}
			}
		}
		return objects.Result{}
	}))
	t.Cleanup(setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true }))
	return env, g
}

func l1718Unit(t *testing.T, env *l1646Env, name string) navWidgetEntry {
	t.Helper()
	for _, e := range env.landing {
		if e.Name == name {
			return e
		}
	}
	t.Fatalf("PRECONDITION: landing unit %q", name)
	return navWidgetEntry{}
}

func l1718Ctx() context.Context { return l262CustomerCtx("newbie", []string{l262Group}) }

// l1718Serve is the customer's /call for a unit, with an optional query
// (without the leading "?"). The fetch and RBAC seams are installed once by
// l1718Setup: concurrent /calls must not swap process globals.
func l1718Serve(env *l1646Env, ctx context.Context, e navWidgetEntry, query string) *httptest.ResponseRecorder {
	url := "/call?u=" + e.Name
	if query != "" {
		url += "&" + query
	}
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: l262AuthnNS}).ServeHTTP(rec, httptest.NewRequest("GET", url, nil).WithContext(ctx))
	return rec
}

func l1718Async(env *l1646Env, ctx context.Context, e navWidgetEntry) <-chan *httptest.ResponseRecorder {
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- l1718Serve(env, ctx, e, "") }()
	return done
}

func l1718Recv(t *testing.T, what string, ch <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	select {
	case rec := <-ch:
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", what, rec.Code, rec.Body.String())
		}
		return rec
	case <-time.After(15 * time.Second):
		t.Fatalf("%s: the /call hung", what)
		return nil
	}
}

func l1718KeyOf(t *testing.T, e navWidgetEntry) string {
	k, _ := l1646Key(t, l1718Ctx(), e)
	return k
}

func l1718WaitClaim(t *testing.T, key string) *buildFlight {
	t.Helper()
	var f *buildFlight
	l1646WaitFor(t, "the claim on the key", func() bool {
		v, ok := builds.m.Load(key)
		if ok {
			f = v.(*buildFlight)
		}
		return ok
	})
	return f
}

func l1718NoLandingFlights(t *testing.T, env *l1646Env) {
	t.Helper()
	for _, e := range env.landing {
		k := l1718KeyOf(t, e)
		l1646WaitFor(t, "no flight left on "+e.Name, func() bool { return !buildInFlight(k) })
	}
	if n := buildInflight.Load(); n != 0 {
		t.Fatalf("a build is still counted in flight: %d", n)
	}
}

func l1718AtMostOnce(t *testing.T, env *l1646Env) {
	t.Helper()
	for _, e := range env.landing {
		if n := env.resolvesOf(e.Name); n > 1 {
			t.Fatalf("%s was resolved %d times", e.Name, n)
		}
	}
}

func l1718Stats() cache.FirstLoginLaneStats { return cache.FirstLoginLaneStatsSnapshot() }

// ── C1 ───────────────────────────────────────────────────────────────────────

func TestL1718_ACallAtEachLaneStage_IsServedOnce_NeverColdWhileAClaimExists_NeverHangs(t *testing.T) {
	// the Nav seam: parks the lane after the Nav is claimed, before its build.
	type stage struct {
		name   string
		target string
		// how the stage is reached
		holdSeam   bool   // park the lane before it starts the Nav
		holdName   string // gate this unit's resolver
		oneAtATime bool   // #1849: the lane at width one, so a unit behind the held one has not started
		wantServed string // "promoted" | "joined" | "hit"
	}
	stages := []stage{
		{name: "before_nav", target: "nav", holdSeam: true, wantServed: "promoted"},
		{name: "during_nav", target: "nav", holdName: "nav", wantServed: "joined"},
		{name: "during_earlier_unit", target: "switcher", holdName: "chip", oneAtATime: true, wantServed: "promoted"},
		{name: "during_earlier_unit_home_page", target: "pb2", holdName: "pb1", oneAtATime: true, wantServed: "promoted"},
		{name: "during_own_unit", target: "chip", holdName: "chip", wantServed: "joined"},
		{name: "after", target: "chip", wantServed: "hit"},
	}
	for _, st := range stages {
		t.Run(st.name, func(t *testing.T) {
			env, g := l1718Setup(t)
			if st.oneAtATime {
				l1849OneUnitAtATime(env)
			}
			seam := make(chan struct{})
			seamIn := make(chan struct{}, 1)
			if st.holdSeam {
				// "Before the Nav" is the Nav's own build parked
				// before it starts (its claim unstarted).
				l1849ParkUnitBuild(t, "nav", seamIn, seam)
			}
			var gate chan struct{}
			if st.holdName != "" {
				gate = g.hold(st.holdName)
			}
			target := l1718Unit(t, env, st.target)
			key := l1718KeyOf(t, target)
			ctx := l1718Ctx()
			l1646Login(t, env, "newbie")

			switch {
			case st.holdSeam:
				<-seamIn
			case st.holdName != "":
				g.waitEntered(t, st.holdName)
			default:
				l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
			}
			// the key the customer will ask for is claimed (or, for a home-page
			// unit, the lane is past the Nav, so it is claimed too) unless the lane is done
			if st.wantServed != "hit" {
				l1718WaitClaim(t, key)
			}

			done := l1718Async(env, ctx, target)
			switch st.wantServed {
			case "promoted":
				// the customer builds it itself, at once: it is NOT behind the held unit
				l1718Recv(t, "promoted /call", done)
				if gate != nil && st.holdName == st.target {
					t.Fatal("PRECONDITION")
				}
			case "joined":
				l1646WaitFor(t, "the /call to join the lane's build", func() bool { return buildJoinWaiting.Load() == 1 })
				if got := env.resolvesOf(st.target); got != 1 {
					t.Fatalf("the joiner must not resolve: resolves(%s)=%d", st.target, got)
				}
				close(gate)
				gate = nil
				l1718Recv(t, "joined /call", done)
			case "hit":
				l1718Recv(t, "post-lane /call", done)
			}
			if st.holdSeam {
				close(seam)
			}
			if gate != nil {
				close(gate)
			}
			l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
			if got := env.resolvesOf(st.target); got != 1 {
				t.Fatalf("%s: the key was resolved %d times, want exactly one build", st.name, got)
			}
			l1718AtMostOnce(t, env)
			l1718NoLandingFlights(t, env)
			s := l1718Stats()
			switch st.wantServed {
			case "promoted":
				if s.CallPromoted != 1 || s.CallJoinedClaim != 0 {
					t.Fatalf("%s: promoted=%d joined=%d, want 1/0 (the claim was not seen: cold)", st.name, s.CallPromoted, s.CallJoinedClaim)
				}
			case "joined":
				if s.CallJoinedClaim != 1 || s.CallPromoted != 0 {
					t.Fatalf("%s: joined=%d promoted=%d, want 1/0", st.name, s.CallJoinedClaim, s.CallPromoted)
				}
			case "hit":
				if s.CallPromoted != 0 || s.CallJoinedClaim != 0 || s.CallNoClaim != 1 {
					t.Fatalf("%s: promoted=%d joined=%d no_claim=%d, want 0/0/1", st.name, s.CallPromoted, s.CallJoinedClaim, s.CallNoClaim)
				}
			}
		})
	}
}

// ── C2 ───────────────────────────────────────────────────────────────────────

func TestL1718_ALaneKilledAtEachStep_ReleasesItsWaitersAndItsClaims(t *testing.T) {
	steps := []struct {
		name   string
		hold   string // the unit whose resolver the lane parks in
		waiter string // the unit a /call waits on at that point ("" = none)
		seam   bool   // park before the Nav instead
	}{
		{name: "before_nav", seam: true},
		{name: "in_nav", hold: "nav", waiter: "nav"},
		{name: "in_earlier_unit", hold: "ishell", waiter: "ishell"},
		{name: "in_own_unit", hold: "chip", waiter: "chip"},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			env, g := l1718Setup(t)
			seamIn := make(chan struct{}, 1)
			if st.seam {
				// #1849: the Nav's own build parked before it starts, until the kill.
				l1849ParkUnitBuild(t, "nav", seamIn, nil)
			}
			var gate chan struct{}
			if st.hold != "" {
				gate = g.hold(st.hold)
			}
			l1646Login(t, env, "newbie")
			var done <-chan *httptest.ResponseRecorder
			if st.seam {
				<-seamIn
			} else {
				g.waitEntered(t, st.hold)
				done = l1718Async(env, l1718Ctx(), l1718Unit(t, env, st.waiter))
				l1646WaitFor(t, "the waiter to join the started claim", func() bool { return buildJoinWaiting.Load() == 1 })
			}
			env.cancel() // the lane is killed
			if done != nil {
				// the waiter is released BY THE KILL, with its gate still shut
				l1646WaitFor(t, "the kill to release the waiter", func() bool { return buildJoinWaiting.Load() == 0 })
				if buildJoinCancelled.Load() != 0 {
					t.Fatal("the waiter left through its own ctx, not through the release")
				}
				close(gate) // the released waiter now resolves for itself
				l1718Recv(t, "released waiter", done)
			}
			l1646WaitFor(t, "the lane to end", func() bool {
				env.lane.mu.Lock()
				defer env.lane.mu.Unlock()
				return env.lane.workers == 0
			})
			l1718NoLandingFlights(t, env)
			// a later /call is not stuck behind a dead lane
			l1718Recv(t, "later /call", l1718Async(env, l1718Ctx(), l1718Unit(t, env, "switcher")))
		})
	}
}

func TestL1718_AFailedUnitAndAPanickingUnit_ReleaseEveryClaim(t *testing.T) {
	t.Run("handed_back", func(t *testing.T) {
		env, _ := l1718Setup(t)
		handed := make(chan struct{}, 1)
		prevHB := laneHandBackFn
		laneHandBackFn = func(k string) { prevHB(k); handed <- struct{}{} }
		t.Cleanup(func() { laneHandBackFn = prevHB })
		var calls atomic.Int64
		prev := laneBuildFn
		laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
			if calls.Add(1) == 3 {
				return context.DeadlineExceeded
			}
			return prev(ctx, d, req)
		}
		t.Cleanup(func() { laneBuildFn = prev })
		l1646Login(t, env, "newbie")
		<-handed
		l1646WaitFor(t, "the lane to end", func() bool { return laneHandedBack.Load() == 1 })
		l1718NoLandingFlights(t, env)
		if s := l1718Stats(); s.UnitsReleasedBuilt == 0 || s.UnitsClaimed == 0 {
			t.Fatalf("claimed=%d released_unbuilt=%d", s.UnitsClaimed, s.UnitsReleasedBuilt)
		}
	})
	t.Run("panic", func(t *testing.T) {
		env, _ := l1718Setup(t)
		env.lane.ready = func() bool { return false } // the hook leaves the class to this test
		l1646Login(t, env, "newbie")
		key := cache.LearnedClassKey("newbie", []string{l262Group})
		l1646WaitFor(t, "the class to register", func() bool { _, ok := l1718IdentityByKey(key); return ok })
		id, _ := l1718IdentityByKey(key)
		var calls atomic.Int64
		prev := laneBuildFn
		laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
			if calls.Add(1) == 3 {
				panic("unit panicked")
			}
			return prev(ctx, d, req)
		}
		t.Cleanup(func() { laneBuildFn = prev })
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = recover() }()
			env.lane.run(&laneJob{id: id, key: key, enqueued: time.Now()})
		}()
		<-done
		l1718NoLandingFlights(t, env)
	})
}

// ── C3 ───────────────────────────────────────────────────────────────────────

func TestL1718_DemandPromotion_BuildsTheKeyOnce(t *testing.T) {
	env, g := l1718Setup(t)
	l1849OneUnitAtATime(env)
	hold := g.hold("chip") // the lane sits in an earlier unit
	targetGate := g.hold("switcher")
	target := l1718Unit(t, env, "switcher")
	key := l1718KeyOf(t, target)
	l1646Login(t, env, "newbie")
	g.waitEntered(t, "chip")
	l1718WaitClaim(t, key)

	const n = 5
	var dones []<-chan *httptest.ResponseRecorder
	for i := 0; i < n; i++ {
		dones = append(dones, l1718Async(env, l1718Ctx(), target))
	}
	g.waitEntered(t, "switcher") // the ONE promoter is resolving
	l1646WaitFor(t, "the others to wait on the promoter", func() bool { return buildJoinWaiting.Load() == n-1 })
	if got := env.resolvesOf("switcher"); got != 1 {
		t.Fatalf("%d concurrent /calls for one claimed key resolved it %d times", n, got)
	}
	close(targetGate)
	for _, d := range dones {
		l1718Recv(t, "demand /call", d)
	}
	close(hold)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := env.resolvesOf("switcher"); got != 1 {
		t.Fatalf("switcher resolved %d times: the lane built the key the customer had taken over", got)
	}
	s := l1718Stats()
	if s.CallPromoted != 1 || s.UnitsPromoted != 1 || s.CallJoinedClaim != n-1 {
		t.Fatalf("promoted calls=%d promoted units=%d joined=%d", s.CallPromoted, s.UnitsPromoted, s.CallJoinedClaim)
	}
	l1718NoLandingFlights(t, env)
}

// ── C4 ───────────────────────────────────────────────────────────────────────

func TestL1718_KeyParity_APaginatedLandingWidget(t *testing.T) {
	env, g := l1718Setup(t)
	_ = g
	base := l1718Unit(t, env, "pb1")
	pages := liveObj(base) // it reads its page: that is in its key (#1334)
	pages.Object["spec"] = map[string]any{"widgetDataTemplate": []any{map[string]any{"forPath": "page", "expression": "${ .slice.page }"}}}
	paged := liveEntry(pages, base.GVR, prewarmPagination{PerPage: 5, Page: 2})

	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	claims := newLaneClaims(time.Now())
	t.Cleanup(claims.releaseAll)
	if err := claims.claim(context.Background(), env.deps, id, []navWidgetEntry{paged}); err != nil {
		t.Fatal(err)
	}
	ctx := l1718Ctx()
	// the customer's own derivation for /call?perPage=5&page=2
	customerKey, handle, _ := dispatchCacheLookupKey(ctx, "widgets", paged.GVR.Group, paged.GVR.Version, paged.GVR.Resource,
		paged.Namespace, paged.Name, 5, 2, effectiveKeyExtras(ctx, liveObj(paged).Object, nil))
	if !buildInFlight(customerKey) {
		t.Fatal("the claimed key is not the key the customer's paginated /call mints")
	}
	unpaged, _ := l1646Key(t, ctx, base)
	if buildInFlight(unpaged) {
		t.Fatal("an unpaginated /call must not find the paginated unit's claim")
	}
	// the unit's own Put stores under the claimed key
	t.Cleanup(setWidgetsResolveForTest(func(context.Context, widgets.ResolveOptions) (*widgets.Widget, error) {
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	if err := laneBuildUnit(withLaneClaims(context.Background(), claims), env.deps,
		reseedRequest{identity: mustTarget(t, id, paged), isWidget: true, widget: paged}); err != nil {
		t.Fatal(err)
	}
	if _, ok := handle.GetNoTouch(customerKey); !ok {
		t.Fatal("the unit stored its cell under a key other than the claimed one")
	}
	// and the real handler: a paginated /call is served from that cell (a hit, one resolve in all)
	rec := l1718Serve(env, ctx, paged, "perPage=5&page=2")
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	if n := l1718Stats().CallNoClaim; n != 1 {
		t.Fatalf("the paginated /call should have found no claim (it was built): no_claim=%d", n)
	}
}

// ── C5 ───────────────────────────────────────────────────────────────────────

func TestL1718_TheCountersMoveAsSpecified(t *testing.T) {
	env, g := l1718Setup(t)
	l1849OneUnitAtATime(env)
	// rejected: not ready, and duplicate
	ready := env.lane.ready
	env.lane.ready = func() bool { return false }
	env.lane.onFirstLogin(cache.LearnedIdentity{Username: "x"})
	env.lane.ready = ready
	if s := l1718Stats(); s.RejectedNotReady != 1 {
		t.Fatalf("rejected_not_ready=%d", s.RejectedNotReady)
	}
	hold := g.hold("chip")
	l1646Login(t, env, "newbie")
	g.waitEntered(t, "chip")
	id, _ := learnedIdentityFor(t, env)
	env.lane.onFirstLogin(id)
	if s := l1718Stats(); s.RejectedDuplicate != 1 {
		t.Fatalf("rejected_duplicate=%d", s.RejectedDuplicate)
	}
	switcher := l1718Unit(t, env, "switcher")
	l1718WaitClaim(t, l1718KeyOf(t, switcher))
	l1718Recv(t, "promoting /call", l1718Async(env, l1718Ctx(), switcher))
	close(hold)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	s := l1718Stats()
	if s.UnitsClaimed == 0 || s.UnitsPromoted != 1 || s.UnitsBuilt == 0 {
		t.Fatalf("claimed=%d built=%d promoted=%d", s.UnitsClaimed, s.UnitsBuilt, s.UnitsPromoted)
	}
	if got, want := s.UnitsBuilt+s.UnitsPromoted+s.UnitsReleasedBuilt, s.UnitsClaimed; got != want {
		t.Fatalf("every claim is settled exactly once: built+promoted+released=%d, claimed=%d", got, want)
	}
	if s.CallPromoted != 1 {
		t.Fatalf("call_promoted=%d", s.CallPromoted)
	}
	if n := laneSecretToFirstUnit.snapshot()["count"]; n != uint64(1) {
		t.Fatalf("secret_to_first_unit observations=%v", n)
	}
	// no units: a job whose landing set the class may not build
	prevReq := laneRequestsFn
	laneRequestsFn = func(cache.LearnedIdentity, []navWidgetEntry) []reseedRequest { return nil }
	t.Cleanup(func() { laneRequestsFn = prevReq })
	before := laneHandedBack.Load()
	env.lane.run(&laneJob{id: id, key: id.Key(), enqueued: time.Now()})
	if l1718Stats().LandingEmpty != 1 || laneHandedBack.Load() != before+1 {
		t.Fatalf("landing_empty=%d handed_back +%d", l1718Stats().LandingEmpty, laneHandedBack.Load()-before)
	}
}

// ── C6 ───────────────────────────────────────────────────────────────────────

func TestL1718_APromotedClaimEndsWithItsRequest_EvenOnAHit_NoLaterWaiterHangs(t *testing.T) {
	env, g := l1718Setup(t)
	l1849OneUnitAtATime(env)
	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	switcher := l1718Unit(t, env, "switcher")
	key := l1718KeyOf(t, switcher)
	// another class already stored the shared cell: the claim will sit on a live cell
	if err := laneBuildFn(context.Background(), env.deps, reseedRequest{identity: mustTarget(t, id, switcher), isWidget: true, widget: switcher}); err != nil {
		t.Fatal(err)
	}
	if _, h := l1646Key(t, l1718Ctx(), switcher); h == nil {
		t.Fatal("PRECONDITION")
	} else if _, ok := h.GetNoTouch(key); !ok {
		t.Fatal("PRECONDITION: the cell is live")
	}
	hold := g.hold("chip")
	go env.lane.run(&laneJob{id: id, key: id.Key(), enqueued: time.Now()})
	g.waitEntered(t, "chip")
	f := l1718WaitClaim(t, key)
	// the first /call takes the claim over and then HITS: it never reaches the build step
	l1718Recv(t, "promoting hit", l1718Async(env, l1718Ctx(), switcher))
	if f.state.Load() != flightPromoted {
		t.Fatalf("PRECONDITION: the claim should have been promoted, state=%d", f.state.Load())
	}
	if buildInFlight(key) {
		t.Fatal("a promoted claim outlived the request that took it over")
	}
	// a second /call must not wait on it
	l1718Recv(t, "later /call", l1718Async(env, l1718Ctx(), switcher))
	close(hold)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if got := env.resolvesOf("switcher"); got != 1 {
		t.Fatalf("switcher resolved %d times: the live cell must be served, not rebuilt", got)
	}
}

// ── C7 ───────────────────────────────────────────────────────────────────────

func TestL1718_AUnitParkedOnTheAdmissionGate_IsPromotable_AndSkipsWhenItGetsThrough(t *testing.T) {
	env, g := l1718Setup(t)
	// A ceiling so small that a second unit cannot be admitted beside a first: the
	// lane's first unit parks on the REAL seed gate behind the holder below.
	resetSeedBoundForTest() // the uncalibrated estimate: one unit weighs the whole ceiling
	t.Cleanup(resetSeedBoundForTest)
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 20 }, func() int64 { return 0 })
	t.Cleanup(restore)
	holderRelease, err := enterSeedUnit(context.Background(), "test-holder")
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			holderRelease()
		}
	}
	t.Cleanup(release)

	frame := l1718Unit(t, env, "ishell")
	key := l1718KeyOf(t, frame)
	l1646Login(t, env, "newbie")
	f := l1718WaitClaim(t, key)
	// the lane parks on the gate with the frame's claim UNSTARTED
	l1646WaitFor(t, "the lane to park on the gate", func() bool { return l1718GateWaiters() > 0 })
	if f.state.Load() != flightClaimed {
		t.Fatalf("a unit parked on the gate must hold an UNSTARTED claim, state=%d", f.state.Load())
	}
	l1718Recv(t, "promoting /call", l1718Async(env, l1718Ctx(), frame)) // not behind the gate
	release()
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	_ = g
	if got := env.resolvesOf("ishell"); got != 1 {
		t.Fatalf("the frame was resolved %d times: the parked lane built what the customer had taken over", got)
	}
}

func l1718GateWaiters() int {
	b := seedBound()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.waiting
}

func l1718IdentityByKey(key string) (cache.LearnedIdentity, bool) {
	for _, id := range cache.LearnedIdentitiesSnapshot() {
		if id.Key() == key {
			return id, true
		}
	}
	return cache.LearnedIdentity{}, false
}

func learnedIdentityFor(t *testing.T, env *l1646Env) (cache.LearnedIdentity, bool) {
	t.Helper()
	key := cache.LearnedClassKey("newbie", []string{l262Group})
	l1646WaitFor(t, "the class to register", func() bool { _, ok := l1718IdentityByKey(key); return ok })
	return l1718IdentityByKey(key)
}

func mustTarget(t *testing.T, id cache.LearnedIdentity, e navWidgetEntry) seedTarget {
	t.Helper()
	tg, ok := laneTargetFor(id, e.GVR)
	if !ok {
		t.Fatal("PRECONDITION: the class has a target for the unit")
	}
	return tg
}
