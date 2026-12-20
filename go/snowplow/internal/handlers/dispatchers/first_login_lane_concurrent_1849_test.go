package dispatchers

// first_login_lane_concurrent_1849_test.go — #1849: a lane job builds its
// class's landing units concurrently, up to the lane's width (the existing
// bound, now counted in units lane-wide), and #1718's claims hold unchanged.
//
//	U1  every landing unit of one class is in flight at once (width >= units):
//	    the shell's beside the Nav, the home page's once the Nav is known
//	U2  the width bounds the units in flight, and is reached (1 and 3)
//	U3  the slots are the lane's, shared by every job, and a waiter leaves on ctx
//	U4  under concurrency a /call joins a started unit and takes over a unit
//	    still waiting for a slot: one builder per key, every claim settled once
//	U5  a lane cut with several units in flight releases every claim, slot and
//	    waiter
//	U6  a unit's panic, among units still in flight, is re-raised on the job
//	    only after every unit ended; no claim, flight or slot is left
//
// U1, U2 (width 3), U4, U5 and U6 fail on a lane that builds a class's units one
// after another.

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// l1849OneUnitAtATime pins the lane's width at one: a unit behind a held one
// waits for the slot with its claim unstarted (the arms whose premise is a lane
// parked behind an EARLIER unit).
func l1849OneUnitAtATime(env *l1646Env) { env.lane.widthF = func() int { return 1 } }

// l1849ParkUnitBuild parks the lane's build of the named unit before it starts
// (its claim unstarted): it signals in, then waits for release (nil: only the
// lane's ctx).
func l1849ParkUnitBuild(t *testing.T, name string, in chan<- struct{}, release <-chan struct{}) {
	t.Helper()
	prev := laneBuildFn
	var once sync.Once
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
		if req.isWidget && req.widget.Name == name {
			once.Do(func() { in <- struct{}{} })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return prev(ctx, d, req)
	}
	t.Cleanup(func() { laneBuildFn = prev })
}

func l1849Names(env *l1646Env, skip ...string) []string {
	var out []string
	for _, e := range env.landing {
		keep := true
		for _, s := range skip {
			if e.Name == s {
				keep = false
			}
		}
		if keep {
			out = append(out, e.Name)
		}
	}
	return out
}

func l1849LaneSlots(env *l1646Env) int {
	env.lane.mu.Lock()
	defer env.lane.mu.Unlock()
	return env.lane.unitsInFlight
}

func l1849LaneIdle(t *testing.T, env *l1646Env) {
	t.Helper()
	l1646WaitFor(t, "the lane to go idle", func() bool {
		env.lane.mu.Lock()
		defer env.lane.mu.Unlock()
		return env.lane.workers == 0 && env.lane.unitsInFlight == 0
	})
}

// ── U1 ───────────────────────────────────────────────────────────────────────

func TestL1849_U1_EveryLandingUnitOfAClass_IsInFlightAtOnce(t *testing.T) {
	env, g := l1718Setup(t)
	n := len(env.landing)
	env.lane.widthF = func() int { return n } // the width admits the whole landing set
	held := l1849Names(env, "nav")            // the Nav resolves: the home page is known
	gates := map[string]chan struct{}{}
	for _, name := range held {
		gates[name] = g.hold(name)
	}
	l1646Login(t, env, "newbie")

	l1646WaitFor(t, "every held landing unit (shell AND home page) to be resolving at once", func() bool {
		for _, name := range held {
			if env.resolvesOf(name) != 1 {
				return false
			}
		}
		return true
	})
	if got := l1849LaneSlots(env); got != len(held) {
		t.Fatalf("lane slots held=%d, want %d (one per unit in flight)", got, len(held))
	}
	if laneCompleted.Load() != 0 {
		t.Fatal("PRECONDITION: nothing is released yet")
	}
	for _, ch := range gates {
		close(ch)
	}
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	for _, e := range env.landing {
		if got := env.resolvesOf(e.Name); got != 1 {
			t.Fatalf("%s resolved %d times, want once", e.Name, got)
		}
	}
	s := l1718Stats()
	if s.UnitsBuilt != s.UnitsClaimed || s.UnitsPromoted != 0 || s.UnitsReleasedBuilt != 0 {
		t.Fatalf("claimed=%d built=%d promoted=%d released=%d", s.UnitsClaimed, s.UnitsBuilt, s.UnitsPromoted, s.UnitsReleasedBuilt)
	}
	l1718NoLandingFlights(t, env)
	l1849LaneIdle(t, env)
}

// ── U2 ───────────────────────────────────────────────────────────────────────

func TestL1849_U2_TheWidthBoundsTheUnitsInFlight_AndIsReached(t *testing.T) {
	for _, width := range []int{1, 3} {
		t.Run("width_"+itoaLine(width), func(t *testing.T) {
			env, _ := l1718Setup(t)
			env.lane.widthF = func() int { return width }
			var inflight, peak, calls atomic.Int64
			release := make(chan struct{})
			prev := laneBuildFn
			laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
				calls.Add(1)
				cur := inflight.Add(1)
				for {
					p := peak.Load()
					if cur <= p || peak.CompareAndSwap(p, cur) {
						break
					}
				}
				defer inflight.Add(-1)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				return prev(ctx, d, req)
			}
			t.Cleanup(func() { laneBuildFn = prev })
			l1646Login(t, env, "newbie")
			l1646WaitFor(t, "the width to be filled", func() bool { return inflight.Load() >= int64(width) })
			close(release)
			l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
			if p := peak.Load(); p != int64(width) {
				t.Fatalf("peak units in flight=%d, want exactly the width %d", p, width)
			}
			// One build per unit per job: the landing-set derivation's Nav joins the
			// Nav's run, it is not built a second time.
			if got := calls.Load(); got != int64(len(env.landing)) {
				t.Fatalf("builds=%d, want one per landing unit (%d)", got, len(env.landing))
			}
			l1849LaneIdle(t, env)
		})
	}
}

// ── U3 ───────────────────────────────────────────────────────────────────────

func TestL1849_U3_TheSlotsAreTheLanes_SharedByEveryJob_AWaiterLeavesOnItsCtx(t *testing.T) {
	l := &firstLoginLane{widthF: func() int { return 2 }}
	a, b := newLaneUnitSet(l, rePrewarmDeps{}), newLaneUnitSet(l, rePrewarmDeps{})
	if a.lane != b.lane {
		t.Fatal("PRECONDITION: two jobs of one lane")
	}
	ctx := context.Background()
	if err := a.lane.acquireUnit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.lane.acquireUnit(ctx); err != nil {
		t.Fatal(err)
	}
	// a third unit, from either job, waits: the width is lane-wide
	got := make(chan error, 1)
	go func() { got <- a.lane.acquireUnit(ctx) }()
	cctx, cancel := context.WithCancel(ctx)
	left := make(chan error, 1)
	go func() { left <- b.lane.acquireUnit(cctx) }()
	select {
	case err := <-got:
		t.Fatalf("a third unit got a slot beside two (err=%v)", err)
	case err := <-left:
		t.Fatalf("a third unit got a slot beside two (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	if err := <-left; err == nil {
		t.Fatal("a waiter whose ctx ended must leave without a slot")
	}
	l.releaseUnit()
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	n := l.unitsInFlight
	l.mu.Unlock()
	if n != 2 {
		t.Fatalf("slots held=%d, want 2", n)
	}
	l.releaseUnit()
	l.releaseUnit()
}

// ── U4 ───────────────────────────────────────────────────────────────────────

func TestL1849_U4_UnderConcurrency_ACallJoinsAStartedUnit_TakesOverAWaitingOne(t *testing.T) {
	env, g := l1718Setup(t)
	env.lane.widthF = func() int { return 2 }
	// The Nav runs first and resolves; then ishell and sider fill both slots and
	// are held; ctx, chip, switcher wait for a slot with their claims unstarted.
	ishell, sider := g.hold("ishell"), g.hold("sider")
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "two units of one class resolving at once", func() bool {
		return env.resolvesOf("ishell") == 1 && env.resolvesOf("sider") == 1
	})
	chip := l1718Unit(t, env, "chip")
	l1718WaitClaim(t, l1718KeyOf(t, chip))

	// a /call for a unit still waiting for a slot takes it over, at once
	l1718Recv(t, "promoting /call", l1718Async(env, l1718Ctx(), chip))
	// a /call for a started unit joins it and does not resolve
	joined := l1718Async(env, l1718Ctx(), l1718Unit(t, env, "sider"))
	l1646WaitFor(t, "the /call to join the started unit", func() bool { return buildJoinWaiting.Load() == 1 })
	if got := env.resolvesOf("sider"); got != 1 {
		t.Fatalf("the joiner resolved a started unit: resolves(sider)=%d", got)
	}
	close(sider)
	l1718Recv(t, "joined /call", joined)
	close(ishell)
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })

	l1718AtMostOnce(t, env)
	if got := env.resolvesOf("chip"); got != 1 {
		t.Fatalf("chip resolved %d times: the lane built the key the customer had taken over", got)
	}
	s := l1718Stats()
	if s.CallPromoted != 1 || s.CallJoinedClaim != 1 || s.UnitsPromoted != 1 {
		t.Fatalf("call promoted=%d joined=%d, units promoted=%d; want 1/1/1", s.CallPromoted, s.CallJoinedClaim, s.UnitsPromoted)
	}
	if got, want := s.UnitsBuilt+s.UnitsPromoted+s.UnitsReleasedBuilt, s.UnitsClaimed; got != want {
		t.Fatalf("every claim is settled exactly once: built+promoted+released=%d, claimed=%d", got, want)
	}
	l1718NoLandingFlights(t, env)
	l1849LaneIdle(t, env)
}

// ── U5 ───────────────────────────────────────────────────────────────────────

func TestL1849_U5_ACutLaneWithSeveralUnitsInFlight_ReleasesEveryClaimSlotAndWaiter(t *testing.T) {
	env, g := l1718Setup(t)
	env.lane.widthF = func() int { return 3 }
	handed := make(chan struct{}, 1)
	prevHB := laneHandBackFn
	laneHandBackFn = func(k string) { prevHB(k); handed <- struct{}{} }
	t.Cleanup(func() { laneHandBackFn = prevHB })
	gates := map[string]chan struct{}{}
	for _, name := range []string{"ishell", "sider", "ctx"} {
		gates[name] = g.hold(name)
	}
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "three units in flight", func() bool {
		return env.resolvesOf("ishell") == 1 && env.resolvesOf("sider") == 1 && env.resolvesOf("ctx") == 1
	})
	// chip waits for a slot; a /call joins sider, which is in flight
	done := l1718Async(env, l1718Ctx(), l1718Unit(t, env, "sider"))
	l1646WaitFor(t, "the /call to join", func() bool { return buildJoinWaiting.Load() == 1 })

	env.cancel() // the lane is killed with three units in flight and three waiting
	select {
	case <-handed:
	case <-time.After(15 * time.Second):
		t.Fatal("the cut class was not handed back")
	}
	l1646WaitFor(t, "the kill to release the waiter", func() bool { return buildJoinWaiting.Load() == 0 })
	if buildJoinCancelled.Load() != 0 {
		t.Fatal("the waiter left through its own ctx, not through the release")
	}
	for _, ch := range gates {
		close(ch)
	}
	l1718Recv(t, "released waiter", done)
	l1849LaneIdle(t, env)
	l1718NoLandingFlights(t, env)
	l1718Recv(t, "later /call", l1718Async(env, l1718Ctx(), l1718Unit(t, env, "chip")))
}

// ── U6 ───────────────────────────────────────────────────────────────────────

func TestL1849_U6_APanickingUnit_IsReRaisedOnTheJob_AfterEveryUnitEnded(t *testing.T) {
	env, g := l1718Setup(t)
	env.lane.widthF = func() int { return len(env.landing) }
	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	ishell := g.hold("ishell") // a unit still in flight when chip panics
	var panicked atomic.Bool
	prev := laneBuildFn
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
		if req.isWidget && req.widget.Name == "chip" {
			panicked.Store(true)
			panic("unit panicked")
		}
		return prev(ctx, d, req)
	}
	t.Cleanup(func() { laneBuildFn = prev })

	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		env.lane.run(&laneJob{id: id, key: id.Key(), enqueued: time.Now()})
	}()
	g.waitEntered(t, "ishell")
	l1646WaitFor(t, "chip to panic", panicked.Load)
	select {
	case v := <-done:
		t.Fatalf("the job ended (%v) while a unit was still in flight", v)
	default:
	}
	close(ishell)
	select {
	case v := <-done:
		if v != "unit panicked" {
			t.Fatalf("the job re-raised %v, want the unit's panic", v)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the job never ended")
	}
	l1718NoLandingFlights(t, env)
	if got := l1849LaneSlots(env); got != 0 {
		t.Fatalf("slots left held: %d", got)
	}
}
