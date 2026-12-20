package dispatchers

// first_login_lane_concurrent_1849_test.go — #1849: a lane job builds its
// class's landing units concurrently, up to the lane's width (the existing
// bound, now counted in units lane-wide), and #1718's claims hold unchanged.
//
//	U1  every landing unit of one class is in flight at once (width >= units):
//	    the shell's beside the Nav, the home page's once the Nav is known
//	U2  the width bounds the units in flight, and is reached (1 and 3)
//	U3  the width is lane-wide across jobs; slots are first come, first served;
//	    a waiter leaves on ctx
//	U4  under concurrency a /call joins a started unit and takes over a unit
//	    still waiting for a slot: one builder per key, every claim settled once
//	U5  a lane cut with several units in flight releases every claim, slot and
//	    waiter
//	U6  a unit's panic, among units still in flight, is re-raised on the job
//	    only after every unit ended, and no further unit is dispatched; no
//	    claim, flight or slot is left
//	U7  a newer class's Nav is granted after exactly the older waiters queued
//	    ahead of it, one slot freed at a time (no starvation, no barging)
//	U8  every resolve the lane starts holds a slot: the Nav's fallback direct
//	    resolve included, the resolves in flight never exceed the width
//	U9  the Nav is the first unit built, every time (registered before the
//	    derivation can ask for it)
//	U10 a RESTAction child (#1850) listed twice in one job is built once
//
// U1, U2 (width 3), U4, U5 and U6 fail on a lane that builds a class's units one
// after another; U7 on wake-all slots; U8 on an unslotted fallback resolve.

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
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

func TestL1849_U3_TheSlotsAreLaneWide_AcrossJobs_FirstComeFirstServed_AWaiterLeavesOnItsCtx(t *testing.T) {
	// The hand-off itself: a freed slot goes to the waiting caller INSIDE the
	// release, so when releaseUnit returns the slot is already the waiter's
	// (the slots in flight are back at the width, nobody is queued) and no
	// caller arriving next can take it. A wake-all release leaves the slot free
	// until the woken waiter runs, which any caller can take first.
	t.Run("a_freed_slot_is_handed_over_inside_the_release", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			l := &firstLoginLane{widthF: func() int { return 1 }}
			ctx := context.Background()
			if err := l.acquireUnit(ctx); err != nil {
				t.Fatal(err)
			}
			got := make(chan error, 1)
			go func() { got <- l.acquireUnit(ctx) }()
			l1646WaitFor(t, "the waiter to queue", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.unitWaiters) == 1 })
			l.releaseUnit()
			l.mu.Lock()
			inFlight, waiting := l.unitsInFlight, len(l.unitWaiters)
			l.mu.Unlock()
			if err := <-got; err != nil {
				t.Fatal(err)
			}
			l.releaseUnit()
			if inFlight != 1 || waiting != 0 {
				t.Fatalf("iteration %d: right after the release, slots held=%d and waiters=%d, want 1 and 0: the freed slot was not handed to the waiter", i, inFlight, waiting)
			}
		}
	})
	const width = 2
	l := &firstLoginLane{widthF: func() int { return width }}
	var inflight, peak atomic.Int64
	release := make(chan struct{}, 8) // one token ends one build
	var mu sync.Mutex
	var started []string
	has := func(n string) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, x := range started {
			if x == n {
				return true
			}
		}
		return false
	}
	prev := laneBuildFn
	laneBuildFn = func(ctx context.Context, _ rePrewarmDeps, req reseedRequest) error {
		mu.Lock()
		started = append(started, req.widget.Name)
		mu.Unlock()
		cur := inflight.Add(1)
		for p := peak.Load(); cur > p && !peak.CompareAndSwap(p, cur); p = peak.Load() {
		}
		defer inflight.Add(-1)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	t.Cleanup(func() { laneBuildFn = prev })
	units := func(job string, n int) []reseedRequest {
		var out []reseedRequest
		for i := 0; i < n; i++ {
			out = append(out, reseedRequest{isWidget: true, widget: navWidgetEntry{Name: job + itoaLine(i)}})
		}
		return out
	}
	ctx := context.Background()
	a, b := newLaneUnitSet(ctx, l, rePrewarmDeps{}), newLaneUnitSet(ctx, l, rePrewarmDeps{})
	aStarted := a.startAsync(ctx, units("a", 3)) // a0, a1 take both slots; a2 waits
	l1646WaitFor(t, "job a to fill the width", func() bool { return inflight.Load() == width })
	l1646WaitFor(t, "job a's third unit to queue", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.unitWaiters) == 1 })
	bStarted := b.startAsync(ctx, units("b", 3)) // b0 queues behind a2
	l1646WaitFor(t, "job b's first unit to queue", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.unitWaiters) == 2 })
	// a waiter whose ctx ends leaves the queue without a slot, and holds no place
	cctx, cancel := context.WithCancel(ctx)
	left := make(chan error, 1)
	go func() { left <- l.acquireUnit(cctx) }()
	l1646WaitFor(t, "the third waiter to queue", func() bool { l.mu.Lock(); defer l.mu.Unlock(); return len(l.unitWaiters) == 3 })
	cancel()
	if err := <-left; err == nil {
		t.Fatal("a waiter whose ctx ended must leave without a slot")
	}
	// first come, first served: one build ends, its slot goes to a2 (queued
	// first), not to b0; the width stays full, so b0 has not started
	release <- struct{}{}
	l1646WaitFor(t, "a2 to get the freed slot", func() bool { return has("a2") })
	if has("b0") {
		t.Fatal("b0 started beside a2: the freed slot did not go to the oldest waiter alone")
	}
	for i := 0; i < 5; i++ {
		release <- struct{}{}
	}
	<-aStarted
	<-bStarted
	a.wait()
	b.wait()
	if p := peak.Load(); p != width {
		t.Fatalf("peak units in flight across two jobs=%d, want the lane's width %d", p, width)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unitsInFlight != 0 || len(l.unitWaiters) != 0 {
		t.Fatalf("slots held=%d waiters=%d after both jobs ended", l.unitsInFlight, len(l.unitWaiters))
	}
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

func TestL1849_U6b_AfterAUnitPanics_NoFurtherUnitIsDispatched(t *testing.T) {
	env, g := l1718Setup(t)
	env.lane.widthF = func() int { return 2 }
	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	ishell := g.hold("ishell") // holds one slot while the other cycles: nav, sider, ctx, chip
	var mu sync.Mutex
	builds := map[string]int{}
	prev := laneBuildFn
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
		mu.Lock()
		builds[req.widget.Name]++
		mu.Unlock()
		if req.widget.Name == "chip" {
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
	l1646WaitFor(t, "chip to panic", func() bool { mu.Lock(); defer mu.Unlock(); return builds["chip"] == 1 })
	close(ishell)
	select {
	case v := <-done:
		if v != "unit panicked" {
			t.Fatalf("the job re-raised %v, want the unit's panic", v)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the job never ended")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, n := range []string{"switcher", "pb", "pb1", "pb2"} {
		if builds[n] != 0 {
			t.Fatalf("%s was dispatched after a unit panicked: builds=%v", n, builds)
		}
	}
	l1718NoLandingFlights(t, env)
	if got := l1849LaneSlots(env); got != 0 {
		t.Fatalf("slots left held: %d", got)
	}
}

// ── U7 ───────────────────────────────────────────────────────────────────────

// Built on the #1854 review's probe: K older jobs keep every slot busy with long
// landing sets (jittered unit times); a newer job then dispatches its Nav, and
// the arm checks the ORDER in which the slots freed afterwards are granted:
// first come, first served gives them to the K older waiters queued ahead of
// the Nav, one each, and then to the Nav. Exactly K older units start while the
// Nav is queued: no more (an older unit barged ahead of it) and no fewer (the
// Nav was served before a waiter queued ahead of it).
//
// The count is structural, read under the lane's lock at points where nothing
// moves: every build in flight is held at its end, so no slot is released
// unless the arm lets one build go. With the builds held, the queue is the K
// older waiters; the Nav then queues, its waiter is the one new entry, and the
// started-units counter is read. The arm then lets ONE held build go at a time:
// each frees one slot while K+1 or more callers wait, and the arm waits until
// that slot is taken again and its unit has started and is held (or the Nav was
// granted) before letting the next one go. A wake-all release, a random grant or
// a barging caller each give some slot to the wrong waiter.
func TestL1849_U7_ANewerClassesNav_IsGrantedAfterExactlyTheOlderWaitersQueuedAheadOfIt(t *testing.T) {
	const (
		width  = 4
		older  = 3
		units  = 200
		trials = 15
		d      = 4 * time.Millisecond
	)
	type hold struct {
		on     atomic.Bool
		parked atomic.Int64
		one    chan struct{} // lets one held build go
		all    chan struct{} // lets every held build go
	}
	var cur atomic.Pointer[hold]
	var startedSeq atomic.Int64
	prev := laneBuildFn
	t.Cleanup(func() { laneBuildFn = prev })
	laneBuildFn = func(ctx context.Context, _ rePrewarmDeps, req reseedRequest) error {
		n := startedSeq.Add(1)
		if req.widget.Name == "new-nav" {
			return nil
		}
		jitter := d/2 + time.Duration(int(n*7919)%1000)*d/1000
		select {
		case <-time.After(jitter):
		case <-ctx.Done():
			return nil
		}
		if h := cur.Load(); h.on.Load() {
			h.parked.Add(1)
			select {
			case <-h.one:
			case <-h.all:
			case <-ctx.Done():
			}
			h.parked.Add(-1)
		}
		return nil
	}
	settled := func(l *firstLoginLane, h *hold) bool { // every slot held by a started, held build
		return h.parked.Load() == width && l.unitsInFlight == width
	}
	for tr := 0; tr < trials; tr++ {
		h := &hold{one: make(chan struct{}), all: make(chan struct{})}
		cur.Store(h)
		l := &firstLoginLane{widthF: func() int { return width }}
		ctx, cancel := context.WithCancel(context.Background())
		var jobs []*laneUnitSet
		for k := 0; k < older; k++ {
			s := newLaneUnitSet(ctx, l, rePrewarmDeps{})
			var reqs []reseedRequest
			for i := 0; i < units; i++ {
				reqs = append(reqs, reseedRequest{isWidget: true, widget: navWidgetEntry{Name: "old" + itoaLine(k) + "-" + itoaLine(i)}})
			}
			s.startAsync(ctx, reqs)
			jobs = append(jobs, s)
		}
		l1646WaitFor(t, "the older jobs to fill the lane", func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return l.unitsInFlight == width && len(l.unitWaiters) == older
		})
		// Hold every build in flight at its end: no slot is released.
		h.on.Store(true)
		var ahead map[*laneSlotWaiter]bool
		l1646WaitFor(t, "every slot holder to be held, the older waiters queued", func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			if !settled(l, h) || len(l.unitWaiters) != older {
				return false
			}
			ahead = map[*laneSlotWaiter]bool{}
			for _, w := range l.unitWaiters {
				ahead[w] = true
			}
			return true
		})
		newer := newLaneUnitSet(ctx, l, rePrewarmDeps{})
		newer.startAsync(ctx, []reseedRequest{{isWidget: true, widget: navWidgetEntry{Name: "new-nav"}}})
		var nav *laneSlotWaiter
		var before int64
		l1646WaitFor(t, "the newer Nav to queue", func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			for _, w := range l.unitWaiters {
				if !ahead[w] {
					nav, before = w, startedSeq.Load()
					return true
				}
			}
			return false
		})
		// Free one slot at a time until the Nav is granted. Each held build let
		// go releases exactly one slot, so each step starts exactly one unit:
		// an older one (counted), or the Nav (the end).
		startedAhead := int64(0)
		for steps, granted := int64(1), false; !granted; steps++ {
			h.one <- struct{}{}
			l1646WaitFor(t, "the freed slot to be taken (an older unit started, or the Nav granted)", func() bool {
				l.mu.Lock()
				defer l.mu.Unlock()
				if nav.granted {
					granted = true
					return true
				}
				if startedSeq.Load()-before == steps {
					startedAhead = steps
					return true
				}
				return false
			})
		}
		h.on.Store(false)
		close(h.all)
		cancel()
		newer.drain()
		for _, s := range jobs {
			s.drain()
		}
		if startedAhead != older {
			t.Fatalf("trial %d: %d older units started while the newer Nav was queued, want exactly %d (the older waiters queued ahead of it): the slots are not granted first come, first served", tr, startedAhead, older)
		}
	}
}

// ── U8 ───────────────────────────────────────────────────────────────────────

func TestL1849_U8_EveryResolveTheLaneStartsHoldsASlot_TheFallbackNavResolveIncluded(t *testing.T) {
	env, g := l1718Setup(t)
	const width = 2
	env.lane.widthF = func() int { return width }
	var inflight, peak atomic.Int64
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		cur := inflight.Add(1)
		for p := peak.Load(); cur > p && !peak.CompareAndSwap(p, cur); p = peak.Load() {
		}
		defer inflight.Add(-1)
		return g.stub(ctx, o)
	}))
	// The fallback is a real resolve here (the harness stubs it with a canned Menu).
	prevMenu := laneResolveMenuFn
	laneResolveMenuFn = func(ctx context.Context, _ rePrewarmDeps, _ cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
		// resolve only once ishell and sider are resolving: an unslotted fallback
		// then overlaps both
		for env.resolvesOf("ishell") == 0 || env.resolvesOf("sider") == 0 {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			time.Sleep(time.Millisecond)
		}
		res, err := widgetsResolveFn(ctx, widgets.ResolveOptions{In: liveObj(u)})
		if err != nil {
			return nil, err
		}
		return res.Object, nil
	}
	t.Cleanup(func() { laneResolveMenuFn = prevMenu })
	// The Nav's unit build fails once, so the derivation falls back to a direct
	// resolve of the Nav, while ishell and sider hold both slots.
	g.mu.Lock()
	g.failOne["nav"] = true
	g.mu.Unlock()
	ishell, sider := g.hold("ishell"), g.hold("sider")
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "ishell and sider to hold both slots", func() bool {
		return env.resolvesOf("ishell") == 1 && env.resolvesOf("sider") == 1
	})
	// Either the fallback resolved beside them (no slot), or it queued for one.
	l1646WaitFor(t, "the fallback resolve to run or to queue for a slot", func() bool {
		env.lane.mu.Lock()
		waiters := len(env.lane.unitWaiters)
		env.lane.mu.Unlock()
		return env.resolvesOf("nav") == 2 || waiters >= 2
	})
	close(ishell)
	close(sider)
	l1646WaitFor(t, "the lane to end", func() bool { return laneHandedBack.Load()+laneCompleted.Load() == 1 })
	if got := env.resolvesOf("nav"); got != 2 {
		t.Fatalf("PRECONDITION: the Nav resolved %d times, want its failed build and the fallback", got)
	}
	if p := peak.Load(); p > width {
		t.Fatalf("%d resolves ran at once, the lane's width is %d: a resolve the lane started held no slot", p, width)
	}
	l1849LaneIdle(t, env)
}

// ── U9 ───────────────────────────────────────────────────────────────────────

func TestL1849_U9_TheNavIsTheFirstUnitBuilt_EveryTime(t *testing.T) {
	// The contract the order rests on: once the shell's dispatch is started,
	// its units are registered, so the derivation's ask for the Nav JOINS the
	// dispatcher's run (and waits behind it), never owns a second one that could
	// queue for a slot after the dispatcher's next unit.
	t.Run("registered_before_the_dispatch_returns", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			l := &firstLoginLane{widthF: func() int { return 1 }}
			ctx, cancel := context.WithCancel(context.Background())
			if err := l.acquireUnit(ctx); err != nil { // the only slot is taken: the dispatcher waits
				t.Fatal(err)
			}
			s := newLaneUnitSet(ctx, l, rePrewarmDeps{})
			nav := reseedRequest{isWidget: true, widget: navWidgetEntry{Name: "nav"}}
			s.startAsync(ctx, []reseedRequest{nav, {isWidget: true, widget: navWidgetEntry{Name: "ishell"}}})
			r, owner := s.register(nav)
			if owner {
				s.unbuilt(r, context.Canceled) // end the run the test now owns
			}
			cancel()
			l.releaseUnit()
			s.drain()
			if owner {
				t.Fatalf("iteration %d: the Nav was not registered when the shell's dispatch returned: the derivation would build it on its own", i)
			}
		}
	})
	for i := 0; i < 20; i++ {
		t.Run("iteration_"+itoaLine(i), func(t *testing.T) {
			env, _ := l1718Setup(t)
			l1849OneUnitAtATime(env)
			var mu sync.Mutex
			var order []string
			prev := laneBuildFn
			laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
				mu.Lock()
				order = append(order, req.widget.Name)
				mu.Unlock()
				return prev(ctx, d, req)
			}
			t.Cleanup(func() { laneBuildFn = prev })
			l1646Login(t, env, "newbie")
			l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
			mu.Lock()
			defer mu.Unlock()
			if order[0] != "nav" {
				t.Fatalf("the first unit built was %q, want the Nav: %v", order[0], order)
			}
		})
	}
}

// ── U10 ──────────────────────────────────────────────────────────────────────

// A RESTAction child (#1850) is a unit like a widget: listed twice in one job
// (the shell's dispatch and the landing set's) it is built once; at another
// pagination it is another unit.
func TestL1849_U10_ARESTActionChildListedTwiceInAJob_IsBuiltOnce(t *testing.T) {
	l := &firstLoginLane{widthF: func() int { return 2 }}
	var mu sync.Mutex
	builds := map[string]int{}
	prev := laneBuildFn
	laneBuildFn = func(_ context.Context, _ rePrewarmDeps, req reseedRequest) error {
		mu.Lock()
		builds[laneUnitKey(req)]++
		mu.Unlock()
		return nil
	}
	t.Cleanup(func() { laneBuildFn = prev })
	ra := func(name string, pg prewarmPagination) reseedRequest {
		r := reseedRequest{raPagination: pg}
		r.ra.Name, r.ra.Namespace, r.ra.APIVersion, r.ra.Resource = name, "ns", "templates.krateo.io/v1", "restactions"
		return r
	}
	ctx := context.Background()
	s := newLaneUnitSet(ctx, l, rePrewarmDeps{})
	first := s.startAsync(ctx, []reseedRequest{ra("opts", prewarmPagination{}), ra("opts", prewarmPagination{PerPage: 5, Page: 1})})
	<-first
	s.start(ctx, []reseedRequest{ra("opts", prewarmPagination{}), ra("opts", prewarmPagination{PerPage: 5, Page: 1}), ra("other", prewarmPagination{})})
	s.wait()
	mu.Lock()
	defer mu.Unlock()
	if len(builds) != 3 {
		t.Fatalf("units built=%d (%v), want 3: opts, opts at page 1, other", len(builds), builds)
	}
	for k, n := range builds {
		if n != 1 {
			t.Fatalf("unit %s built %d times in one job, want once", k, n)
		}
	}
}
