// first_login_lane_units.go — #1849: a lane job builds its class's landing
// units CONCURRENTLY, bounded by the lane's existing width.
//
// THE DEFECT (paid bench run 35e). After a browser sign-in the /dashboard
// landing was about 70% cold. The lane did process the class's landing units
// (about 81 per class), but one after another: its width spread only across
// classes, so a class's page widgets were built last, seconds after the Secret
// (Secret to the first lane-built unit: 61% within 2 s), while the browser asks
// for the page about 0.3 s and for its last widget about 0.65 s after the page
// load starts. A customer /call took over the unstarted claim and built the
// cell cold.
//
// THE RULE. Within one job the units are dispatched in order and built each on
// its own goroutine, all at once up to the lane's width:
//
//   - the SHELL first, its nav-declaring widgets (the Nav) at its head: the home
//     page is known only once the Nav is resolved, so the Nav gets the first slot;
//   - the HOME PAGE's units as soon as the Nav is known and the shell's units
//     have all started.
//
// THE BOUND IS THE EXISTING ONE. laneWidth (the seed gate's own capacity,
// ceiling / per-unit estimate, never above GOMAXPROCS) used to bound how many
// CLASSES ran at once, each one unit at a time, so at most laneWidth units were
// in flight in the whole lane. It now bounds the units in flight in the whole
// lane directly, whichever classes they belong to: one class can use every
// slot, several classes share them. The total is the same bound as before; no
// new limit. Every unit still passes enterSeedUnit, the adaptive memory gate,
// inside its build.
//
// CLAIMS (#1718) ARE UNCHANGED. A unit waiting for a slot holds an UNSTARTED
// claim, exactly as a unit queued behind an earlier one did: a customer /call
// takes it over. A unit is started only inside its build, past every gate. Each
// unit settles its own claim when its build returns; the job's releaseAll still
// ends every claim on every exit.
//
// ONE BUILD PER UNIT PER JOB. The Nav is built once: the landing-set derivation
// asks for it through laneBuildUnit, which joins the run the dispatcher started
// (or starts it, whichever asks first), never a second build.
//
// PANICS AND CANCELLATION. A unit's panic is recovered on its goroutine (its
// slot and its run end) and re-raised on the job's goroutine once every unit
// has ended, so the job's deferred releaseAll runs, as it did when the panic
// happened on the job's goroutine. A cancelled job stops dispatching; a unit
// waiting for a slot leaves at once; units in flight end on their ctx.

package dispatchers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var errLaneUnitPanicked = errors.New("lane unit panicked")

// laneUnitsInFlight is the lane's units holding a slot (a gauge, no identity).
var laneUnitsInFlight atomic.Int64

// acquireUnit takes one of the lane's unit slots: the lane-wide count of units
// in flight stays within the width, re-read on every attempt (it follows the
// seed gate's headroom). It waits for a slot to free, or for ctx.
func (l *firstLoginLane) acquireUnit(ctx context.Context) error {
	for {
		width := l.widthF()
		l.mu.Lock()
		if l.unitsInFlight < width {
			l.unitsInFlight++
			l.mu.Unlock()
			laneUnitsInFlight.Add(1)
			return nil
		}
		if l.unitFreed == nil {
			l.unitFreed = make(chan struct{})
		}
		freed := l.unitFreed
		l.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// releaseUnit returns a slot and wakes every waiter to re-check.
func (l *firstLoginLane) releaseUnit() {
	laneUnitsInFlight.Add(-1)
	l.mu.Lock()
	l.unitsInFlight--
	if l.unitFreed != nil {
		close(l.unitFreed)
		l.unitFreed = nil
	}
	l.mu.Unlock()
}

// laneUnitRun is one unit's build inside one job: built once, awaited by every
// later asker.
type laneUnitRun struct {
	done     chan struct{}
	err      error
	panicked bool
	panicVal any
}

// laneUnitSet is one job's units: which were dispatched, and their results.
type laneUnitSet struct {
	lane  *firstLoginLane
	deps  rePrewarmDeps
	mu    sync.Mutex
	runs  map[string]*laneUnitRun // unitClaimKey -> run
	order []*laneUnitRun          // dispatch order (the first panic re-raised is the first dispatched)
	wg    sync.WaitGroup          // every run, and the shell's dispatcher
}

func newLaneUnitSet(l *firstLoginLane, deps rePrewarmDeps) *laneUnitSet {
	return &laneUnitSet{lane: l, deps: deps, runs: map[string]*laneUnitRun{}}
}

// register returns the unit's run and whether the caller owns it (must build
// it, or end it unbuilt). A widget unit has one run per job; any other request
// (the lane makes none) gets its own.
func (s *laneUnitSet) register(req reseedRequest) (*laneUnitRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := unitClaimKey(req.widget)
	if req.isWidget {
		if r, ok := s.runs[k]; ok {
			return r, false
		}
	}
	r := &laneUnitRun{done: make(chan struct{})}
	if req.isWidget {
		s.runs[k] = r
	}
	s.order = append(s.order, r)
	s.wg.Add(1)
	return r, true
}

// build runs an owned unit that holds a slot, and ends it: the slot back, the
// run done, a panic recorded (re-raised by wait).
func (s *laneUnitSet) build(ctx context.Context, r *laneUnitRun, req reseedRequest) {
	defer s.wg.Done()
	defer close(r.done)
	defer s.lane.releaseUnit()
	defer func() {
		if p := recover(); p != nil {
			r.panicked, r.panicVal, r.err = true, p, errLaneUnitPanicked
		}
	}()
	r.err = laneBuildUnitNow(ctx, s.deps, req)
}

// unbuilt ends an owned unit that never got a slot.
func (s *laneUnitSet) unbuilt(r *laneUnitRun, err error) {
	r.err = err
	close(r.done)
	s.wg.Done()
}

// do builds one unit on the caller's goroutine, or waits for the run another
// asker started: one build per unit per job.
func (s *laneUnitSet) do(ctx context.Context, req reseedRequest) error {
	r, owner := s.register(req)
	if !owner {
		select {
		case <-r.done:
			return r.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := s.lane.acquireUnit(ctx); err != nil {
		s.unbuilt(r, err)
		return err
	}
	s.build(ctx, r, req)
	return r.err
}

// start dispatches the units in order: each takes a slot here, in order, and is
// built on its own goroutine; a unit already dispatched is not dispatched again.
// It returns once every unit has started, or ctx ended (the rest end unbuilt),
// with each request's run, in the order given.
func (s *laneUnitSet) start(ctx context.Context, reqs []reseedRequest) []*laneUnitRun {
	runs := make([]*laneUnitRun, 0, len(reqs))
	for _, req := range reqs {
		r, owner := s.register(req)
		runs = append(runs, r)
		if !owner {
			continue
		}
		if err := s.lane.acquireUnit(ctx); err != nil {
			s.unbuilt(r, err)
			continue
		}
		go s.build(ctx, r, req)
	}
	return runs
}

// startAsync is start on a dispatcher goroutine; the channel closes once every
// unit has started (or ctx ended).
func (s *laneUnitSet) startAsync(ctx context.Context, reqs []reseedRequest) <-chan struct{} {
	started := make(chan struct{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(started)
		s.start(ctx, reqs)
	}()
	return started
}

// drain waits for every run and the dispatcher to end.
func (s *laneUnitSet) drain() { s.wg.Wait() }

// wait is drain, then re-raises the first unit panic on the caller's goroutine.
func (s *laneUnitSet) wait() {
	s.drain()
	s.mu.Lock()
	order := s.order
	s.mu.Unlock()
	for _, r := range order {
		if r.panicked {
			panic(r.panicVal)
		}
	}
}

type laneUnitSetCtxKey struct{}

func withLaneUnitSet(ctx context.Context, s *laneUnitSet) context.Context {
	return context.WithValue(ctx, laneUnitSetCtxKey{}, s)
}

func laneUnitSetFrom(ctx context.Context) *laneUnitSet {
	s, _ := ctx.Value(laneUnitSetCtxKey{}).(*laneUnitSet)
	return s
}

// navFirst is the shell in dispatch order: its nav-declaring widgets first (the
// home page waits on them), then the rest in nav order.
func navFirst(shell, menus []navWidgetEntry) []navWidgetEntry {
	out := make([]navWidgetEntry, 0, len(shell))
	isMenu := make(map[string]struct{}, len(menus))
	for _, m := range menus {
		isMenu[unitClaimKey(m)] = struct{}{}
		out = append(out, m)
	}
	for _, e := range shell {
		if _, ok := isMenu[unitClaimKey(e)]; !ok {
			out = append(out, e)
		}
	}
	return out
}
