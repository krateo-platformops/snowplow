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
//     page is known only once the Nav is resolved, so the Nav is dispatched
//     first. Every shell unit is registered BEFORE the derivation can ask for the
//     Nav, so the dispatcher owns the Nav's run and asks for its slot first,
//     never a race with the derivation;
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
// inside its build. Every RESOLVE the lane starts holds a slot: the units'
// builds, and the job's own fallback resolve of the Nav (landing_set.go
// laneMenuFromCell) when the Nav's build left no cell. The job's goroutine
// otherwise resolves nothing: it mints claim keys and reads cells.
//
// FIRST COME, FIRST SERVED. A freed slot is HANDED to the oldest waiter, and no
// caller takes a free slot while anyone waits: each job's dispatcher waits with
// at most one unit at a time, so the slots go round-robin across the jobs
// waiting, and a newer class's Nav waits behind at most one unit per job ahead
// of it, never behind a whole older landing set (the wake-all a first version
// had let a running dispatcher barge ahead again and again).
//
// CLAIMS (#1718) ARE UNCHANGED. A unit waiting for a slot holds an UNSTARTED
// claim, exactly as a unit queued behind an earlier one did: a customer /call
// takes it over. A unit is started only inside its build, past every gate. Each
// unit settles its own claim when its build returns; the job's releaseAll still
// ends every claim on every exit.
//
// ONE BUILD PER UNIT PER JOB. The Nav is built once: the landing-set derivation
// asks for it through laneBuildUnit, which joins the run the dispatcher owns,
// never a second build.
//
// PANICS AND CANCELLATION. A unit's panic is recovered on its goroutine (its
// slot and its run end) and STOPS the job's dispatching: no further unit takes
// a slot, those in flight end, and the panic is re-raised on the job's
// goroutine once every unit has ended, so the job's deferred releaseAll runs, as
// it did when the panic happened on the job's goroutine. A cancelled job stops
// dispatching; a unit waiting for a slot leaves at once; units in flight end on
// their ctx.

package dispatchers

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
)

var errLaneUnitPanicked = errors.New("lane unit panicked")

// laneUnitsInFlight is the lane's units holding a slot (a gauge, no identity).
var laneUnitsInFlight atomic.Int64

// laneSlotWaiter is one caller waiting for a lane slot, in arrival order.
type laneSlotWaiter struct {
	ready   chan struct{} // closed when a slot is handed to it
	granted bool          // under l.mu: the slot is counted as its own
}

// takeSlotLocked counts one more slot in flight. l.mu held.
func (l *firstLoginLane) takeSlotLocked() {
	l.unitsInFlight++
	laneUnitsInFlight.Add(1)
}

// grantLocked hands free slots to the oldest waiters, up to the width. l.mu held.
func (l *firstLoginLane) grantLocked(width int) {
	for len(l.unitWaiters) > 0 && l.unitsInFlight < width {
		w := l.unitWaiters[0]
		l.unitWaiters[0] = nil
		l.unitWaiters = l.unitWaiters[1:]
		w.granted = true
		l.takeSlotLocked()
		close(w.ready)
	}
}

// acquireUnit takes one of the lane's unit slots: the lane-wide count of units
// in flight stays within the width, re-read on every acquire and release (it
// follows the seed gate's headroom). First come, first served: a caller takes a
// free slot only when nobody waits; otherwise it queues and is handed a slot
// when one frees. It leaves the queue when ctx ends.
func (l *firstLoginLane) acquireUnit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	width := l.widthF()
	l.mu.Lock()
	l.grantLocked(width) // the width may have grown since the last release
	if len(l.unitWaiters) == 0 && l.unitsInFlight < width {
		l.takeSlotLocked()
		l.mu.Unlock()
		return nil
	}
	w := &laneSlotWaiter{ready: make(chan struct{})}
	l.unitWaiters = append(l.unitWaiters, w)
	l.mu.Unlock()
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
	}
	l.mu.Lock()
	if w.granted {
		l.mu.Unlock()
		l.releaseUnit() // handed over as the caller left: pass it on
		return ctx.Err()
	}
	for i, x := range l.unitWaiters {
		if x == w {
			l.unitWaiters = append(l.unitWaiters[:i], l.unitWaiters[i+1:]...)
			break
		}
	}
	l.mu.Unlock()
	return ctx.Err()
}

// releaseUnit returns a slot: it is handed to the oldest waiter, if any.
func (l *firstLoginLane) releaseUnit() {
	width := l.widthF()
	l.mu.Lock()
	l.unitsInFlight--
	laneUnitsInFlight.Add(-1)
	l.grantLocked(width)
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
	lane *firstLoginLane
	deps rePrewarmDeps
	// dispatch ends with the job, or at the first unit panic: no unit takes a
	// slot after it (units in flight keep the job's own ctx).
	dispatch     context.Context
	stopDispatch context.CancelFunc
	mu           sync.Mutex
	runs         map[string]*laneUnitRun // laneUnitKey -> run
	order        []*laneUnitRun          // registration order (the first panic re-raised is the first registered)
	wg           sync.WaitGroup          // every run, and the shell's dispatcher
}

// newLaneUnitSet is one job's unit set; ctx is the job's ctx.
func newLaneUnitSet(ctx context.Context, l *firstLoginLane, deps rePrewarmDeps) *laneUnitSet {
	dctx, stop := context.WithCancel(ctx)
	return &laneUnitSet{lane: l, deps: deps, dispatch: dctx, stopDispatch: stop, runs: map[string]*laneUnitRun{}}
}

// laneUnitKey is a unit's coordinate within one job: a widget's harvest key, or
// a RESTAction child's reference at its pagination (#1850). Requests with the
// same coordinate are the same unit.
func laneUnitKey(req reseedRequest) string {
	if req.isWidget {
		return "widget|" + unitClaimKey(req.widget)
	}
	return "restaction|" + req.ra.APIVersion + "|" + req.ra.Resource + "|" + req.ra.Namespace + "|" + req.ra.Name +
		"|" + strconv.Itoa(req.raPagination.PerPage) + "|" + strconv.Itoa(req.raPagination.Page)
}

// register returns the unit's run and whether the caller owns it (must build
// it, or end it unbuilt): one run per unit per job, a widget or a RESTAction
// child alike, so a unit both the shell and the home page list is built once.
func (s *laneUnitSet) register(req reseedRequest) (*laneUnitRun, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := laneUnitKey(req)
	if r, ok := s.runs[k]; ok {
		return r, false
	}
	r := &laneUnitRun{done: make(chan struct{})}
	s.runs[k] = r
	s.order = append(s.order, r)
	s.wg.Add(1)
	return r, true
}

// build runs an owned unit that holds a slot, and ends it: the slot back, the
// run done; a panic is recorded (re-raised by wait) and stops the dispatching.
func (s *laneUnitSet) build(ctx context.Context, r *laneUnitRun, req reseedRequest) {
	defer s.wg.Done()
	defer close(r.done)
	defer s.lane.releaseUnit()
	defer func() {
		if p := recover(); p != nil {
			r.panicked, r.panicVal, r.err = true, p, errLaneUnitPanicked
			s.stopDispatch()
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
// asker owns: one build per unit per job.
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
	if err := s.lane.acquireUnit(s.dispatch); err != nil {
		s.unbuilt(r, err)
		return err
	}
	s.build(ctx, r, req)
	return r.err
}

// inSlot runs one resolve the job's own goroutine starts (not a unit) under a
// lane slot, so every resolve the lane starts counts against the width.
func (s *laneUnitSet) inSlot(f func() error) error {
	if err := s.lane.acquireUnit(s.dispatch); err != nil {
		return err
	}
	defer s.lane.releaseUnit()
	return f()
}

type laneOwnedRun struct {
	r   *laneUnitRun
	req reseedRequest
}

// registerAll registers every unit in order; it returns each request's run and
// the runs the caller owns (to dispatch), in order.
func (s *laneUnitSet) registerAll(reqs []reseedRequest) (runs []*laneUnitRun, owned []laneOwnedRun) {
	runs = make([]*laneUnitRun, 0, len(reqs))
	for _, req := range reqs {
		r, owner := s.register(req)
		runs = append(runs, r)
		if owner {
			owned = append(owned, laneOwnedRun{r: r, req: req})
		}
	}
	return runs, owned
}

// dispatchAll takes a slot for each owned unit, in order, and builds it on its own
// goroutine. Once the dispatching stops (the job ended, or a unit panicked) the
// rest end unbuilt.
func (s *laneUnitSet) dispatchAll(ctx context.Context, owned []laneOwnedRun) {
	for _, o := range owned {
		if err := s.lane.acquireUnit(s.dispatch); err != nil {
			s.unbuilt(o.r, err)
			continue
		}
		go s.build(ctx, o.r, o.req)
	}
}

// start registers the units and dispatches them in order on the caller's
// goroutine; a unit already registered is not dispatched again. It returns once
// every unit has started, or the dispatching stopped, with each request's run in
// the order given.
func (s *laneUnitSet) start(ctx context.Context, reqs []reseedRequest) []*laneUnitRun {
	runs, owned := s.registerAll(reqs)
	s.dispatchAll(ctx, owned)
	return runs
}

// startAsync registers the units NOW, on the caller's goroutine (so a later
// asker for any of them joins its run), and dispatches them on a dispatcher
// goroutine; the channel closes once every unit has started (or the dispatching
// stopped).
func (s *laneUnitSet) startAsync(ctx context.Context, reqs []reseedRequest) <-chan struct{} {
	_, owned := s.registerAll(reqs)
	started := make(chan struct{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(started)
		s.dispatchAll(ctx, owned)
	}()
	return started
}

// drain waits for every run and the dispatcher to end.
func (s *laneUnitSet) drain() {
	s.wg.Wait()
	s.stopDispatch()
}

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
