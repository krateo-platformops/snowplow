// first_login_lane.go — #1646: the first-login lane.
//
// THE DEFECT (paid bench runs 32 and 33). A brand-new identity's first page was
// 43% cold (the dashboard 56%): the same 11 widgets cold for 470 of 470 new
// users. The class-seed scope that should have built them runs on the engine's
// ONE worker, coalesced, parked behind every in-flight customer call, and walks
// the whole resident set (about 1,000 units) before it seeds anything: about one
// pass per 55 s while a new class arrived about every 34 s. The Secret precedes
// the first /call by about 0.5 s.
//
// THE LANE. When a clientconfig Secret brings a class that was not registered
// (cache.RegisterFirstLoginHook), a separate bounded worker immediately builds
// that class's LANDING SET, in nav order, under the class's own identity: no
// queue behind the fleet prewarm, no 1,000-unit enumeration.
//
// THE LANDING SET (landingUnits) is derived from the nav harvest, generically:
// the first nav root the walk visited, the root widget itself (the shell) and
// the subtree of its first walked child (the first route in the root's own
// order). No widget list, no page, kind or depth literal.
//
// BOUNDS, derived from the existing admission code, no knob:
//   - what may ENTER: the memory side of the learned-class bound
//     (learnedMemoryInputs): units already in the lane plus the job's units must
//     fit the L1 byte and entry headroom and the adaptive admission ceiling;
//   - how many RUN at once (laneWidth): the seed gate's own capacity,
//     ceiling / per-unit estimate, never above GOMAXPROCS;
//   - every unit passes enterSeedUnit, the adaptive memory gate.
//
// A job the lane cannot take, finish or complete is handed back whole: the
// class is re-merged into the pending set and the engine's class-seed scope is
// enqueued, which is exactly the behaviour without the lane. Nothing is lost.
//
// CUSTOMER YIELD. The lane does NOT park on in-flight customer calls. This is
// anticipatory customer work: the call it builds for arrives about 0.5 s later,
// and the defect's evidence is the parking itself. Other customers are
// protected by the bounds above, not by waiting.
//
// DEDUP WITH THE ENGINE. The class is marked lane-owned when accepted
// (synchronously in the hook, before the engine's own hook runs); the engine's
// class-seed scope drops owned classes before it enumerates (so it skips the
// walk) while the lane works on it. When the lane FINISHES, whether it completed
// the landing set or failed, it releases the class: ownership cleared, class
// re-merged, the engine's class-seed scope enqueued, so the engine seeds the
// rest of the class (the units outside the landing set) and, on a failure, the
// landing set too. A unit the engine reaches that the lane already built is
// skipped by the rbac-shift liveness check, and two builds of one key never run
// at once (build_flight.go).

package dispatchers

import (
	"context"
	"expvar"
	"log/slog"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

// landingUnits returns the harvested widget units the first-login lane builds,
// in nav order: the first root the walk visited, Branch 0 (the root widget) and
// Branch 1 (its first walked child's subtree). See navWidgetEntry.Branch.
func landingUnits(snap []navWidgetEntry) []navWidgetEntry {
	first := -1
	for _, e := range snap {
		if e.Branch < 0 || e.W == nil {
			continue
		}
		if first < 0 || e.RootIndex < first {
			first = e.RootIndex
		}
	}
	if first < 0 {
		return nil
	}
	var out []navWidgetEntry
	for _, e := range snap {
		if e.W != nil && e.RootIndex == first && (e.Branch == 0 || e.Branch == 1) {
			out = append(out, e)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].NavOrder != out[j].NavOrder {
			return out[i].NavOrder < out[j].NavOrder
		}
		return reseedWidgetNSName(out[i]) < reseedWidgetNSName(out[j])
	})
	return out
}

// laneRequests is the class's own seed request for each landing unit, in the
// order given: the identity target the engine's class-seed scope would seed for
// that unit (the learned target, or the representative holding the class's
// signature). A unit the class is not authorised for has none and is skipped.
func laneRequests(id cache.LearnedIdentity, units []navWidgetEntry) []reseedRequest {
	key := id.Key()
	sig := learnedClassSignature(id.Username, id.Groups)
	var reqs []reseedRequest
	for _, u := range units {
		for _, t := range reseedIdentityTargetsAll(u.GVR) {
			match := false
			if t.Learned {
				match = learnedKey(t) == key
			} else {
				match = learnedClassSignature(t.Username, t.Groups) == sig
			}
			if match {
				reqs = append(reqs, reseedRequest{identity: t, isWidget: true, widget: u})
				break
			}
		}
	}
	return reqs
}

// Seams: production values are the real ones; tests install deterministic ones.
var (
	// laneReadyFn gates the lane on readiness: classes registered while the pod
	// boots belong to the boot seed.
	laneReadyFn = cache.IsPhase1Done
	// laneAdmissionInputsFn is the memory side of the learned-class bound.
	laneAdmissionInputsFn = learnedMemoryInputs
	// laneWidthFn is how many classes the lane builds at once.
	laneWidthFn = laneWidth
	// laneBuildFn builds one unit under its class identity: the engine's own
	// reseed primitive (liveness skip, #394 terminal-Put guard, refusal policy).
	laneBuildFn = func(ctx context.Context, deps rePrewarmDeps, req reseedRequest) error {
		return reseedWithRefusalPolicy(ctx, deps, req, seedModeRBACShift)
	}
	laneRequestsFn = laneRequests
	// laneHandBackFn releases a class to the engine's class-seed scope: on a
	// failure (nothing is lost) and on completion (the engine seeds what the
	// landing set did not cover).
	laneHandBackFn = func(key string) {
		cache.SetFirstLoginLaneOwned(key, false)
		cache.RemergePendingLearnedClasses(map[string]struct{}{key: {}})
		if e := laneEngineFn(); e != nil {
			e.enqueueScope(prewarmScope{kind: scopeKindLearnedClass})
		}
	}
	// laneEngineFn is the engine a released class is handed to.
	laneEngineFn = prewarmEngineSingleton
	laneClock    = time.Now
)

// laneWidth is how many classes build at once: what the seed gate itself can
// admit (ceiling / per-unit estimate), never more than the CPUs, never fewer
// than one. GOMEMLIMIT unset: the CPUs.
func laneWidth() int {
	procs := runtime.GOMAXPROCS(0)
	ceiling, unlimited := cache.AdmissionCeiling()
	if unlimited {
		return procs
	}
	est := currentEstUnit(ceiling, unlimited)
	if est < 1 {
		est = 1
	}
	w := int(ceiling / est)
	if w > procs {
		w = procs
	}
	if w < 1 {
		w = 1
	}
	return w
}

type laneJob struct {
	id       cache.LearnedIdentity
	key      string
	units    []navWidgetEntry
	enqueued time.Time
}

type firstLoginLane struct {
	ctx  context.Context
	deps rePrewarmDeps

	// The hook-path seams, captured at construction: a hook that fires after a
	// test restored the package seams must not read them.
	ready  func() bool
	admit  func() (mem, entries, avg int64)
	widthF func() int

	mu       sync.Mutex
	queue    []*laneJob
	inLane   map[string]struct{} // class keys queued or running
	reserved int                 // landing units of every queued or running job
	workers  int
}

func newFirstLoginLane(ctx context.Context, deps rePrewarmDeps) *firstLoginLane {
	return &firstLoginLane{ctx: ctx, deps: deps, inLane: map[string]struct{}{},
		ready: laneReadyFn, admit: laneAdmissionInputsFn, widthF: laneWidthFn}
}

var (
	firstLoginLaneOnce sync.Once
	firstLoginLaneInst atomic.Pointer[firstLoginLane]
)

// startFirstLoginLane builds the process lane and subscribes it to first
// logins. Idempotent; ctx is the process-lifetime ctx (as the engine's).
func startFirstLoginLane(ctx context.Context, deps rePrewarmDeps) {
	if cache.Disabled() {
		return
	}
	firstLoginLaneOnce.Do(func() {
		l := newFirstLoginLane(ctx, deps)
		firstLoginLaneInst.Store(l)
		registerFirstLoginLaneMetrics(l)
		cache.RegisterFirstLoginHook(l.onFirstLogin)
		slog.Info("prewarm.first_login_lane.started",
			slog.String("subsystem", "cache"),
			slog.String("customer_priority", "none-anticipatory"),
		)
	})
}

// onFirstLogin is the first-login hook. It runs on the Secrets rebuild
// goroutine and only admits and enqueues: it never resolves, never blocks.
func (l *firstLoginLane) onFirstLogin(id cache.LearnedIdentity) {
	if !l.ready() {
		return // booting: the boot seed reads the whole registry
	}
	key := id.Key()
	units := landingUnits(l.deps.navHarv.snapshot())
	if len(units) == 0 {
		laneNoUnits.Add(1)
		return // nothing harvested to build: the engine path
	}
	l.mu.Lock()
	if _, dup := l.inLane[key]; dup {
		l.mu.Unlock()
		return
	}
	mem, entries, avg := l.admit()
	need := int64(l.reserved + len(units))
	if need*avg > mem || need > entries {
		l.mu.Unlock()
		laneRejected.Add(1)
		return // over the memory-derived bound: the engine path
	}
	// Owned before the engine's own hook can drain it.
	cache.SetFirstLoginLaneOwned(key, true)
	l.inLane[key] = struct{}{}
	l.reserved += len(units)
	l.queue = append(l.queue, &laneJob{id: id, key: key, units: units, enqueued: laneClock()})
	laneEnqueued.Add(1)
	l.startWorkersLocked()
	l.mu.Unlock()
}

// startWorkersLocked starts workers up to the derived width and the queue
// length. Workers exit when the queue is empty.
func (l *firstLoginLane) startWorkersLocked() {
	width := l.widthF()
	for l.workers < width && l.workers < len(l.queue) {
		l.workers++
		go l.worker()
	}
}

func (l *firstLoginLane) worker() {
	for {
		l.mu.Lock()
		if len(l.queue) == 0 || l.ctx.Err() != nil {
			l.workers--
			l.mu.Unlock()
			return
		}
		job := l.queue[0]
		l.queue = l.queue[1:]
		l.mu.Unlock()
		l.run(job)
		l.mu.Lock()
		l.reserved -= len(job.units)
		delete(l.inLane, job.key)
		l.mu.Unlock()
	}
}

func (l *firstLoginLane) run(job *laneJob) {
	laneStarted.Add(1)
	laneRunning.Add(1)
	defer laneRunning.Add(-1)

	ctx, endWork := workclass.Begin(l.ctx, workclass.Prewarm)
	defer endWork()
	ctx = cache.WithPrewarmScope(ctx, "first-login")

	reqs := laneRequestsFn(job.id, job.units)
	built, failed := 0, false
	for _, req := range reqs {
		if ctx.Err() != nil {
			failed = true
			break
		}
		if err := laneBuildFn(ctx, l.deps, req); err != nil {
			failed = true
			if ctx.Err() != nil {
				break
			}
			slog.WarnContext(ctx, "prewarm.first_login_lane.unit_error",
				slog.String("subsystem", "cache"),
				slog.String("class", cache.LearnedClassLabel(job.id.Username, job.id.Groups)),
				slog.String("target", reseedTargetLabel(req)),
				slog.String("err", err.Error()),
			)
			continue
		}
		built++
		laneUnits.Add(1)
	}
	if failed || len(reqs) == 0 {
		laneHandedBack.Add(1)
		laneHandBackFn(job.key)
		return
	}
	// The landing set is built; the rest of the class belongs to the engine.
	// Released BEFORE completed is counted, so an observer of completed sees
	// the class released.
	laneHandBackFn(job.key)
	laneCompleted.Add(1)
	laneSecretToComplete.observe(laneClock().Sub(job.enqueued))
	slog.Info("prewarm.first_login_lane.done",
		slog.String("subsystem", "cache"),
		slog.String("class", cache.LearnedClassLabel(job.id.Username, job.id.Groups)),
		slog.Int("landing_units", len(job.units)),
		slog.Int("built", built),
		slog.Int64("secret_to_complete_ms", laneClock().Sub(job.enqueued).Milliseconds()),
	)
}

// ── metrics (bounded; no identity, no key) ──────────────────────────────────

var (
	laneEnqueued         atomic.Uint64
	laneStarted          atomic.Uint64
	laneCompleted        atomic.Uint64
	laneHandedBack       atomic.Uint64 // finished incomplete or failed: the engine seeds the class
	laneRejected         atomic.Uint64 // refused at admission (memory-derived bound)
	laneNoUnits          atomic.Uint64 // refused: no landing set harvested yet
	laneUnits            atomic.Uint64
	laneRunning          atomic.Int64
	laneSecretToComplete = newSecondsHistogram()
	laneMetricsOnce      sync.Once
)

func registerFirstLoginLaneMetrics(l *firstLoginLane) {
	laneMetricsOnce.Do(func() {
		pub := func(name string, f func() any) { expvar.Publish("snowplow_first_login_lane_"+name, expvar.Func(f)) }
		pub("enqueued_total", func() any { return laneEnqueued.Load() })
		pub("started_total", func() any { return laneStarted.Load() })
		pub("completed_total", func() any { return laneCompleted.Load() })
		pub("handed_back_total", func() any { return laneHandedBack.Load() })
		pub("rejected_total", func() any { return laneRejected.Load() })
		pub("no_units_total", func() any { return laneNoUnits.Load() })
		pub("units_total", func() any { return laneUnits.Load() })
		pub("running", func() any { return laneRunning.Load() })
		pub("queue_depth", func() any {
			l.mu.Lock()
			defer l.mu.Unlock()
			return len(l.queue)
		})
		pub("secret_to_complete_seconds", func() any { return laneSecretToComplete.snapshot() })
	})
}

func resetFirstLoginLaneMetricsForTest() {
	laneEnqueued.Store(0)
	laneStarted.Store(0)
	laneCompleted.Store(0)
	laneHandedBack.Store(0)
	laneRejected.Store(0)
	laneNoUnits.Store(0)
	laneUnits.Store(0)
	laneRunning.Store(0)
	laneSecretToComplete.reset()
}
