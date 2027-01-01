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
// (cache.RegisterFirstLoginHook), the lane starts to build that class's first page
// at once, under the class's own identity: no queue behind the fleet prewarm, no
// 1,000-unit enumeration.
//
// WHAT IT BUILDS (first_login_lane_follow.go): the frame, and from there what the
// person's own resolved answers name, as a browser asks for it. No widget list, no
// page, kind or depth literal.
//
// BOUNDS, derived from the existing admission code, no knob:
//   - what may ENTER: units already in the lane plus the job's units, and the answers
//     of RESTActions that the jobs keep meanwhile (laneSources), must fit the
//     store at all (its byte and entry bounds) and the adaptive admission ceiling
//     (laneStoreRoom). Not the store's FREE room: a full store takes a landing page
//     as it takes a customer's Put, in place of its oldest cells (#1907: on a
//     full store a sign-in could be refused by the lane). The person asks for
//     these cells about 0.5 s later and would displace as many. New cells enter the
//     store's order at the front, so the page cells of sign-ins under way, which all
//     fit together, are the last to go. The lists their builds
//     store, and what other people write meanwhile, are not reserved for;
//   - how many units BUILD at once (laneWidth): the seed gate's own capacity,
//     ceiling / per-unit estimate, never above GOMAXPROCS, whichever classes they
//     belong to (#1849, first_login_lane_units.go). Not how many classes are worked
//     on: every admitted class starts at its sign-in, and the slots go round;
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
	"sync"
	"sync/atomic"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// laneTargetFor is the class's seed target for a GVR: the class ITSELF, its own
// user name and groups (#1851). ok=false when the class may not be a seed target
// for the GVR, by the check the learned enumeration applies to emit a class of
// its own (enumeratePrewarmTargetsWithLearned): an identity the apiserver
// treats as authenticated (#1334), named by a binding in the GVR's bucket.
//
// The lane builds what the class's own first /call reads, so it builds it under
// that call's identity. It used to look the class up in the seed target list,
// which holds ONE learned class per identity-class signature (the most recently
// seen): a new class whose group set another user already held got no target,
// its nav read returned errHomeNotAuthorised (home_unresolved), nothing was
// built and the class was handed back. A cell keyed only by the signature is
// already live when a twin class built it, so the unit's liveness skip makes it
// a cheap skip and the class completes; a cell whose key folds the user name is
// the class's own, and is built.
func laneTargetFor(id cache.LearnedIdentity, gvr schema.GroupVersionResource) (seedTarget, bool) {
	if !cache.Authenticated(id.Username, id.Groups) || !cache.IdentityAuthorisedForGVR(gvr, id.Username, id.Groups) {
		return seedTarget{}, false
	}
	return seedTarget{
		Username:          id.Username,
		Groups:            append([]string(nil), id.Groups...),
		CollapsedBindings: 1,
		Learned:           true,
	}, true
}

// laneRequests is the class's own seed request for each landing unit, in the
// order given. A unit the class is not authorised for has none and is skipped.
// A RESTAction child of the declared tree (#1850) is built through the
// RESTAction seed, at the pagination its /call path carries: the cell the
// RESTAction handler serves the browser's call for it from.
func laneRequests(id cache.LearnedIdentity, units []navWidgetEntry) []reseedRequest {
	var reqs []reseedRequest
	for _, u := range units {
		t, ok := laneTargetFor(id, u.GVR)
		if !ok {
			continue
		}
		if u.RESTAction {
			reqs = append(reqs, reseedRequest{identity: t, ra: restActionChildRef(u), raPagination: u.Pagination})
			continue
		}
		reqs = append(reqs, reseedRequest{identity: t, isWidget: true, widget: u})
	}
	return reqs
}

// restActionChildRef is the RESTAction seed's reference for a RESTAction child.
func restActionChildRef(u navWidgetEntry) templatesv1.ObjectReference {
	return templatesv1.ObjectReference{
		Reference:  templatesv1.Reference{Name: u.Name, Namespace: u.Namespace},
		APIVersion: u.GVR.GroupVersion().String(),
		Resource:   u.GVR.Resource,
	}
}

// Seams: production values are the real ones; tests install deterministic ones.
var (
	// laneReadyFn gates the lane on readiness: classes registered while the pod
	// boots belong to the boot seed.
	laneReadyFn = cache.IsPhase1Done
	// laneAdmissionInputsFn is what all the lane's jobs together may fill.
	laneAdmissionInputsFn = laneStoreRoom
	// laneWidthFn is how many units the lane builds at once.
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

// laneStoreRoom is the store's own size, however full it is, and the process's real
// memory: what the landing pages under way may fill together (#1884). avg is the
// store's measured mean entry size.
func laneStoreRoom() (mem, entries, avg int64) {
	load := cache.ResolvedCache().Load()
	mem = load.MaxBytes
	if ceiling, unlimited := cache.AdmissionCeiling(); !unlimited && ceiling < mem {
		mem = ceiling
	}
	_, _, avg = learnedMemoryInputs()
	return mem, load.EntriesThatFit(), avg
}

// laneWidth is how many units build at once, lane-wide: what the seed gate itself can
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
	reserve  int // the landing set's upper bound, reserved at admission
	sources  int // the answers that its parts read, kept while the job runs: reserved as well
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
	inLane   map[string]struct{} // the classes being worked on
	reserved int                 // landing units of every job
	sources  int                 // answers of RESTActions kept for every job
	workers  int                 // jobs being worked on: one goroutine each

	// #1849 — the lane's unit slots: units holding one (at most the width), and
	// the callers waiting for one, oldest first.
	unitsInFlight int
	unitWaiters   []*laneSlotWaiter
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
// goroutine and only admits: it never resolves, never blocks.
func (l *firstLoginLane) onFirstLogin(id cache.LearnedIdentity) {
	if !l.ready() {
		cache.NoteFirstLoginLane(cache.LaneRejectedNotReady)
		return // booting: the boot seed reads the whole registry
	}
	key := id.Key()
	// Asked first, before anything is read for the reservation. Only this goroutine adds.
	l.mu.Lock()
	_, dup := l.inLane[key]
	l.mu.Unlock()
	if dup {
		cache.NoteFirstLoginLane(cache.LaneRejectedDuplicate)
		return
	}
	// What admission reserves: the shell plus the largest page below any nav
	// widget (the class's own home page is known only once its nav is resolved).
	parts, unknown := landingReserve(l.deps.navHarv.declaredSnapshot(), l.deps.navHarv.roots())
	if len(parts) == 0 {
		laneNoUnits.Add(1)
		return // no declared shell harvested: the engine path
	}
	if unknown {
		laneNavUnknown.Add(1)
	}
	// What the job's memory of answers holds for these parts (first_login_share.go in
	// cache), estimated like the cells: with the store's mean entry.
	sources := laneSources(parts)
	l.mu.Lock()
	mem, entries, avg := l.admit()
	cells, bodies := int64(l.reserved+len(parts)), int64(l.sources+sources)
	if (cells+bodies)*avg > mem || cells > entries {
		l.mu.Unlock()
		laneRejected.Add(1)
		return // more than the store or the process can hold: the engine path
	}
	// Owned before the engine's own hook can drain it.
	cache.SetFirstLoginLaneOwned(key, true)
	l.inLane[key] = struct{}{}
	l.reserved += len(parts)
	l.sources += sources
	l.workers++
	laneEnqueued.Add(1)
	go l.work(&laneJob{id: id, key: key, reserve: len(parts), sources: sources, enqueued: laneClock()})
	l.mu.Unlock()
}

// work is one job's goroutine, from the sign-in to the class's release.
func (l *firstLoginLane) work(job *laneJob) {
	if l.ctx.Err() == nil {
		l.run(job)
	}
	l.mu.Lock()
	l.workers--
	l.reserved -= job.reserve
	l.sources -= job.sources
	delete(l.inLane, job.key)
	l.mu.Unlock()
}

func (l *firstLoginLane) run(job *laneJob) {
	laneStarted.Add(1)
	laneRunning.Add(1)
	defer laneRunning.Add(-1)

	ctx, endWork := workclass.Begin(l.ctx, workclass.Prewarm)
	defer endWork()
	ctx = cache.WithPrewarmScope(ctx, "first-login")

	// #1718 — a key is CLAIMED as soon as an answer names its unit, and every exit of
	// this job ends every claim it still holds (first_login_lane_claims.go).
	claims := newLaneClaims(job.enqueued)
	defer claims.releaseAll()
	ctx = withLaneClaims(ctx, claims)
	// What a RESTAction answers this person is computed once, for the job and for their own
	// requests while it runs (cache/first_login_share.go). It ends after the last unit.
	share := cache.OpenFirstLoginShare(job.id.Username, job.id.Groups)
	defer share.Close()
	ctx = cache.WithFirstLoginShare(ctx, share)
	// #1849 — the job's units are built concurrently in the lane's unit slots
	// (first_login_lane_units.go). Every exit cuts what is still running and
	// waits for it, before the claims are released (defers run last-in first).
	ctx, cancel := context.WithCancel(ctx)
	all := newLaneUnitSet(ctx, l, l.deps)
	defer func() { cancel(); all.drain() }()
	ctx = withLaneUnitSet(ctx, all)

	var home, unclaimed atomic.Bool
	claimed := func(units []navWidgetEntry) []reseedRequest {
		if err := claims.claim(ctx, l.deps, job.id, units); err != nil {
			unclaimed.Store(true)
			return nil
		}
		return laneRequestsFn(job.id, units)
	}
	runs := all.follow(ctx, claimed(laneFrame(l.deps.navHarv)), func(uctx context.Context, req reseedRequest) []reseedRequest {
		if !req.isWidget {
			return nil // a RESTAction names nothing
		}
		obj, err := laneAnswerFn(uctx, l.deps, job.id, req.widget)
		if err != nil {
			return nil // no answer names nothing: the person's own request finds out
		}
		next, menu := laneNext(uctx, l.deps.navHarv, obj)
		if menu && len(next) > 0 {
			home.Store(true)
		}
		return claimed(next)
	})
	all.wait() // a unit's panic is raised again here, past every unit's end
	if !home.Load() {
		laneHomeUnresolved.Add(1)
	}
	built, failed := 0, unclaimed.Load() || ctx.Err() != nil // a job that was cut is not complete
	for _, o := range runs {
		if o.r.err != nil {
			failed = true
			if ctx.Err() != nil {
				continue
			}
			slog.WarnContext(ctx, "prewarm.first_login_lane.unit_error",
				slog.String("subsystem", "cache"),
				// No class label and no error text: a resolve error can name the
				// requester. The unit is the widget coordinate; the class is handed back.
				slog.String("target", reseedTargetLabel(o.req)),
				slog.String("reason", "unit_build_failed"),
			)
			continue
		}
		built++
		laneUnits.Add(1)
	}
	if len(runs) == 0 && !unclaimed.Load() {
		cache.NoteFirstLoginLane(cache.LaneLandingEmpty)
	}
	// Released BEFORE handed back or completed is counted, so an observer of the count
	// sees the class released. The engine seeds the rest of the class, and on a failure
	// the landing set too.
	laneHandBackFn(job.key)
	if failed || len(runs) == 0 {
		laneHandedBack.Add(1)
		return
	}
	laneCompleted.Add(1)
	laneSecretToComplete.observe(laneClock().Sub(job.enqueued))
	slog.Info("prewarm.first_login_lane.done",
		slog.String("subsystem", "cache"),
		slog.Int("landing_units", len(runs)),
		slog.Bool("home_page", home.Load()),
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
	laneRejected         atomic.Uint64 // refused at admission (laneStoreRoom)
	laneNoUnits          atomic.Uint64 // refused: no declared shell harvested yet
	laneHomeUnresolved   atomic.Uint64 // built the frame only: no menu named a home page for the class
	laneNavUnknown       atomic.Uint64 // the walk never resolved a widget of the frame: the reservation covers what is known
	laneUnits            atomic.Uint64
	laneRunning          atomic.Int64
	laneSecretToComplete = newSecondsHistogram()
	// #1718 — Secret to the first landing unit built.
	laneSecretToFirstUnit = newSecondsHistogram()
	laneMetricsOnce       sync.Once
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
		pub("home_unresolved_total", func() any { return laneHomeUnresolved.Load() })
		pub("nav_boundary_unknown_total", func() any { return laneNavUnknown.Load() })
		pub("units_total", func() any { return laneUnits.Load() })
		pub("running", func() any { return laneRunning.Load() })
		pub("units_in_flight", func() any { return laneUnitsInFlight.Load() })
		pub("queue_depth", func() any {
			l.mu.Lock()
			defer l.mu.Unlock()
			return len(l.unitWaiters)
		})
		pub("secret_to_complete_seconds", func() any { return laneSecretToComplete.snapshot() })
		pub("secret_to_first_unit_seconds", func() any { return laneSecretToFirstUnit.snapshot() })
	})
}

func resetFirstLoginLaneMetricsForTest() {
	laneEnqueued.Store(0)
	laneStarted.Store(0)
	laneCompleted.Store(0)
	laneHandedBack.Store(0)
	laneRejected.Store(0)
	laneNoUnits.Store(0)
	laneHomeUnresolved.Store(0)
	laneNavUnknown.Store(0)
	laneUnits.Store(0)
	laneRunning.Store(0)
	laneSecretToComplete.reset()
	laneSecretToFirstUnit.reset()
	cache.ResetFirstLoginLaneStatsForTest()
}
