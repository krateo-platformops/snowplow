// refresher.go — Ship C (0.30.112): the runtime L1 resolved-output
// cache refresher, rebuilt on a client-go workqueue.
//
// The dep tracker dirty-marks an L1 key (OnAdd/OnUpdate -> refreshHook)
// when an informer event invalidates the resolved output. The refresher
// is the worker pool that drains those dirty-marks and RE-RESOLVES the
// entry — never evicts (feedback_l1_invalidation_delete_only.md: UPDATE
// uses stale-while-revalidate).
//
// QUEUE FOUNDATION (Ship C — replaces the 0.30.8 hand-rolled
// enqueueCh + inFlight + dedupWindow):
//
//   * workqueue.NewTypedRateLimitingQueue[string] backed by a
//     NewTypedItemExponentialFailureRateLimiter[string] (base/max delay
//     from the env knobs). The queue gives us, for free, the three
//     properties the hand-rolled version lacked or got wrong:
//       - idempotent dedup: Add(key) of an already-queued key is a
//         no-op — M rapid dirty-marks of one key coalesce to one
//         processing;
//       - NEVER drops: the queue is unbounded; a burst past any buffer
//         is queued, not dropped (the F-drop falsifier);
//       - bounded exponential-backoff retry: AddRateLimited re-enqueues
//         a failed key after an exponentially-growing delay; Forget
//         stops the backoff once it succeeds (the F-backoff falsifier).
//
//   * N workers (RESOLVED_CACHE_REFRESHER_PARALLELISM) each run
//     wait.UntilWithContext(processNext): Get -> process -> Done; on
//     success Forget, on error AddRateLimited.
//
//   * ShutDown() on ctx-cancel drains the workers cleanly — Get returns
//     shutdown=true, the worker loop returns, no goroutine leak.
//
// Lifecycle: one pool launched at process start by StartRefresher
// (after ResolvedCache() is built and after the dispatchers register
// their RefreshFuncs). Exits on context cancellation or StopRefresher.

package cache

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"

	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

// Refresher env knobs. The base/max backoff delays drive the
// exponential-failure rate limiter; parallelism sizes the worker pool.
const (
	envRefresherParallelism = "RESOLVED_CACHE_REFRESHER_PARALLELISM"
	envRefresherBaseDelayMS = "RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS"
	envRefresherMaxDelayMS  = "RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS"

	defaultRefresherParallelism = 4
	// Exponential-failure backoff: first retry after baseDelay, doubling
	// each requeue, capped at maxDelay. 500ms -> 1s -> 2s -> ... -> 60s.
	defaultRefresherBaseDelayMS = 500
	defaultRefresherMaxDelayMS  = 60_000

	// refresherYieldMaxParked caps how long one refresh admission
	// (admitRefresh, refresher_admission.go) can wait before it proceeds
	// anyway. #1571: since admission is by cores and event-woken, a wait this
	// long means customers held every core for 5 s, or a customer-inflight
	// counter that never drops: it is the defense-in-depth guard against the
	// latter (the refresher proceeds regardless, counted capped_total), no
	// longer a wait the yield normally runs into. 5s per PM verdict C2.
	refresherYieldMaxParked = 5 * time.Second

	// maxRefreshRequeues caps how many times a single key may be
	// re-enqueued via AddRateLimited before the refresher gives up on it
	// (Ship 0.30.113 Part A — the poison-pill bound). This is the standard
	// client-go controller idiom: a key whose handler keeps failing is
	// almost always a DETERMINISTIC failure (a deleted CR, a malformed
	// spec, a missing dependency) — re-enqueuing it forever just spins the
	// worker pool with no chance of success. Once NumRequeues exceeds the
	// cap, the key is Forgotten and DROPPED: the entry falls back to its
	// TTL outer-net (no resurrection, no spin). The bound is GENERAL — it
	// is not specific to any one handler kind or failure; it protects
	// against ANY future deterministic refresh failure.
	maxRefreshRequeues = 5
)

// customerInflightHook is the BOOLEAN customer signal: true means "customers
// hold every core". #1571 — production installs the COUNT instead
// (SetCustomerDemandHook, refresher_admission.go), which takes precedence; the
// boolean stays for tests that model a customer burst as on/off. A test that
// flips it calls NoteCustomerDemandChanged, as the production bracket does on
// every request end (admission is event-woken, never polled).
//
// Nil-default behaviour: with neither hook set (unit tests, cache-off
// production) the refresher is never held — byte-identical to the
// pre-Ship-#98 path. The hooks are the ONE seam between cache and dispatchers;
// the cache package cannot import dispatchers (cycle).
var (
	customerInflightHookMu sync.RWMutex
	customerInflightHook   func() bool
)

// SetCustomerInflightHook injects the boolean customer signal (see
// customerInflightHook). Safe to call multiple times (the latest wins). Passing
// nil clears it. It wakes waiting refreshes to re-read the signal.
func SetCustomerInflightHook(fn func() bool) {
	customerInflightHookMu.Lock()
	customerInflightHook = fn
	customerInflightHookMu.Unlock()
	NoteCustomerDemandChanged()
}

// RefreshFunc is the callback the cache package invokes on a refresh.
// It MUST re-resolve the entry described by inputs and Put the fresh
// bytes back into the L1 store under the same cache key. The cache
// package supplies the matching key string for convenience.
//
// Implementations live in `internal/handlers/dispatchers` (one per
// handlerKind). A non-nil error makes the refresher requeue the key
// with exponential backoff; nil makes it Forget the key.
type RefreshFunc func(ctx context.Context, key string, inputs ResolvedKeyInputs) error

// runRefreshFunc runs one refresh: fn under the refresher's scope (#988). A
// refresh is a resolve origin, so it is scoped like a /call and its context
// carries the resolve marker; the scope is stamped here, where every refresh
// starts — a dequeued key (processOne) and a stale dependent's replace
// (RunRefreshNow) — so no refresh runs unscoped.
func runRefreshFunc(ctx context.Context, fn RefreshFunc, key string, inputs ResolvedKeyInputs) error {
	return fn(WithFallthroughScope(ctx, ScopeRefresher), key, inputs)
}

// refresher is the singleton worker pool. Constructed lazily by
// StartRefresher; one per process.
type refresher struct {
	parallelism int

	// narrowAudit (#603 PR-2 SHADOW, deps_list_interest_audit.go) is the
	// would-change audit: per key, whether every enqueue since the last
	// accepted refresh Put was a would-avoid mark.
	narrowAudit narrowAudit

	// queue is the rate-limiting workqueue. Add(key) is idempotent
	// dedup; AddRateLimited(key) re-enqueues with exponential backoff;
	// the queue is unbounded so a dirty-mark is NEVER dropped.
	queue workqueue.TypedRateLimitingInterface[string]

	// Path 3.2 / 0.30.218 — TWO-TIER PRIORITY QUEUE for cluster_list cell
	// refresh. clusterListQueue is the HIGH-PRIORITY tier: cluster_list
	// apistage cells (identity-free, cluster-scope LIST envelopes of size
	// 30-174 MiB on the prod cluster) refresh through this queue. The
	// worker's processNext drains clusterListQueue FIRST when non-empty,
	// then falls back to the normal queue. Mirrors the prewarm engine's
	// priority-scope drain pattern (prewarm_engine.go:280-303). The
	// rationale: cluster_list cells are FEW (~10-15 distinct GVRs) but
	// EXPENSIVE per refresh (~2-3s each), and a stale cluster_list cell
	// affects EVERY broad-RBAC user; per-user cells are MANY but CHEAP
	// per refresh (~50-100ms) and only affect one user at a time. The
	// two-tier discipline ensures cluster_list cells get fresh ahead of
	// the long per-user tail under a CRUD storm.
	//
	// Customer-priority invariant PRESERVED — admitRefresh is called
	// BEFORE the handler regardless of which queue the key was drawn from
	// (see processNext below). The two-tier discipline is INSIDE
	// processNext's source selection, ORTHOGONAL to the customer-yield
	// gate.
	//
	// Same rate-limiter wiring as `queue` — exponential-failure backoff,
	// idempotent dedup, unbounded so a dirty-mark is NEVER dropped.
	//
	// #2018 — the iterator collapse and its boot pre-warm, the two production
	// callers that registered keys here, are gone. The pre-warm had registered the
	// list of every namespace for every literal list path, iterator or not, so those
	// lists went before the normal tier. The tier is empty now, and they wait in the
	// normal queue like any other key.
	clusterListQueue workqueue.TypedRateLimitingInterface[string]

	// clusterListKeys is the set of L1 keys known to belong to the
	// cluster_list cell tier. Populated by RegisterClusterListKey and
	// EnqueueClusterListRefresh, which no production code calls (#2018). The
	// dep-tracker SetRefreshHook callback consults this set to decide
	// whether a dirty-marked key should go to clusterListQueue
	// (high-priority tier) or the normal queue.
	//
	// Concurrency: sync.Map — read-mostly. Cluster_list cell cardinality
	// is bounded (~10-15 GVRs at 50K prod scale) so contention is trivial.
	clusterListKeys sync.Map

	// viewedQueue — #765: the VIEWED tier (refresher_viewed.go). A dirty-marked
	// key with an armed /refreshes subscription is queued here and drained
	// before both other tiers; promotedKeys marks keys a tab armed while they
	// waited in another tier (the exactly-once skip); viewed are its counters.
	viewedQueue  workqueue.TypedRateLimitingInterface[string]
	promotedKeys sync.Map
	viewed       viewedTierStats

	// #1570 — each side's floored keys, released at the due time their side's
	// CURRENT backlog gives (refresher_floor_deferral.go).
	viewedDeferral, unviewedDeferral *floorDeferral

	// #799 B1 — priorityGetMu makes a priority tier's Len()>0 probe and its Get
	// one step. B2 — inFlightKeys: the keys a worker is re-resolving now (value:
	// a dequeue of it from another tier was deferred and must be re-added).
	priorityGetMu sync.Mutex
	// #799 fix 2 — viewedActive: workers in viewed-tier work now (guarded by
	// priorityGetMu); lastViewed: the last priority dequeue was viewed (p=1
	// alternation; cleared by any cluster_list or normal-tier dequeue — not by
	// the wake key, which is not a turn, #1069).
	viewedActive int
	lastViewed   atomic.Bool
	// #1069 — the mirror reservation (refresher_viewed.go nextDequeue):
	// unviewedActive counts workers holding a NON-viewed slot (normal or
	// cluster_list work, or blocked in the normal tier's Get), at most
	// parallelism−1, so one worker is always free for viewed work.
	// reserveWaiting counts workers parked on reserveCond (L = priorityGetMu)
	// for viewed work and not yet signalled; both guarded by priorityGetMu.
	unviewedActive int
	// normalGetBlocked: workers inside the normal tier's Get (#1069): the only
	// ones a wake key can reach.
	normalGetBlocked int
	reserveWaiting   int
	// reserveStopped: the pool is shutting down. Set by wakeReservedOnShutdown in
	// the same priorityGetMu section as its Broadcast, and read by the park's
	// check under that lock, so a worker can never park past a shutdown.
	reserveStopped bool
	reserveCond    sync.Cond
	inFlightMu     sync.Mutex
	inFlightKeys   map[string]bool

	// work (#930) counts the keys queued or in a worker's hands across every
	// tier (refresher_quiescence.go).
	work *refresherWorkCount

	// #1070 — per tier, when each queued key was inserted: the start of its
	// wait for a worker (refresh_cycle.go). Measurement only.
	normalStamps, clusterListStamps, viewedStamps *enqueueStamps

	handlersMu sync.RWMutex
	handlers   map[string]RefreshFunc

	// triggerGVRByKey carries the GVR whose dirty-mark enqueued each key
	// (R1 Layer 1). The SetRefreshHook callback stores key→trigger-GVR
	// before the queue.Add; processNext loads+deletes it at dequeue and
	// stamps WithRefreshTriggerGVR on the re-resolve ctx so
	// apistageContentServe force-misses a content entry keyed on that GVR.
	// A key present in the queue but ABSENT here (e.g. a self-enqueue, or
	// a value overwritten by a later dirty-mark before dequeue) simply
	// carries no trigger GVR — the re-resolve then behaves exactly as
	// pre-R1 (no forced miss). Last-write-wins on concurrent re-marks of
	// the same key is acceptable: any of the dirtying GVRs is a valid
	// force-miss target, and the rate-floor/dedup already collapses the
	// re-marks to one re-resolve. sync.Map: write-on-enqueue,
	// delete-on-dequeue, bounded by the in-flight key set.
	triggerGVRByKey sync.Map

	// Falsifier counters (atomic).
	enqueueTotal        atomic.Uint64
	completedTotal      atomic.Uint64
	failedTotal         atomic.Uint64
	retriedTotal        atomic.Uint64 // keys re-enqueued via AddRateLimited
	droppedTotal        atomic.Uint64 // keys dropped after exceeding maxRefreshRequeues
	skippedNoEntryTotal atomic.Uint64
	skippedNoHandler    atomic.Uint64

	// Task #321 (#318-R1a) — rate-floor falsifier counter. flooredTotal
	// ticks every time the dequeue-side floor gate DEFERS a key (entry
	// younger than the floor): Forget + the side's floored set + return,
	// instead of re-resolving now. THE primary falsifier readout — under
	// the install storm completed_total collapses while flooredTotal rises.
	//
	// ACCOUNTING (PM gate condition C1): flooredTotal counts EVERY floored
	// re-cycle — including the bounded immediate-repush re-cycles when a
	// concurrent re-mark sets the dirty bit during a floored dequeue (Done
	// re-pushes, the key re-dequeues inside the floor and is floored again
	// without a re-resolve). So flooredTotal EXCEEDS the completed-collapse
	// delta (old completed − new completed); it is NOT equal to it. GREEN =
	// completed_total collapses AND flooredTotal > 0 and rising. Do NOT
	// equate flooredTotal to the collapse delta.
	flooredTotal atomic.Uint64

	// Ship 0.30.120 layer (b) — error-aware Put-gate counter.
	// refresherSkippedStageError counts L1 Puts the error-aware gate
	// declined because a stage error was observed during the refresh
	// re-resolve (a continueOnError'd failure — a genuine RBAC denial,
	// an apiserver fault). The prior good entry is kept; TTL is the
	// outer net.
	//
	// (The Ship 0.30.120 layer-(a) refresherSkippedExportJwt counter was
	// REMOVED at Ship 0.30.123 (#155) — in-process nested /call resolves
	// an exportJwt loopback stage correctly, so the layer-(a) skip-to-TTL
	// net is obsolete. Layer (b) stays as the general backstop.)
	refresherSkippedStageError atomic.Uint64

	// 1.12.5 / #187 (i) — selfNotFoundEvict counts entries EVICTED because
	// the refresh re-fetch of the entry's OWN object came back with a
	// definite apiserver 404. Pre-1.12.5 that 404 was flattened to a
	// string, requeued five times and then dropped (refresh_dropped) with
	// the stale body still resident until the 1h TTL — the mechanism the
	// portal actually felt in #187. Non-zero here is NORMAL on a cluster
	// that deletes CRs; it is the healthy counterpart of the
	// refresh_dropped lines it replaces.
	selfNotFoundEvict atomic.Uint64

	// External-no-cache (proposal 2026-06-22) — external-touched Put-gate
	// counter. externalSkippedPut counts L1 Puts declined because the
	// resolve reached the live external fetch (httpFetchAllowingNonJSON),
	// which has no informer/dep edge to invalidate it. Process-wide
	// falsifier for "did the external gate fire?"; read via
	// ExternalSkippedPut(), bumped via BumpExternalSkippedPut() at each of
	// the 5 Put surfaces.
	externalSkippedPut atomic.Uint64

	// Ship #98 / 0.30.215 — customer-priority yield falsifier counter.
	// yieldedTotal ticks every time a worker spent at least one yield-poll
	// parked in admitRefresh waiting for the customer-inflight signal
	// to clear. cappedTotal ticks when admitRefresh hit
	// refresherYieldMaxParked and proceeded anyway (the defense-in-depth
	// bound). These two counters are the post-deploy mechanism-gate
	// evidence: if yieldedTotal stays 0 under burst the hook is broken; if
	// cappedTotal climbs the customer-inflight signal is leaking
	// (never-decrementing counter or a true sustained-burst pathological
	// case).
	yieldedTotal atomic.Uint64
	cappedTotal  atomic.Uint64

	// Path 3.2 / 0.30.218 — two-tier queue falsifier counters.
	// clusterListEnqueueTotal ticks every Enqueue into clusterListQueue;
	// clusterListCompletedTotal ticks every successful drain of
	// clusterListQueue. Used by AC-P3.2.5 (cluster_list cell refresh
	// within 30s) and AC-P3.2.13 (per-user tier non-starvation under
	// sustained burst). Per-tier observability is mandatory because the
	// dominant residual risk is tier-skew — the two counters let us
	// distinguish "high-priority tier starves low-priority tier" from
	// "both tiers progress in proportion".
	clusterListEnqueueTotal   atomic.Uint64
	clusterListCompletedTotal atomic.Uint64
	// normalCompletedTotal ticks every successful drain of the normal tier:
	// with the viewed (viewed.completed) and cluster_list counts it splits
	// completed by tier, so a paired run can see each tier progress in every
	// interval (#1085's run-22 bars). It only counts.
	normalCompletedTotal atomic.Uint64

	startedOnce sync.Once
	stopOnce    sync.Once
	// workersWG lets test cleanup block until every worker goroutine
	// has actually exited (Get returned shutdown).
	workersWG sync.WaitGroup

	// #386 M1 — streaming p95 of the REAL resolve latency: the registered
	// re-resolve+Put handler fn() in processOne, timed ONLY on the ok=true path
	// AFTER admitRefresh returns (so the dequeue, the customer-priority park,
	// the skipped_no_entry/no_handler skips and the rate-floor defer never reach
	// it). resolveLatencyMu serializes the P² estimator across the worker pool.
	// The estimate is a DIAGNOSTIC sizing input (snowplow_resolve_latency_p95_ms,
	// #384/#365), deliberately kept OUTSIDE the C7-tagged refresherStats family so
	// it stays expvar-only — M1 is not an OTLP detector.
	resolveLatencyMu sync.Mutex
	resolveLatency   *p2Quantile

	// #354 P3 — firstDirtyAt: l1Key → *dirtyStamp, the open invalidation→fresh
	// window of each RESIDENT dirty-marked key (dirty_window.go). Bounded by the
	// resident key set: written only on onDirtyMark's resident branch, deleted by
	// every store removal and by the dequeue that closes the window.
	dirty      sync.Map
	dirtyStats *dirtyWindowStats

	// #354 P3 (D) — wall time spent parked in admitRefresh, from the first
	// park to release (a capped exit included), in nanoseconds; published as
	// parked_ms.
	parkedNanos atomic.Uint64
}

var (
	// refresherInstance is the process-wide singleton, stored ONCE by
	// refresherSingleton and read WITHOUT constructing by refresherPeek.
	// An atomic pointer (1.12.6 C7 / #203): the telemetry surfaces
	// (/debug/vars, the OTLP callback) read it concurrently with the first
	// enqueue's construction, and a plain pointer read there is the B1 race.
	refresherInstance atomic.Pointer[refresher]
	refresherInit     sync.Once
)

// refresherPeek returns the singleton if it has been built and nil
// otherwise, WITHOUT constructing it. Every telemetry accessor reads through
// this (#203): a /debug/vars scrape or an OTLP collection on a cache-off pod
// must not build the two workqueues (and their waitingLoop goroutines) it is
// reporting on.
func refresherPeek() *refresher { return refresherInstance.Load() }

// refresherSingleton returns the process-wide refresher, constructing
// it lazily.
func refresherSingleton() *refresher {
	refresherInit.Do(func() {
		parallelism := positiveIntFromEnv(envRefresherParallelism, defaultRefresherParallelism)
		baseMS := positiveIntFromEnv(envRefresherBaseDelayMS, defaultRefresherBaseDelayMS)
		maxMS := positiveIntFromEnv(envRefresherMaxDelayMS, defaultRefresherMaxDelayMS)
		rl := workqueue.NewTypedItemExponentialFailureRateLimiter[string](
			time.Duration(baseMS)*time.Millisecond,
			time.Duration(maxMS)*time.Millisecond,
		)
		// Path 3.2 — separate rate limiter instance for the cluster_list tier
		// so per-key NumRequeues counts do not leak between tiers (a
		// per-user cell's retry history must not affect a cluster_list
		// cell's retry budget and vice versa).
		clRL := workqueue.NewTypedItemExponentialFailureRateLimiter[string](
			time.Duration(baseMS)*time.Millisecond,
			time.Duration(maxMS)*time.Millisecond,
		)
		// #765 — the viewed tier keeps its own retry history too.
		vRL := workqueue.NewTypedItemExponentialFailureRateLimiter[string](
			time.Duration(baseMS)*time.Millisecond,
			time.Duration(maxMS)*time.Millisecond,
		)
		// #930 — every tier counts its outstanding work into one total
		// (refresher_quiescence.go).
		work := newRefresherWorkCount()
		// #1070 — each tier stamps its inserts (the wait for a worker).
		normalStamps, clStamps, vStamps := &enqueueStamps{}, &enqueueStamps{}, &enqueueStamps{}
		r := &refresher{
			parallelism:       parallelism,
			work:              work,
			normalStamps:      normalStamps,
			clusterListStamps: clStamps,
			viewedStamps:      vStamps,
			inFlightKeys:      map[string]bool{},
			handlers:          map[string]RefreshFunc{},
			resolveLatency:    newP2Quantile(0.95),
			dirtyStats:        newDirtyWindowStats(),
		}
		r.reserveCond.L = &r.priorityGetMu // #1069 — the reserved worker's park
		// #1069 — the normal tier's shutdown also releases a parked reserved worker.
		r.queue = newRefresherTierQueue("refresher_normal", rl, work, normalStamps, func(q workqueue.TypedInterface[string]) workqueue.TypedInterface[string] {
			return &shutdownNotifyingQueue{TypedInterface: q, onShutDown: r.wakeReservedOnShutdown}
		})
		r.viewedQueue = newPriorityTierQueue("refresher_viewed", vRL, r.wakeViewed, work, vStamps)
		r.clusterListQueue = newPriorityTierQueue("refresher_cluster_list", clRL, r.wakeClusterList, work, clStamps)
		r.viewedDeferral = newFloorDeferral(r, tierViewed)
		r.unviewedDeferral = newFloorDeferral(r, tierNormal)
		refresherInstance.Store(r)
	})
	return refresherInstance.Load()
}

// rateFloor is the per-key re-resolve RATE-FLOOR of the cell entry: how long
// after its last successful Put the cell may be re-resolved again. A floor <= 0
// disables the gate (the caller's `floor > 0` guard).
//
// #1570 — THE FLOOR IS THE CELL'S OWN LAST RECOMPUTE TIME (entry.RefreshCost,
// stamped by the refresher terminal Put: from the worker's start of that
// refresh to its accepted Put). Task #321 (#318-R1a) introduced the floor to
// collapse the install-churn storm's repeated within-wave re-marks of an
// EXPENSIVE cluster-LIST cell (R1 trace: 141,381 redundant re-resolves driven by
// ~28 configmap events) into one re-resolve per window, and did it with one
// fixed 2 s for every cell. Bench run 30 measured what that costs a cheap cell a
// viewer watches: the probe list cell recomputes in 4–21 ms, and a change that
// landed within 2 s of its previous refresh waited out the rest of the 2 s
// (median 0.9–1.8 s for the exposed samples; the p95 rank of list_dep@10).
//
// THE BACKLOG IT WAITS BEHIND (#1570 v2, the split test on the build VM). With
// the floor equal to the cost alone, an expensive cell under backlog was never
// floored (its queue wait already exceeded its cost): the workers re-resolved
// the expensive cells back to back while cheap cells waited behind them (normal
// tier wait 55–67 ms → 1.7–1.8 s; cheap no-Put refreshes 21/s → 0.6/s). So the
// cost is charged against the backlog of the side of the pool that serves the
// cell:
//
//	floor = RefreshCost × max(1, K/S)
//
// S is the workers that side may hold (the #1069 reservation: viewed work and
// unviewed work each at most parallelism−1, 1 with one worker); K is the keys
// that side is serving now (its tiers' queued keys plus the keys in its
// workers' hands), read at this dequeue (backlogShare). K keys share S workers,
// so a cell that runs at most once per RefreshCost×K/S takes no more than its
// equal share of worker time. With no backlog (K ≤ S) the floor is the cell's
// own cost: one cell keeps at most HALF of one worker busy. A cheap cell's floor
// scales with its tiny cost, so cheap cells are never held; an expensive one
// backs off in proportion to the cells waiting behind it. No constant and no env
// knob: the bound is each cell's measured work and the live backlog.
//
// A CELL WITH NO RECORDED TIME (RefreshCost 0: filled by a customer read, the
// boot seed, a direct D2 refill or any other write that is not a timed refresh)
// has no floor, so its first refresh runs at once. That first refresh is
// bounded by what already bounds every key: the workqueue runs ONE re-resolve of
// a key at a time and folds every mark that lands meanwhile into one re-run
// (client-go queue.go: the dirty set, re-pushed at Done). It records its cost,
// and that floors the next one. No number is invented for the unknown case,
// because the first refresh IS the measurement.
//
// THE WAIT FOLLOWS THE LIVE BACKLOG. K is read again for as long as the key
// waits: the floored key is held in its side's set (refresher_floor_deferral.go)
// and released once CreatedAt + RefreshCost × max(1, K_now/S) has passed,
// re-evaluated at every end of a key's work on that side and at the soonest due
// time. A cell floored at a burst's peak is released as the burst drains, not
// after the peak's wait.
//
// LOSSLESS, unchanged from #321: the floored branch never drops a dirty mark.
// The set releases every key through the idempotent base Add, and the
// workqueue's Done re-pushes any mark that arrived during processing (queue.go),
// so the FINAL state change inside the floor still re-resolves at expiry,
// against the latest cluster state.
//
// The only other source is the TEST-ONLY fixed override
// (SetRefresherRateFloorForTest), for arms that need a deterministic deferral
// or none. Nothing in production sets it.
func (r *refresher) rateFloor(entry *ResolvedEntry, tier refreshTier) time.Duration {
	if d := refresherFloorOverride.Load(); d != nil {
		return *d
	}
	if entry == nil || entry.RefreshCost <= 0 {
		return 0
	}
	k, s := r.backlogShare(tier)
	return floorFor(entry.RefreshCost, k, s)
}

// backlogShare is the backlog of the side of the pool that serves tier: k keys
// it is serving now (queued on its tiers plus held by its workers in a job) and
// s workers it may hold. Read under priorityGetMu, where both are kept.
func (r *refresher) backlogShare(tier refreshTier) (k, s int) {
	r.priorityGetMu.Lock()
	defer r.priorityGetMu.Unlock()
	s = max(r.parallelism-1, 1)
	if tier == tierViewed {
		if r.viewedQueue != nil {
			k = r.viewedQueue.Len()
		}
		return k + r.viewedActive, s
	}
	k = r.queue.Len()
	if r.clusterListQueue != nil {
		k += r.clusterListQueue.Len()
	}
	// unviewedActive counts the workers blocked in the normal Get too; those
	// hold a slot but no key.
	return k + r.unviewedActive - r.normalGetBlocked, s
}

// refresherFloorOverride is the TEST-ONLY fixed floor (SetRefresherRateFloorForTest).
// nil (always, in production) means the cell's own cost (rateFloor).
var refresherFloorOverride atomic.Pointer[time.Duration]

// SetRefresherRateFloorForTest pins the refresher's per-key floor to a fixed
// number of seconds: "0" (or a negative or unparseable value) disables it, ""
// restores the production rule (the cell's own cost). It returns the restore;
// t.Cleanup it. TEST-ONLY: nothing in production calls it.
func SetRefresherRateFloorForTest(seconds string) (restore func()) {
	prev := refresherFloorOverride.Load()
	if seconds == "" {
		refresherFloorOverride.Store(nil)
	} else {
		n, err := strconv.ParseInt(seconds, 10, 64)
		if err != nil || n < 0 {
			n = 0
		}
		d := time.Duration(n) * time.Second
		refresherFloorOverride.Store(&d)
	}
	return func() { refresherFloorOverride.Store(prev) }
}

// RegisterRefreshFunc wires a refresh handler for handlerKind ("restactions",
// "widgets"). Safe to call multiple times; later calls replace the
// earlier wiring (used by tests + by hot-reload scenarios).
//
// MUST be called BEFORE StartRefresher so the worker pool sees a fully
// populated handler map on its first dequeue.
func RegisterRefreshFunc(handlerKind string, fn RefreshFunc) {
	r := refresherSingleton()
	r.handlersMu.Lock()
	r.handlers[handlerKind] = fn
	r.handlersMu.Unlock()
}

// mergeTriggerGVR adds gvr to l1Key's pending trigger SET (#375 B). The stored value is
// an IMMUTABLE []GVR replaced by CompareAndSwap, so a merge racing processNext's
// LoadAndDelete can never write into a set the dequeue already consumed (the CAS on the
// deleted key fails and the merge retries via LoadOrStore, starting a fresh set for the
// re-enqueued key). A zero GVR is kept as an entry marker but never force-misses. Bounded
// by the distinct GVRs that marked the key between two dequeues.
func (r *refresher) mergeTriggerGVR(l1Key string, gvr schema.GroupVersionResource) {
	if l1Key == "" {
		return
	}
	for {
		cur, loaded := r.triggerGVRByKey.LoadOrStore(l1Key, &triggerGVRSet{gvrs: []schema.GroupVersionResource{gvr}})
		if !loaded {
			return
		}
		var old []schema.GroupVersionResource
		switch v := cur.(type) {
		case *triggerGVRSet:
			old = v.gvrs
		case schema.GroupVersionResource:
			old = []schema.GroupVersionResource{v}
		}
		if containsGVR(old, gvr) {
			return
		}
		next := make([]schema.GroupVersionResource, len(old), len(old)+1)
		copy(next, old)
		next = append(next, gvr)
		// CAS on the (comparable) POINTER of the immutable set: fails if a concurrent
		// merge replaced it or processNext consumed it (LoadAndDelete) → retry.
		if r.triggerGVRByKey.CompareAndSwap(l1Key, cur, &triggerGVRSet{gvrs: next}) {
			return
		}
	}
}

// triggerGVRSet is the IMMUTABLE trigger set stored per key in triggerGVRByKey (#375
// B/C). Never mutated after publication — a merge publishes a new one by CAS.
type triggerGVRSet struct {
	gvrs []schema.GroupVersionResource
}

// StartRefresher launches the worker pool. Idempotent — repeated calls
// are no-ops (the second StartRefresher does NOT spawn more workers).
// The pool exits cleanly when ctx is canceled OR when StopRefresher is
// called (both ShutDown the queue).
func StartRefresher(ctx context.Context) {
	if !ResolvedCacheEnabled() {
		return
	}
	r := refresherSingleton()
	r.startedOnce.Do(func() {
		// Wire the dep tracker's dirty-mark hook to the queue. Add is
		// idempotent — repeat marks of one key coalesce; the queue is
		// unbounded — a mark is never dropped.
		//
		// Ship #91 / 0.30.211 — Lever C: for EVERY dirty-marked L1 key
		// also submit the key to the bounded async invalidator worker.
		// The worker's invalidate() walks the sliceability memo and
		// removes entries whose raKey matches; for non-RAFullList keys
		// the walk is a fast O(memo-size, ≤4096) scan that finds zero
		// matches — a no-op. We cannot gate on the L1 class here because
		// a stuck-false (Mode-3) RAFullList raKey has NO L1 entry by
		// construction (PutRAFullList is only called on the verdict=true
		// branch); the memo holds the entry, so we MUST consult the memo
		// directly, not the L1 store. The invalidator is non-blocking
		// (drop-on-full) so this never delays the refresher enqueue path.
		// #383 — a #375 remark carrying several moved GVRs reaches the refresher as
		// ONE multi-trigger call (enqueueRemark prefers it), so residency is decided
		// ONCE for the whole remark: merge every trigger + enqueue, or drop all of
		// them. The merge hook stays installed (residency-gated through the same
		// decision helper) only for a caller that still merges trigger by trigger.
		Deps().SetRefreshTriggerMergeHook(func(l1Key string, triggerGVR schema.GroupVersionResource) {
			if resident, _ := r.residentDecision(l1Key); resident {
				r.mergeTriggerGVR(l1Key, triggerGVR)
			}
		})
		Deps().SetRefreshHook(func(l1Key string, triggerGVR schema.GroupVersionResource) {
			r.onDirtyMark(l1Key, triggerGVR, nil)
		})
		// AFTER SetRefreshHook, which clears any multi-trigger hook (see there).
		Deps().SetRefreshMultiTriggerHook(r.onDirtyMark)

		for i := 0; i < r.parallelism; i++ {
			r.workersWG.Add(1)
			go func(id int) {
				defer r.workersWG.Done()
				// UntilWithContext re-invokes processNext until ctx is
				// done. processNext blocks in queue.Get, so the period
				// only matters after the queue ShutsDown (Get returns
				// immediately) — a small period keeps the post-shutdown
				// spin bounded; the loop exits on ctx.Done regardless.
				wait.UntilWithContext(ctx, func(c context.Context) {
					for r.processNext(c) {
					}
				}, time.Second)
			}(i)
		}

		// Shut the queues down when ctx is cancelled — Get unblocks on
		// both tiers, every worker's processNext returns false, the
		// loop ends.
		go func() {
			<-ctx.Done()
			r.queue.ShutDown()
			r.clusterListQueue.ShutDown()
			r.viewedQueue.ShutDown()
			r.stopFloorDeferrals()
		}()

		slog.Info("refresher.started",
			slog.String("subsystem", "cache"),
			slog.Int("parallelism", r.parallelism),
			slog.String("queue", "workqueue.RateLimiting"),
		)
	})
}

// StopRefresher shuts both queues down. Safe to call multiple times.
// Used by tests; production lets the context-cancel path drive shutdown.
func StopRefresher() {
	r := refresherSingleton()
	r.stopOnce.Do(func() {
		r.queue.ShutDown()
		r.clusterListQueue.ShutDown()
		r.viewedQueue.ShutDown()
		r.stopFloorDeferrals()
	})
}

// onDirtyMark is the refresher's dirty-mark hook (#383), for a plain dirty-mark (one
// trigger) and for a #375 remark (triggerGVR plus any earlier moved GVRs). Residency is
// decided ONCE per call: resident → merge every trigger + enqueue; not resident → drop the
// queue slot and the triggers. SubmitSliceabilityInvalidate fires either way.
func (r *refresher) onDirtyMark(l1Key string, triggerGVR schema.GroupVersionResource, earlier []schema.GroupVersionResource) {
	// #383 — DROP the queue slot for a key that is NOT resident in L1
	// (#374's side-effect-free Has). A non-resident key is a no-op at
	// processOne (skipped_no_entry), so its slot is pure occupancy. Safe
	// because of #375 (+ #408 for the boot carrier): a resolve in flight
	// across this dep change remarks the key at its accepted Put, through
	// THIS hook, after the Put commits, when the key IS resident. The dep's
	// bump (bumpCoordinateGen) precedes this fan-out, so a Put landing
	// between the check below and the drop still sees the dep moved.
	// The trigger-GVR store is gated with the enqueue: it is consumed only
	// by a dequeue, so storing it for a dropped key would orphan it.
	resident, cut := r.residentDecision(l1Key)
	if !resident {
		enqueueDroppedNonResident.Add(1)
		// SSI split (#91 Lever C) — see the invariant below.
		SubmitSliceabilityInvalidate(l1Key)
		// The key is a full list that left the store after a widget was cut from it. No
		// refresh of the list will follow, so its mark is passed on here.
		if cut {
			ResolvedCache().remarkCutsOf(l1Key)
		}
		return
	}
	// R1 Layer 1 — record the GVR whose dirty-mark enqueued this key
	// BEFORE the queue.Add, so processNext can stamp it on the
	// re-resolve ctx (dep-edge-equality force-miss). Last-write-wins
	// on concurrent re-marks (any dirtying GVR is a valid target);
	// an empty (zero) GVR is still stored — RefreshTriggerGVRFromContext
	// only matches a non-empty equality so a zero never force-misses.
	//
	// #375 B — MERGE into the key's trigger SET (was Store = last-write-
	// wins, which dropped an earlier mark's GVR: two marks with different
	// GVRs before dequeue force-missed only the later one).
	for _, g := range earlier {
		r.mergeTriggerGVR(l1Key, g)
	}
	r.mergeTriggerGVR(l1Key, triggerGVR)
	// #354 P3 — open the key's invalidation→fresh window (first mark wins). A
	// #375 remark reaches here through enqueueRemark, so it is a mark too. Not
	// on the drop branch above: a non-resident key has no cell to be stale.
	r.markDirty(l1Key, windowNow())
	// Path 3.2 / 0.30.218 — two-tier dispatch. If the key is a
	// registered cluster_list cell, route it to the
	// HIGH-PRIORITY tier; otherwise the normal tier. The
	// clusterListKeys set is empty in production (#2018).
	//
	// #765 — a key open on a page (an armed /refreshes subscription) goes to the
	// VIEWED tier, drained first. Checked AFTER markDirty: an arm racing this mark
	// either is seen here, or sees the window markDirty opened (promoteOnArm).
	r.routeDirty(l1Key, &r.viewed.routed)
	// #374/#375/#383 INVARIANT — the residency-gated enqueue-DROP (#383,
	// above) gates ONLY the trigger store + r.enqueue/enqueueClusterList;
	// SubmitSliceabilityInvalidate fires UNCONDITIONALLY for every
	// dirty-marked key (on the drop branch above and here). It is #91
	// Lever C: a stuck-false RAFullList raKey has NO L1 cell by
	// construction, so it is "non-resident" to the drop filter — but this
	// call is the ONLY thing that clears its stuck-false sliceability memo
	// on a backing change. Dropping it with the enqueue = #91 regression.
	SubmitSliceabilityInvalidate(l1Key)
}

// residentDecision is the ONE residency decision a dirty-mark makes (#383), reported to
// the test seam (refreshHookResidencyChecked) so an arm can count decisions and land a
// Put inside the decision→drop window. cut: the key is not resident, and widgets that were
// cut from it are (residentOrCut).
func (r *refresher) residentDecision(l1Key string) (resident, cut bool) {
	// No store (cache off): never drop on a missing store (the refresher does not run then).
	resident = true
	if c := ResolvedCache(); c != nil {
		resident, cut = c.residentOrCut(l1Key)
	}
	if fn := refreshHookResidencyChecked.Load(); fn != nil {
		(*fn)(l1Key, resident)
	}
	return resident, cut
}

// refreshTargetResident is the look at the end of a dequeue (#1972): is l1Key resident in the L1 store the
// refresher re-resolves against (ResolvedCache, the store processOne reads)? Has is
// #374's side-effect-free probe (no warmth, no lazy evict). No store (cache off) →
// true: never drop on a missing store (the refresher does not run cache-off anyway).
func refreshTargetResident(l1Key string) bool {
	c := ResolvedCache()
	return c == nil || c.Has(l1Key)
}

// enqueue adds l1Key to the workqueue. Add is idempotent: a key already
// queued (or being processed) is coalesced — never duplicated, never
// dropped. The counter ticks on every accepted enqueue call; dedup is
// invisible to it by design (the queue owns coalescing).
func (r *refresher) enqueue(l1Key string) {
	if l1Key == "" {
		return
	}
	r.onEnqueueAudit(l1Key) // #603 PR-2 SHADOW audit: a token, or a taint
	r.queue.Add(l1Key)
	r.enqueueTotal.Add(1)
}

// enqueueClusterList adds l1Key to the HIGH-PRIORITY cluster_list
// workqueue tier (Path 3.2 / 0.30.218). Same idempotent-dedup +
// unbounded contract as the normal tier; the only difference is the
// drain priority — processNext attempts clusterListQueue first.
//
// Callers MUST first register l1Key via RegisterClusterListKey so the
// dep-tracker dirty-mark hook also routes future dirty-marks of the
// same key to this tier (not just the immediate enqueue). The
// registration is the source-of-truth for tier membership; this method
// only schedules ONE refresh.
func (r *refresher) enqueueClusterList(l1Key string) {
	if l1Key == "" {
		return
	}
	r.onEnqueueAudit(l1Key) // #603 PR-2 SHADOW audit: a token, or a taint
	r.clusterListQueue.Add(l1Key)
	r.enqueueTotal.Add(1)
	r.clusterListEnqueueTotal.Add(1)
}

// RegisterClusterListKey marks l1Key as belonging to the cluster_list
// cell tier. The dep-tracker dirty-mark hook consults the registered
// set when deciding which tier to route a dirty-marked key to. Idempotent
// (sync.Map.Store of a struct{} sentinel) and read-mostly: reads happen on
// every dep-tracker dirty-mark. No production code calls it (#2018).
//
// Empty l1Key is a no-op. Path 3.2 / 0.30.218.
func RegisterClusterListKey(l1Key string) {
	if l1Key == "" {
		return
	}
	refresherSingleton().clusterListKeys.Store(l1Key, struct{}{})
}

// ClusterListKeyCountForTest returns how many L1 keys are registered in the
// cluster_list tier. A read never constructs the refresher. Cross-package
// test-only seam (#443 inertness arms); production code MUST NOT call it.
func ClusterListKeyCountForTest() int {
	r := refresherPeek()
	if r == nil {
		return 0
	}
	n := 0
	r.clusterListKeys.Range(func(_, _ any) bool { n++; return true })
	return n
}

// EnqueueClusterListRefresh schedules an L1 re-resolve via the
// HIGH-PRIORITY cluster_list tier. Path 3.2 / 0.30.218. No production code
// calls it (#2018).
//
// Also registers l1Key in the cluster_list tier (so future
// dep-tracker dirty-marks of the same key route here too). Idempotent
// + non-blocking; safe to call from any goroutine.
func EnqueueClusterListRefresh(l1Key string) {
	RegisterClusterListKey(l1Key)
	refresherSingleton().enqueueClusterList(l1Key)
}

// IsClusterListKey reports whether l1Key has been registered as a
// cluster_list cell. Read-only — used by tests and metrics. Path 3.2.
func IsClusterListKey(l1Key string) bool {
	_, ok := refresherSingleton().clusterListKeys.Load(l1Key)
	return ok
}

// EnqueueRefresh is the package-level enqueue entry point for callers
// OUTSIDE the deps/refresher wiring that want to schedule a re-resolve on
// the refresher's workqueue. Used by Ship #91 / 0.30.211 Lever A's TTL
// gate: when SliceabilityLookup observes a stuck-false memo entry that has
// aged past T_unverify, it asks the refresher to schedule an L1 re-resolve
// on the refresher's workqueue.
//
// For an EXISTING L1 entry this warms the cell ahead of the next /call
// (≈50-100ms hot re-resolve). For a stuck-false RAFullList raKey with NO
// L1 entry (PutRAFullList never fired on the verdict=false branch), the
// workqueue is a no-op: processOne does c.Get → ok=false →
// skippedNoEntryTotal++ → return. The next /call after worker-invalidate
// pays the cold first-sight cost on first reach. This is CORRECT:
// customer-priority preserved (the TTL-expired /call is fast on the
// cached false verdict); cold cost is bounded to ≤ retryCap × one unlucky
// /call per (raKey, cohort) per pod life.
//
// Idempotent (the workqueue coalesces) and non-blocking (Add is a no-op
// when the queue has shut down). Empty l1Key is a no-op.
//
// Cache-off: when ResolvedCacheEnabled() is false the refresher singleton
// is constructed but its worker pool is never started; Add still buffers
// keys in the unbounded queue but no worker will process them. Production
// only reaches this code from inside the cache package, which itself is
// gated on cache-on at the same Start* call site as the refresher — so
// the buffer-up-but-never-drain case does not arise in practice.
//
// Future ship hook: if Phase-6 data shows post-worker /call cold-tail is
// painful, consider reconstructing ResolvedKeyInputs from memo labels to
// enable refresher-driven L1 warm. Out of scope for #91.
func EnqueueRefresh(l1Key string) {
	refresherSingleton().enqueue(l1Key)
}

// processNext pulls one key, processes it, and reports whether the
// worker loop should continue (false once the queue has ShutDown).
//
//   - success: Forget(key) — clear the backoff — then Done(key).
//   - error, under the requeue cap: AddRateLimited(key) — requeue after
//     exponential backoff — then Done(key). The key WILL be retried.
//   - error, requeue cap exceeded: Forget(key) and DROP the key — then
//     Done(key). The key is NOT retried; the entry falls back to its TTL
//     outer-net. This is the Ship 0.30.113 Part A poison-pill bound — a
//     deterministic failure (one that can never succeed on retry) must
//     not re-enqueue forever and spin the worker pool.
//
// Done(key) is always called (deferred) so the queue can release the
// key for re-add; Forget/AddRateLimited only touch the rate limiter.
//
// Ship #98 / 0.30.215 — CUSTOMER PRIORITY YIELD. Before invoking the
// handler we cooperatively yield to any in-flight customer /call. The
// yield is bounded by refresherYieldMaxParked (5s) so a never-decrementing
// inflight counter cannot stall refresh forever. AC-98.12 (CRUD-to-
// completed Δt ≤ 10s under quiescent load) is the convergence falsifier.
//
// Path 3.2 / 0.30.218 — TWO-TIER PRIORITY DRAIN. The worker probes the
// HIGH-PRIORITY clusterListQueue FIRST (non-blocking Len() probe; a
// non-zero Len() means at least one key is queued, and the Get is then
// guaranteed to return promptly because the queue is non-empty AND
// workqueue.Get races safely across workers). On Len() == 0 (the steady
// state — cluster_list events are infrequent), the worker falls through
// to the blocking normal-tier Get. This preserves the prewarm engine's
// priority-scope drain shape (prewarm_engine.go:280-303) for the
// cluster_list cell tier while keeping the normal tier on the same
// blocking-Get path it had pre-Path-3.2.
//
// CORRECTNESS under concurrent workers: workqueue.Get is concurrency-safe
// (k8s.io/client-go/util/workqueue/queue.go) — if N workers race on a
// queue with M items, only min(N,M) get items, the rest block. A worker
// that probes Len()>0 then races into Get may lose to a peer (peer drains
// it first); the loser's Get blocks. That is a correctness wash — the
// loser still drains the next available item from EITHER tier on the
// next iteration. NO key is lost; the priority property is preserved
// (every cluster_list arrival wakes a worker blocked in the normal Get, #800, and
// a busy one probes the tier on its next iteration).
func (r *refresher) processNext(ctx context.Context) bool {
	// Source selection (refresher_viewed.go nextDequeue): the VIEWED tier first
	// (#765: cells open on a page), then cluster_list (Path 3.2), then the
	// blocking normal Get. #799 B1 — a priority tier's probe and its Get are ONE
	// step. #1069 — unviewed work never holds the last worker: a worker that may
	// take neither side's slot parks until viewed work arrives.
	key, tier, pick := r.nextDequeue()
	fromCL := tier == tierClusterList
	switch pick {
	case pickShutdown:
		return false
	case pickNormal:
		// Normal tier blocking Get, holding an unviewed slot. This is the
		// steady-state path: the cluster_list tier is empty in production (#2018).
		var shutdown bool
		key, shutdown = r.queue.Get()
		if shutdown {
			r.leftNormalGet(true)
			return false
		}
		if key == viewedWakeKey {
			// #765, #800 idle wake: back to the priority tiers; wake the next idle
			// worker while more keys wait there — for a viewed key only when the
			// reservation has a slot for it (#799 B3: re-adding with every slot full made the
			// reserved worker busy-spin on the wake key). The worker that frees a
			// slot re-probes the viewed tier itself. #1069 — the wake key is not a turn: lastViewed
			// stays as it was, so p=1 alternation counts only real dequeues.
			r.leftNormalGet(true)
			r.normalStamps.take(key) // #1070: the wake key is no refresh; drop its stamp
			r.queue.Done(key)
			r.wakeNextIdle()
			return true
		}
		r.leftNormalGet(false)    // the slot is held until this key's Done
		r.lastViewed.Store(false) // #799 fix 2: p=1 alternation
	}
	// #1070 — measurement only: the key's insert into this tier, taken at its
	// dequeue, so a re-add while it is processing stamps the next dequeue anew.
	enqueuedAt := r.tierStamps(tier).take(key)
	switch tier {
	case tierViewed:
		defer func() {
			// No wake here. The slot just freed, and a mark that landed while this
			// key was processing is re-queued by Done itself, not through Add; but
			// this worker goes straight back to nextDequeue, which probes the
			// viewed tier first with the slot it just released, so whatever waits
			// is taken by it (at p=1 after one other-tier turn, as alternation
			// rules). Waking another worker could only move that key to it.
			r.endViewed()
			r.viewedQueue.Done(key)
		}()
		r.viewed.dequeued.Add(1)
	case tierClusterList:
		defer func() {
			r.clusterListQueue.Done(key)
			r.endUnviewed() // #1069
		}()
	default:
		defer func() {
			r.queue.Done(key)
			r.endUnviewed() // #1069
		}()
	}
	// #765 — exactly once: a key whose triggers another tier's dequeue already
	// consumed has nothing left to do (refresher_viewed.go). Before the yield: a
	// no-op must not park a worker.
	if r.consumedElsewhere(key, tier) {
		switch tier {
		case tierViewed:
			r.viewedQueue.Forget(key)
		case tierClusterList:
			r.clusterListQueue.Forget(key)
		default:
			r.queue.Forget(key)
		}
		r.viewed.skippedConsumed.Add(1)
		return true
	}
	// #799 B2 — one re-resolve of a key at a time ACROSS tiers. The workqueue
	// only serialises a key within one tier; a key in flight on another tier is
	// not run here and keeps its trigger set, and the worker finishing it re-adds
	// it (refresher_viewed.go claimInFlight / releaseInFlight).
	if !r.claimInFlight(key) {
		return true
	}
	defer r.releaseInFlight(key)
	// #547 — a background revalidation of a known-stale shared shell settles with
	// this dequeue (runs before Done, after every branch below has settled the
	// window).
	var attemptDur time.Duration // #740: the failed attempt's own duration floors its backoff
	// #1232 — the claim number recorded where this dequeue begins its work
	// (the single Get, below the yield). A revalidation claimed after it is not
	// this dequeue's to settle: its own dequeue follows.
	var claimedBy uint64
	defer func() { settleBackgroundRevalidation(key, claimedBy) }()

	// #871 — measurement only: from here this dequeue is one refresh unit. Its
	// ctx and goroutine carry snowplow_work=refresh|refresh_viewed, and every
	// goroutine the re-resolve starts (stage errgroups, fill leaders) inherits
	// it. Nothing reads the label.
	workClass := workclass.Refresh
	if tier == tierViewed {
		workClass = workclass.RefreshViewed
	}
	ctx, endWork := workclass.Begin(ctx, workClass)
	defer endWork()

	// Customer-priority yield (Ship #98), #1571: ADMISSION BY CORES. The
	// dequeued refresh starts once the customer requests in flight plus the
	// refreshes already admitted leave a core free (customers that hold every
	// core still park all refresher work), woken by a customer request's end or
	// a refresh's release, never polled; a viewed refresh first
	// (refresher_admission.go). Applied to every tier. The core is held until
	// this dequeue returns. With no customer signal (unit tests, cache-off) it is
	// never held.
	//
	// #374 Part B (pickup-cheapen): probe residency with the side-effect-free
	// Has() BEFORE the admission. A non-resident key is a no-op at processOne
	// (skipped_no_entry — no resolve, no Put, no customer-racing work), so it
	// must never WAIT (up to refresherYieldMaxParked) behind a customer burst.
	// Skip the admission for a non-resident key (+ bump the diagnostic
	// counter); a resident key is admitted as above. The dequeue Get below stays
	// AUTHORITATIVE: a key that became resident between this probe and the Get
	// is still re-resolved (freshness Arm C) — this gates the WAIT only, never
	// the refresh decision.
	if cc := ResolvedCache(); cc != nil && !cc.Has(key) {
		pickupNoopNoPark.Add(1)
	} else {
		defer r.admitRefresh(ctx, tier == tierViewed)()
	}

	// Select the queue to mutate on success/failure (Forget /
	// AddRateLimited / NumRequeues all read per-tier rate-limiter
	// state). Task #321 — the floored branch's Forget and its floored-set
	// release use this SAME q, so a floored cluster_list key returns to clusterListQueue
	// and the deferred Done (refresher.go above) is on the matching tier.
	q := r.queue
	switch tier {
	case tierClusterList:
		q = r.clusterListQueue
	case tierViewed:
		q = r.viewedQueue
	}

	// Task #321 (#318-R1a) — per-key re-resolve RATE-FLOOR (S1: reuse
	// ResolvedEntry.CreatedAt; NO new map). Single Get site (PM gate C5):
	// the entry fetched here is passed into processOne below, so there is
	// exactly one c.Get per dequeue. A miss / nil cache falls through to
	// processOne, which bumps skipped_no_entry exactly as pre-#321 — the
	// floor never fires on an absent (DELETE-evicted / TTL-expired) entry,
	// so DELETE invalidation of the SELF entry stays immediate
	// (feedback_l1_invalidation_delete_only).
	//
	// C3 note: a DELETE's LIST-dep / dependent-GET-dep refreshes are
	// dirty-marks (deps.go:613-624 → enqueue), NOT evictions, so they
	// reach this gate and are floor-delayed by ≤ floor — the deleted row
	// disappears from the dependent LIST cell within ≤ floor (same
	// stale-while-revalidate posture as any UPDATE; the self entry's own
	// eviction via RemoveL1Key remains immediate).
	claimedBy = revalClaimsSoFar()
	c := ResolvedCache()
	var (
		entry *ResolvedEntry
		ok    bool
	)
	if c != nil {
		// #376 — GetNoTouch: the refresher's dequeue read must NOT stamp lastRead /
		// hitTotal / MoveToFront. Otherwise the refresher self-perpetuates #315/#316
		// warmth (its re-Put inherits the stamped lastRead) and inflates the customer
		// hit metric on cells no customer touched. Keeps the lazy TTL/maxAge evicts.
		entry, ok = c.GetNoTouch(key)
	}
	// 1.12.6 C4 (§6.4) — SUPPRESSION consult, before the rate floor and
	// before any resolve. A key marked refresh-by-traffic-only (its cell is one
	// no refresh can replace: an unsupported kind, an external-TTL cell, #1262)
	// is Forgotten and skipped: no resolve, no WARN, the counter carries the
	// rate. The marker is cleared by the next real Put of this key (a
	// customer /call or the seed writes it), and by any eviction of it, so
	// a suppressed key never outlives its entry. #191: 23 keys re-resolved
	// every ~3 min forever because nothing ever stopped asking.
	if _, suppressed := refreshSuppressed.Load(key); suppressed && ok {
		q.Forget(key)
		refreshSuppressedSkipsTotal.Add(1)
		// Consume (and discard) the trigger GVR recorded at enqueue. The
		// R1 stamp below is skipped on this path, so without this the GVR
		// would sit in the map for as long as the key stays suppressed and
		// be applied — as a force-miss — to whatever dequeue first runs
		// after a real Put clears the marker, arbitrarily later (architect
		// N3). The rate-floor branch deliberately keeps its GVR because it
		// re-dispatches the same mark; a suppressed skip does not.
		r.triggerGVRByKey.LoadAndDelete(key)
		// #354 P3 — a suppressed skip ends the window unfresh. #547 — and leaves
		// the cell KNOWN-STALE (reason suppressed): the next customer read serves
		// it, counted. A structurally-permanent suppression starts no demand or
		// background revalidation (team ruling (b), known_stale.go): the cold path
		// would decline the Put by the same gate. The cell stays until the next
		// real Put, an eviction or its TTL (the accepted residual).
		if t0, open := r.beginWindow(key); open {
			r.windowUnfresh(key, t0, unfreshDeclined, knownStaleSuppressed)
		}
		return true
	}
	// A content copy of a type that is gone can not be refreshed, and nobody reads it: it
	// leaves the store here, without an attempt (gone_type.go). Its open window ends with it.
	if ok && c.dropContentOfGoneType(ctx, key, entry) {
		q.Forget(key)
		r.triggerGVRByKey.LoadAndDelete(key)
		return true
	}
	// #1724 — a refresh of a cell no customer has read since its last Put is
	// work for nobody yet. Without expiry such cells (an unread cell, a cell
	// under a rotated key) stay resident until memory eviction, so this counts
	// what they cost the refresher: the bench reads it against refresh totals.
	if ok && entry != nil && c.unreadSinceLastPut(key) {
		c.refreshUnreadSincePutTotal.Add(1)
	}
	if floor := r.rateFloor(entry, tier); floor > 0 && ok && entry != nil {
		// #930 — the entry's age on the STORE clock, the one that stamped CreatedAt.
		if elapsed := c.now().Sub(entry.CreatedAt); elapsed < floor {
			// Floored: the entry's content is younger than the floor, so a
			// re-resolve now is redundant. Do NOT drop the mark — defer it.
			// Forget clears any backoff (we are NOT failing); the side's
			// floored set holds the key and releases it (q.Add) once its
			// floor at the side's CURRENT backlog has passed — re-evaluated
			// as that backlog falls, never frozen at this dequeue's K
			// (#1570, refresher_floor_deferral.go). The set holds a key once,
			// so concurrent re-marks collapse to ONE pending release. The
			// re-dequeue reads the live entry and K again and re-resolves
			// against LATEST cluster state. LOSSLESS: see the rate-floor
			// invariant comment at rateFloor.
			// FAIL-OPEN on declines: CreatedAt is stamped ONLY by a
			// successful Put (resolved.go:767-768); a refresh that DECLINES
			// to cache (never-cache-partials sink skip) leaves CreatedAt
			// old, so a persistently-declining key is never floored — it
			// re-resolves on every dequeue, favoring freshness over collapse.
			q.Forget(key)
			r.floorDeferralFor(tier).add(key, q, entry.CreatedAt, entry.RefreshCost)
			r.flooredTotal.Add(1)
			return true
		}
	}

	// R1 Layer 1 — stamp the trigger GVR (recorded at enqueue by the
	// SetRefreshHook callback) onto the re-resolve ctx, so
	// apistageContentServe force-misses a content entry keyed on that GVR
	// during this whole-RA re-resolve. Load-and-delete: the entry is
	// consumed exactly once per dispatch; a key with no recorded GVR (self-
	// enqueue) carries none and the re-resolve is pre-R1-identical. Done
	// here (not in the floored-defer branch above) so the GVR survives a
	// floor deferral and is consumed at the eventual real dispatch.
	//
	// "Once per DISPATCH", not once per mark: a FAILED dispatch restores the
	// set before re-queueing (#544, the retry branch below), so the retried
	// dispatch consumes it again. The suppressed skip above and the
	// poison-pill drop below are the two paths that consume it without a
	// restore, each deliberately — see their own comments.
	rctx := ctx
	// #544 — consumedTriggers keeps what this dispatch took out of the map so
	// the RETRY path below can put it back. The LoadAndDelete is
	// unconditional, so without a restore a re-queued key re-dispatches with
	// NO trigger set: apistageContentServe reads refresherDriven=false
	// (apistage.go:527) and every stage serves its input from the content
	// cache — including the one whose change triggered the refresh — and the
	// result is then written through ReplaceIfGenRefresh as if it were a
	// from-scratch resolve. The slice is READ-ONLY here: a published
	// triggerGVRSet is immutable (see triggerGVRSet), and both the stamp
	// helpers and mergeTriggerGVR copy before they append.
	var consumedTriggers []schema.GroupVersionResource
	r.consumeTriggersOnTier(key, tier) // #765: this dequeue runs the refresh
	if v, present := r.triggerGVRByKey.LoadAndDelete(key); present {
		switch tg := v.(type) {
		case *triggerGVRSet: // #375 B — the merged trigger SET, consumed in full
			consumedTriggers = tg.gvrs
			rctx = WithRefreshTriggerGVRs(ctx, tg.gvrs)
		case schema.GroupVersionResource:
			consumedTriggers = []schema.GroupVersionResource{tg}
			if !tg.Empty() {
				rctx = WithRefreshTriggerGVR(ctx, tg)
			}
		}
	}
	// #765 — the content stamp's NEED: the dep-event seq AFTER the trigger set was
	// consumed. Every trigger above came from an event bumped before its mark merged
	// (R2), so its seq is ≤ this; a content cell read from this seq on covers them all
	// (content_stamp.go). Read here, never before the LoadAndDelete: a mark merged
	// between the two would be consumed with a seq the need does not cover.
	if len(consumedTriggers) > 0 {
		rctx = withRefreshTriggerAsOf(rctx, depEventSeq.Load())
	}
	// #1070 — measurement only: past the yield, the suppression and the rate
	// floor, the worker starts this refresh. The wait for a worker ends here and
	// rctx times the rest of the cycle (refresh_cycle.go). A missing entry is no
	// refresh (skipped_no_entry).
	if ok && entry != nil {
		rctx = startRefreshCycle(rctx, key, tier, enqueuedAt)
	}
	// #354 P3 — the window is consumed here, beside the trigger GVR, NOT in the
	// floored branch above: a floored key keeps its window open, so the floor is
	// part of the measured time. The stamp stays in the map (in flight) so a
	// customer hit during the re-resolve still counts as a stale serve.
	t0, windowOpen := r.beginWindow(key)
	if windowOpen {
		// How old the change this dequeue is about to refresh is, by side. It
		// only counts: the dequeue already happened.
		r.dirtyStats.observeDequeueAge(tier == tierViewed, windowNow().Sub(t0))
	}
	// #603 PR-2 SHADOW audit — take the key's {avoided, tainted} pair with its
	// trigger set; the terminal write reports the bytes against it.
	rctx, auditTok := r.narrowAuditDequeue(rctx, key)
	rctx, marks := beginMarksCheck(rctx, key)
	var outcome *refreshOutcome
	if windowOpen {
		rctx, outcome = withRefreshOutcome(rctx, key)
	}
	// #740 K5 — a dequeue that IS a known-stale shell's background revalidation
	// (its slot is held: a customer serve, an absorbed read's rerun, or a viewed
	// chain's retry asked for it) is refresh work a customer is waiting on: it
	// bypasses the admission cap at both gates, like the demand revalidation.
	if _, held := bgRevalidationInflight.Load(key); held {
		rctx = WithCustomerTriggeredRefresh(rctx)
	} else if tier == tierViewed {
		// #765 rule 3 — re-check at dequeue: a viewer is still waiting on this cell,
		// so it bypasses the admission cap like K5 and the #740 retries; a tab that
		// closed meanwhile leaves an ordinary background refresh.
		if HasRefreshSubscriber(key) {
			// #799 fix 1 — and a passive viewer's refresh joins the key's
			// pending content fill instead of leading its own (withViewedRefresh).
			rctx = withViewedRefresh(WithCustomerTriggeredRefresh(rctx))
			r.viewed.customer.Add(1)
		} else {
			r.viewed.unsubscribed.Add(1)
		}
	}
	// #854 — a comparator pass a read of this incremental list cell made due runs
	// here: refresher work, after the customer yield and the rate floor, never on
	// a reader's goroutine.
	if ok && entry != nil {
		entry.ListCell().runDuePass(ctx)
	}
	attemptStart := time.Now()
	err := r.processOne(rctx, key, entry, ok)
	attemptDur = time.Since(attemptStart)
	// #603 PR-2 — no accepted Put restores the pair (before any eviction below,
	// which then forgets it with the key).
	narrowAuditSettle(auditTok, ok && entry != nil)
	marks.end()
	if err != nil {
		r.failedTotal.Add(1)
		// Poison-pill bound (Part A). NumRequeues is how many times this
		// exact key has already been AddRateLimited. Once it exceeds the
		// cap the failure is treated as deterministic: Forget the key
		// (clear the rate limiter so a FUTURE genuine dirty-mark of the
		// same key starts clean) and DROP it — no AddRateLimited. #547 —
		// the entry stays in L1 KNOWN-STALE (never forgotten as fresh):
		// the next customer read revalidates it on demand, the next
		// informer event re-enqueues it, and it is retried while
		// a page shows it (refresh_retry.go).
		//
		// #608 (Q2 ruling) — a NON-RETRYABLE failure (a 403: the apiserver's
		// authorization decision for this identity, refused identically at
		// every backoff step; #1131: a destination the policy refuses) skips the
		// budget and reaches this same drop point on its first attempt, where it
		// is never evicted either (#547).
		nonRetryable := IsNonRetryableRefreshError(err)
		if nonRetryable || q.NumRequeues(key) >= maxRefreshRequeues {
			q.Forget(key)
			r.droppedTotal.Add(1)
			// #354 P3 — the poison-pill bound ends the window. #547 — as
			// KNOWN-STALE, not erased, unless the self-404 eviction below removes the
			// cell itself: then the window ends with the cell, never before it (#1972).
			if windowOpen {
				switch {
				case errors.Is(err, ErrSelfObjectGone):
				case errors.Is(err, ErrContentNotServable):
					r.windowUnfresh(key, t0, unfreshDropped, knownStaleNotServable)
				default:
					r.windowUnfresh(key, t0, unfreshDropped, knownStaleDropped)
				}
			}
			// 1.12.5 / #187 (i) — THE DROP POINT IS THE EVICTION POINT for a
			// self-object 404.
			//
			// The entry is the resolved output of an object the apiserver has
			// now said is gone maxRefreshRequeues+1 times in a row. Dropping it
			// to the TTL outer-net is what left the stale body resident for the
			// rest of the hour on krateo-057 (264 refresh_failed over six self
			// entries, then 44 refresh_dropped, with the portal still walking a
			// child list that no longer existed 90 minutes later).
			//
			// WHY HERE AND NOT ON THE FIRST 404. The five-requeue budget IS the
			// determinism proof: ~15.5s of backoff at the 500ms/60s defaults,
			// so any window that clears inside it — a CRD re-registration, an
			// apiserver blip that happens to 404 — never reaches this line. A
			// first-404 eviction has no such bound, and the type-exists
			// conjunct alone cannot supply one: objects.Get LAZY-REGISTERS the
			// GVR on its own not-servable path before the error is ever
			// classified, so IsRegistered is true again by the time anything
			// downstream could consult it (proven by the BCRD arm).
			//
			// Eviction routes through the dep tracker, never store.deleteForDep,
			// so RemoveL1Key clears the entry's dep edges alongside it
			// (the resolved.go DELETE-eviction invariant), and it counts on its
			// OWN counter — evict_delete_total stays informer-DELETE-driven so
			// the H1 live discriminator keeps working.
			if errors.Is(err, ErrSelfObjectGone) {
				// #216 — pass the confirmed-gone self-object coordinate so
				// EvictSelfGone can fire the object-level gone-forget hook
				// (drop harvested copies). `entry` (from c.GetNoTouch(key) above)
				// still holds the 404'd object's Inputs; nil-guarded because
				// GetNoTouch may have missed (EvictSelfGone skips the fire on nil).
				var goneInputs *ResolvedKeyInputs
				if entry != nil {
					goneInputs = entry.Inputs
				}
				evicted := Deps().EvictSelfGone(key, goneInputs)
				if windowOpen {
					// The eviction took the in-flight mark with the cell, so this
					// counts the window evicted.
					r.windowUnfresh(key, t0, unfreshEvicted, knownStaleNone)
				}
				r.selfNotFoundEvict.Add(1)
				slog.WarnContext(ctx, "refresher.self_object_gone_evicted",
					slog.String("subsystem", "cache"),
					slog.String("key_hash", key),
					slog.Int("requeues", maxRefreshRequeues),
					slog.Bool("cluster_list_tier", fromCL),
					slog.Bool("evicted", evicted),
					redact.UpstreamErr(err),
					slog.String("effect", "the entry's own object returned a confirmed apiserver 404 "+
						"on every attempt across the full requeue budget — evicted instead of left "+
						"resident until TTL (#187)"),
				)
				return true
			}
			// #547 — EVERY OTHER deterministic failure (403 / 500 / timeout /
			// parse failure / apistage not-servable) that exhausts the budget
			// keeps the cell RESIDENT and KNOWN-STALE (the window above). 1.12.6
			// C4 evicted it here behind a per-minute breaker
			// (REFRESH_DROP_EVICT_MAX_PER_MINUTE) and, over budget, left it
			// resident and SERVED as if fresh ("dropped to TTL outer-net") — 80%
			// of the live drop points (#547 trace). Both are retired: an eviction
			// is a cold navigation (owner ruling 1, #547: never evict for this),
			// and forget-as-fresh is the defect. The known-stale cell is served,
			// counted, and revalidated by the next read under the requester or
			// re-enqueued by the next change. Self-adapting: no budget to tune.
			if windowOpen {
				r.retryWhileWatched(key, entry, attemptDur)
			}
			slog.WarnContext(ctx, "refresher.refresh_dropped",
				slog.String("subsystem", "cache"),
				slog.String("key_hash", key),
				slog.Int("requeues", maxRefreshRequeues),
				slog.Bool("non_retryable", nonRetryable),
				slog.Bool("cluster_list_tier", fromCL),
				// #547 — a non-404 drop never evicts (the self-404 drop above logs
				// self_object_gone_evicted with its own evicted outcome).
				slog.Bool("evicted", false),
				slog.String("known_stale_reason", func() string {
					if errors.Is(err, ErrContentNotServable) {
						return knownStaleNotServable.String()
					}
					return knownStaleDropped.String()
				}()),
				slog.String("effect", "deterministic refresh failure; cell kept resident as KNOWN-STALE: it is retried while a page "+
					"shows it, the next read serves it and revalidates it under the requester, the next "+
					"change re-enqueues it (#547, #740)"),
			)
			return true
		}
		r.retriedTotal.Add(1)
		// #354 P3 — a retry keeps the window open from the original mark.
		if windowOpen {
			r.windowContinue(key, t0)
		}
		// #544 — RESTORE the trigger set consumed above, BEFORE the re-queue,
		// so the retried dispatch force-misses the same content cells this one
		// would have. A retry means the first attempt FAILED — exactly the
		// conditions under which the upstream was unhealthy and the inputs are
		// most likely to have moved — so this is the path that least tolerates
		// re-resolving from the content cache. It is also what makes the
		// refresher terminal's safety argument true on this path: the re-mint
		// is only "a from-scratch resolve with every freshness guarantee the
		// refresh carries" (resolved.go, WHY THE REFRESHER) if the retry
		// carries the triggers too, and ReplaceIfGenRefresh resets the birth
		// stamp either way.
		//
		// Through mergeTriggerGVR, NOT a bare Store: a dirty-mark that landed
		// while processOne was running has already started a FRESH set for
		// this key (mergeTriggerGVR's LoadOrStore after our LoadAndDelete),
		// and that newer trigger MUST survive. The CAS-on-immutable-pointer
		// loop merges into whatever is there now and containsGVR dedups, so
		// the retry sees exactly {what this dispatch saw} ∪ {anything newer};
		// a bare Store would clobber the newer mark and re-open this same
		// defect for it.
		//
		// NOT residency-gated (unlike the SetRefreshTriggerMergeHook caller):
		// the re-queue on the next line is itself unconditional, so gating
		// only the restore would reproduce the very asymmetry that IS this
		// defect. No orphan is possible either — the merge is always paired
		// with the AddRateLimited below, so a queue item always exists to
		// consume the restored set (the #383 orphan arm's hazard is a mark
		// merged WITHOUT an enqueue).
		for _, g := range consumedTriggers {
			r.mergeTriggerGVR(key, g)
		}
		// Bounded exponential-backoff retry. The key is NOT Forgotten,
		// so the rate limiter's NumRequeues climbs and the next delay
		// doubles (capped at maxDelay).
		q.AddRateLimited(key)
		return true
	}
	// Success — stop the rate limiter tracking this key so a future
	// dirty-mark of the same key starts from a clean backoff.
	q.Forget(key)
	r.completedTotal.Add(1)
	switch tier { // per-tier completions; counting only
	case tierClusterList:
		r.clusterListCompletedTotal.Add(1)
	case tierViewed:
		r.viewed.completed.Add(1)
	default:
		r.normalCompletedTotal.Add(1)
	}
	if windowOpen && (!ok || entry == nil) && refreshTargetResident(key) {
		// #1972 — the key had no cell when this dequeue looked, and has one now: a
		// fill landed since, and the window may hold a mark for it. Nothing was
		// refreshed, so the window stays open and the key runs again, with the
		// triggers this dequeue consumed (#544).
		for _, g := range consumedTriggers {
			r.mergeTriggerGVR(key, g)
		}
		r.windowContinue(key, t0)
		q.Add(key)
		return true
	}
	if windowOpen {
		r.settleDequeue(key, t0, ok && entry != nil, outcome)
		r.retryWhileWatched(key, entry, attemptDur)
	} else if !ok || entry == nil {
		// The mark went with the cell when it left the store: widgets cut from it while it
		// was marked are told here, by the refresh that finds it gone.
		ResolvedCache().remarkCutsOf(key)
	}
	return true
}

// settleDequeue classifies a successful (nil-error) dequeue of a dirty key
// (#354 P3): an accepted, un-remarked re-Put closes the window as a sample; an
// accepted-and-remarked one keeps it open from the original mark; a missing entry
// ends it evicted; a refused replace, or a return with no Put outcome, ends it
// declined (evicted if the cell left the store meanwhile, and its mark with it).
func (r *refresher) settleDequeue(key string, t0 time.Time, hadEntry bool, o *refreshOutcome) {
	switch {
	case !hadEntry:
		r.windowUnfresh(key, t0, unfreshEvicted, knownStaleNone)
	case o != nil && o.accepted.Load() && o.remarked.Load():
		r.windowUnfresh(key, t0, unfreshRemarked, knownStaleNone)
	case o != nil && o.accepted.Load():
		r.windowFresh(key, t0)
	default:
		// #547 — no Put outcome: the cell keeps its pre-change body, KNOWN-STALE.
		// #1972 — nor did a refused Put replace anything.
		r.windowUnfresh(key, t0, unfreshDeclined, knownStaleDeclined)
	}
}

// processOne handles a single refresh: dispatch the registered handler
// for the entry's kind. Returns the handler's error (drives the requeue
// decision). A missing entry / missing handler / legacy nil-Inputs entry
// is a non-error skip (counted, not retried).
//
// Task #321 (#318-R1a) — SINGLE-GET refactor (PM gate C5): the entry is
// fetched ONCE in processNext (it serves the rate-floor's CreatedAt read)
// and passed in here, so there is exactly one c.Get per dequeue. `ok` is
// the Get result (false for a nil cache or a miss); the skipped_no_entry
// semantics are byte-identical to the pre-#321 in-line Get (a nil cache
// or a miss both bump skipped_no_entry and return nil).
func (r *refresher) processOne(ctx context.Context, key string, entry *ResolvedEntry, ok bool) error {
	if !ok || entry == nil {
		// L1 may have evicted between the dirty-mark and us picking up
		// the key (e.g. a DELETE raced the UPDATE), or the cache is nil
		// (cache-off; not reached in production from this path). Stale-
		// while-revalidate degrades to next-cold-miss; not an error, not a
		// retry — the entry is gone.
		r.skippedNoEntryTotal.Add(1)
		return nil
	}
	if entry.Inputs == nil {
		// Legacy pre-0.30.8 entry — no Inputs to drive a re-resolve.
		// Skip silently; TTL will purge. Not an error, not a retry.
		r.skippedNoHandler.Add(1)
		return nil
	}
	r.handlersMu.RLock()
	fn := r.handlers[entry.Inputs.CacheEntryClass]
	r.handlersMu.RUnlock()
	if fn == nil {
		r.skippedNoHandler.Add(1)
		return nil
	}
	// #386 M1 — time the REAL resolve (the handler fn) ONLY. We are past every
	// skip early-return and past admitRefresh (called in processNext before
	// us), so this measures resolve+Put work exclusively — never the dequeue, the
	// customer-priority park, the skipped_no_entry/no_handler skips, or the
	// rate-floor defer. Recorded for success AND failure: a failed re-resolve
	// still did the resolve work whose cost #384/#365 are sizing.
	resolveStart := time.Now()
	err := runRefreshFunc(ctx, fn, key, *entry.Inputs)
	r.recordResolveLatency(time.Since(resolveStart))
	if err != nil {
		// #608 — a closed-set class and the failing stage, so a failure is
		// never read as the bare text `unknown` again.
		errClass, stage := ClassifyRefreshError(err)
		recordRefreshFailedClass(errClass, stage)
		gvr, namespace, name := loggedPart(entry.Inputs)
		slog.WarnContext(ctx, "refresher.refresh_failed",
			slog.String("subsystem", "cache"),
			slog.String("handler_kind", entry.Inputs.CacheEntryClass),
			slog.String("gvr", gvr.String()),
			slog.String("namespace", namespace),
			slog.String("name", name),
			slog.String("key_hash", key),
			slog.Int("requeues", r.queue.NumRequeues(key)),
			slog.String("err_class", errClass),
			slog.String("stage", stage),
			slog.Bool("non_retryable", IsNonRetryableRefreshError(err)),
			redact.UpstreamErr(err),
		)
		return err
	}
	return nil
}

// loggedPart is the object a stored part was computed from, for a log line: the
// RESTAction or the widget. What a step of a RESTAction read (apistage) is named
// by the step's rendered path, which can hold the requester's name, and no line
// names a user (#1192): there the namespace and the name are withheld.
// GET /debug/apistage?key_hash= has them.
func loggedPart(in *ResolvedKeyInputs) (gvr schema.GroupVersionResource, namespace, name string) {
	gvr = schema.GroupVersionResource{Group: in.Group, Version: in.Version, Resource: in.Resource}
	if in.CacheEntryClass == CacheEntryClassApistage {
		return gvr, redact.Redacted, redact.Redacted
	}
	return gvr, in.Namespace, in.Name
}

// refresherStats is the read-only snapshot the summary log, the
// snowplow_refresher_* expvars and the OTLP mirror consume.
//
// 1.12.6 C7: the `stat` tag is the published name; the expvar key is
// snowplow_refresher_<stat>_total for a counter and snowplow_refresher_<stat>
// for a gauge, and the OTLP mirror publishes counters under the shared
// snowplow_refresher{stat=...} instrument and gauges under
// snowplow_refresher_<stat> (StatFamily.ExpvarKey / OTelInstrumentName).
// `stat:"-"` marks a field published elsewhere or not at all — say where.
type refresherStats struct {
	enqueued          uint64 `stat:"enqueue"`
	completed         uint64 `stat:"completed"`
	failed            uint64 `stat:"failed"`
	retried           uint64 `stat:"retried"`
	dropped           uint64 `stat:"dropped"`
	skippedNoEntry    uint64 `stat:"skipped_no_entry"`
	skippedNoHandler  uint64 `stat:"skipped_no_handler"`
	skippedStageError uint64 `stat:"skipped_stage_error"`                                                                                               // Ship 0.30.120 layer (b)
	selfNotFoundEvict uint64 `stat:"-"`                                                                                                                 // 1.12.5 / #187 (i) — published as snowplow_deps.self_notfound_evict_total (deps_expvar.go), beside its tracker-side twin
	yielded           uint64 `stat:"yielded"`                                                                                                           // Ship #98 — customer-priority yields
	capped            uint64 `stat:"capped"`                                                                                                            // Ship #98 — max-parked cap hits
	floored           uint64 `stat:"floored"`                                                                                                           // Task #321 (#318-R1a) — rate-floor deferrals
	queueDepth        int64  `stat:"queue_depth" kind:"gauge" desc:"Live refresher workqueue depth; climbing with stagnant completed = workers stuck."` // 0 before the pool is built

	// #354 P3 — the invalidation→fresh window (dirty_window.go). The unfresh
	// outcomes are FLATTENED stats on the shared snowplow_refresher{stat}
	// counter (it carries only `stat`); the #354 driver queries read exactly
	// these names.
	parkedMS            uint64 `stat:"parked_ms"`
	dirtyToFreshSamples uint64 `stat:"dirty_to_fresh_samples"`
	unfreshRemarked     uint64 `stat:"dirty_ended_unfresh_remarked"`
	unfreshEvicted      uint64 `stat:"dirty_ended_unfresh_evicted"`
	unfreshDeclined     uint64 `stat:"dirty_ended_unfresh_declined"`
	unfreshDropped      uint64 `stat:"dirty_ended_unfresh_dropped"`
	dirtyToFreshP95MS   int64  `stat:"dirty_to_fresh_ms_p95" kind:"gauge" desc:"p95 of the invalidation-to-fresh window of a resident L1 cell (ms), over roughly the last OTLP export interval; the distribution is the histogram snowplow_refresher_dirty_to_fresh_ms."`
	dirtyToFreshMaxMS   int64  `stat:"dirty_to_fresh_ms_max" kind:"gauge" desc:"Max invalidation-to-fresh window of a resident L1 cell (ms), over roughly the last OTLP export interval."`

	// Path 3.2 / 0.30.218 — per-tier observability for the two-tier
	// priority queue. Read by ClusterListRefresherStats for the Path 3.2
	// falsifiers; not published on expvar or OTLP.
	clusterListEnqueued  uint64 `stat:"-"`
	clusterListCompleted uint64 `stat:"-"`

	// #765 — the viewed tier (refresher_viewed.go).
	viewedEnqueued        uint64 `stat:"viewed_enqueue"`
	viewedRouted          uint64 `stat:"viewed_enqueue_route_dirty"`       // #1719: these two and viewed_promoted add up to viewed_enqueue
	viewedRerouted        uint64 `stat:"viewed_enqueue_reroute_in_flight"` // #1719
	viewedPromoted        uint64 `stat:"viewed_promoted"`
	viewedDequeued        uint64 `stat:"viewed_dequeued"`
	viewedSkippedConsumed uint64 `stat:"viewed_skipped_consumed"`
	viewedCustomer        uint64 `stat:"viewed_customer_triggered"`
	viewedUnsubscribed    uint64 `stat:"viewed_unsubscribed"`
	deferredInFlight      uint64 `stat:"deferred_in_flight"` // #799 B2
	viewedQueueDepth      int64  `stat:"viewed_queue_depth" kind:"gauge" desc:"Live depth of the refresher's viewed tier (#765): dirty cells open on a page, drained before every other tier."`

	// Completions by tier and the age of the change a dequeue runs, by side
	// (#1085's run-22 bars: both arms publish them).
	normalCompleted    uint64 `stat:"normal_completed"`
	viewedCompleted    uint64 `stat:"viewed_completed"`
	viewedReserveParks uint64 `stat:"viewed_reserve_parks"` // #1069 — the reserved worker's parks
	viewedAgeP95MS     int64  `stat:"viewed_dirty_age_ms_p95" kind:"gauge" desc:"p95 age (ms) of the change a viewed-tier dequeue is about to refresh (its dirty mark to the dequeue), over roughly the last export interval"`
	viewedAgeMaxMS     int64  `stat:"viewed_dirty_age_ms_max" kind:"gauge" desc:"Max age (ms) of the change a viewed-tier dequeue is about to refresh, over roughly the last export interval"`
	unviewedAgeP95MS   int64  `stat:"unviewed_dirty_age_ms_p95" kind:"gauge" desc:"p95 age (ms) of the change a normal or cluster_list dequeue is about to refresh (its dirty mark to the dequeue), over roughly the last export interval"`
	unviewedAgeMaxMS   int64  `stat:"unviewed_dirty_age_ms_max" kind:"gauge" desc:"Max age (ms) of the change a normal or cluster_list dequeue is about to refresh, over roughly the last export interval"`
}

func refresherStatsSnapshot() refresherStats {
	// #203: a telemetry read never constructs the pool. Before the first
	// enqueue (and forever on a cache-off pod) every counter reads zero.
	r := refresherPeek()
	if r == nil {
		return refresherStats{}
	}
	p95, mx := r.dirtyStats.d2f.read()
	vP95, vMax := r.dirtyStats.dequeueAge[ageViewed].read()
	uP95, uMax := r.dirtyStats.dequeueAge[ageUnviewed].read()
	return refresherStats{
		normalCompleted:    r.normalCompletedTotal.Load(),
		viewedCompleted:    r.viewed.completed.Load(),
		viewedReserveParks: r.viewed.reserveParks.Load(),
		viewedAgeP95MS:     int64(vP95),
		viewedAgeMaxMS:     int64(vMax),
		unviewedAgeP95MS:   int64(uP95),
		unviewedAgeMaxMS:   int64(uMax),

		parkedMS:             r.parkedNanos.Load() / uint64(time.Millisecond),
		dirtyToFreshSamples:  r.dirtyStats.samples.Load(),
		unfreshRemarked:      r.dirtyStats.unfresh[unfreshRemarked].Load(),
		unfreshEvicted:       r.dirtyStats.unfresh[unfreshEvicted].Load(),
		unfreshDeclined:      r.dirtyStats.unfresh[unfreshDeclined].Load(),
		unfreshDropped:       r.dirtyStats.unfresh[unfreshDropped].Load(),
		dirtyToFreshP95MS:    int64(p95),
		dirtyToFreshMaxMS:    int64(mx),
		enqueued:             r.enqueueTotal.Load(),
		completed:            r.completedTotal.Load(),
		failed:               r.failedTotal.Load(),
		retried:              r.retriedTotal.Load(),
		dropped:              r.droppedTotal.Load(),
		skippedNoEntry:       r.skippedNoEntryTotal.Load(),
		skippedNoHandler:     r.skippedNoHandler.Load(),
		skippedStageError:    r.refresherSkippedStageError.Load(),
		selfNotFoundEvict:    r.selfNotFoundEvict.Load(),
		yielded:              r.yieldedTotal.Load(),
		capped:               r.cappedTotal.Load(),
		floored:              r.flooredTotal.Load(),
		clusterListEnqueued:  r.clusterListEnqueueTotal.Load(),
		clusterListCompleted: r.clusterListCompletedTotal.Load(),
		queueDepth:           refresherQueueDepth(r),

		viewedEnqueued:        r.viewed.enqueued.Load(),
		viewedRouted:          r.viewed.routed.Load(),
		viewedRerouted:        r.viewed.rerouted.Load(),
		viewedPromoted:        r.viewed.promoted.Load(),
		viewedDequeued:        r.viewed.dequeued.Load(),
		viewedSkippedConsumed: r.viewed.skippedConsumed.Load(),
		viewedCustomer:        r.viewed.customer.Load(),
		viewedUnsubscribed:    r.viewed.unsubscribed.Load(),
		deferredInFlight:      r.viewed.deferredInFlight.Load(),
		viewedQueueDepth:      viewedQueueDepth(r),
	}
}

// refresherQueueDepth is the live workqueue Len(), 0 before the pool exists.
func refresherQueueDepth(r *refresher) int64 {
	if r == nil || r.queue == nil {
		return 0
	}
	return int64(r.queue.Len())
}

// recordResolveLatency folds one REAL resolve's wall time into the p95 estimator
// (#386 M1). Called once per fn() invocation in processOne — AFTER admitRefresh
// returned and ONLY on the ok=true real-resolve path, so park, dequeue, the skips
// and the rate-floor defer never reach it. Serialized across the worker pool.
func (r *refresher) recordResolveLatency(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	r.resolveLatencyMu.Lock()
	if r.resolveLatency != nil {
		r.resolveLatency.Observe(ms)
	}
	r.resolveLatencyMu.Unlock()
}

// RefresherP95ResolveMS returns the current p95 of the refresher's REAL resolve
// latency in milliseconds — 0 before the pool is built or before any real
// resolve. DIAGNOSTIC sizing input (#386 M1 → #384/#365), published as the
// expvar scalar snowplow_resolve_latency_p95_ms. Deliberately NOT an OTLP
// detector and NOT in the C7-tagged refresherStats family.
func RefresherP95ResolveMS() float64 {
	r := refresherPeek()
	if r == nil {
		return 0
	}
	r.resolveLatencyMu.Lock()
	defer r.resolveLatencyMu.Unlock()
	if r.resolveLatency == nil {
		return 0
	}
	return r.resolveLatency.Value()
}

// AddRefresherPoolCounterForTest bumps ONE pool counter by stat name so the
// C7 value arms can drive every published refresher stat to a distinct value
// through the real atomics. Returns false for a stat this helper does not
// know — the arm treats that as a failure, so a stat added to refresherStats
// without a line here is caught, not skipped. TEST-ONLY.
func AddRefresherPoolCounterForTest(stat string, n uint64) bool {
	r := refresherSingleton()
	switch stat {
	case "enqueue":
		r.enqueueTotal.Add(n)
	case "completed":
		r.completedTotal.Add(n)
	case "failed":
		r.failedTotal.Add(n)
	case "retried":
		r.retriedTotal.Add(n)
	case "dropped":
		r.droppedTotal.Add(n)
	case "skipped_no_entry":
		r.skippedNoEntryTotal.Add(n)
	case "skipped_no_handler":
		r.skippedNoHandler.Add(n)
	case "skipped_stage_error":
		r.refresherSkippedStageError.Add(n)
	case "yielded":
		r.yieldedTotal.Add(n)
	case "capped":
		r.cappedTotal.Add(n)
	case "floored":
		r.flooredTotal.Add(n)
	case "viewed_enqueue":
		r.viewed.enqueued.Add(n)
	case "viewed_enqueue_route_dirty":
		r.viewed.routed.Add(n)
	case "viewed_enqueue_reroute_in_flight":
		r.viewed.rerouted.Add(n)
	case "viewed_promoted":
		r.viewed.promoted.Add(n)
	case "viewed_dequeued":
		r.viewed.dequeued.Add(n)
	case "viewed_skipped_consumed":
		r.viewed.skippedConsumed.Add(n)
	case "viewed_customer_triggered":
		r.viewed.customer.Add(n)
	case "viewed_unsubscribed":
		r.viewed.unsubscribed.Add(n)
	case "deferred_in_flight":
		r.viewed.deferredInFlight.Add(n)
	case "normal_completed":
		r.normalCompletedTotal.Add(n)
	case "viewed_completed":
		r.viewed.completed.Add(n)
	case "viewed_reserve_parks":
		r.viewed.reserveParks.Add(n)
	case "parked_ms":
		r.parkedNanos.Add(n * uint64(time.Millisecond))
	case "dirty_to_fresh_samples":
		r.dirtyStats.samples.Add(n)
	case "dirty_ended_unfresh_remarked":
		r.dirtyStats.unfresh[unfreshRemarked].Add(n)
	case "dirty_ended_unfresh_evicted":
		r.dirtyStats.unfresh[unfreshEvicted].Add(n)
	case "dirty_ended_unfresh_declined":
		r.dirtyStats.unfresh[unfreshDeclined].Add(n)
	case "dirty_ended_unfresh_dropped":
		r.dirtyStats.unfresh[unfreshDropped].Add(n)
	default:
		return false
	}
	return true
}

// ErrSelfObjectGone is the 1.12.5 / #187 (i) sentinel: a refresh's re-fetch of
// the entry's OWN object came back with a confirmed apiserver 404. The
// dispatchers package wraps it (%w) into the re-fetch error, preserving the
// existing error TEXT for anyone grepping logs, and processNext tests it with
// errors.Is AT THE DROP POINT — after the full requeue budget has been spent
// re-confirming the deletion.
//
// It lives here, not in dispatchers, because the refresher is the consumer:
// the eviction decision belongs where the deterministic-failure budget is
// enforced, not where the single 404 is observed.
//
// It says SELF by construction. The only site that wraps it is the re-fetch of
// the CR named by the entry's own Inputs, which runs BEFORE the resolver and
// therefore before any inner call can fail. An inner call's NotFound is the
// dirty-mark class (OnDelete bucket 2/3) and never produces this.
var ErrSelfObjectGone = errors.New("self object gone (apiserver 404 on the entry's own object)")

// RefresherSelfNotFoundEvictTotal returns the process-wide count of L1
// entries evicted because the refresh re-fetch of the entry's OWN object
// returned a definite apiserver 404 (1.12.5 / #187 (i)). Read by the
// expvar + OTLP surfaces.
func RefresherSelfNotFoundEvictTotal() uint64 {
	r := refresherPeek() // #203: never construct from a scrape
	if r == nil {
		return 0
	}
	return r.selfNotFoundEvict.Load()
}

// ClusterListRefresherStats exposes the Path 3.2 two-tier counters for
// OBS-1 expvar wiring + falsifier tests. Read-only snapshot.
func ClusterListRefresherStats() (enqueued, completed uint64) {
	r := refresherPeek() // #203: never construct from a scrape
	if r == nil {
		return 0, 0
	}
	return r.clusterListEnqueueTotal.Load(), r.clusterListCompletedTotal.Load()
}

// resetRefresherForTest tears the singleton down so each test sees a
// clean refresher. Exported only via the *_test.go shim — production
// code MUST NOT call this.
//
// CRITICAL: ShutDown the queue then block until every worker goroutine
// has actually exited. Without this barrier, a worker mid-processOne
// can race with the next test's resetResolvedCacheForTest.
func resetRefresherForTest() {
	if r := refresherInstance.Load(); r != nil {
		// Clear cluster_list tier registry so a future singleton starts
		// with no inherited memberships.
		r.clusterListKeys.Range(func(k, _ any) bool {
			r.clusterListKeys.Delete(k)
			return true
		})
		r.queue.ShutDown()
		if r.clusterListQueue != nil {
			r.clusterListQueue.ShutDown()
		}
		if r.viewedQueue != nil {
			r.viewedQueue.ShutDown()
		}
		r.stopFloorDeferrals()
		// Wait for workers to drain + exit. Capped at 5s as a defensive
		// deadline that should never fire.
		done := make(chan struct{})
		go func() {
			r.workersWG.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			// Worker stuck — defensive; the test will likely fail
			// downstream because of corruption.
		}
	}
	refresherInstance.Store(nil)
	refresherInit = sync.Once{}
	// 1.12.6 C4 — suppression markers + counters are package state.
	resetRefreshTerminalForTest()
	// Ship #98 — also reset the customer-inflight hook so a previous
	// test's hook does not leak into the next refresher singleton's
	// yield decisions.
	customerInflightHookMu.Lock()
	customerInflightHook = nil
	customerInflightHookMu.Unlock()
}

// ResetRefresherForTest is the exported variant of resetRefresherForTest
// for cross-package tests (e.g. internal/handlers/dispatchers' Ship C
// falsifier). Production code MUST NOT call it.
func ResetRefresherForTest() {
	quiesceStaleServeForTest() // #710 PR-2b — D2 debts run refresh handlers
	resetRefresherForTest()
}

// refresherEnqueueTotalForTest is the test-only accessor for the
// refresher singleton's enqueueTotal counter. Used by Ship #91 / 0.30.211
// Lever A tests to assert that lookup() at TTL expiry calls
// EnqueueRefresh(raFullListKey) — i.e. schedules an L1 warm — exactly
// once. TEST-ONLY; lives in refresher.go (not _test.go) so the package
// cache test file in another _test.go can reach it.
func refresherEnqueueTotalForTest() uint64 {
	return refresherSingleton().enqueueTotal.Load()
}

// RefreshFuncForTest returns the RefreshFunc registered for handlerKind,
// or nil when none is registered. Exported for cross-package tests
// (internal/handlers/dispatchers' Ship C falsifier invokes the
// dispatcher-registered handler directly). Production code MUST NOT
// call it.
func RefreshFuncForTest(handlerKind string) RefreshFunc {
	r := refresherSingleton()
	r.handlersMu.RLock()
	defer r.handlersMu.RUnlock()
	return r.handlers[handlerKind]
}

// enqueueRefreshForTest pushes l1Key into the refresher's queue via the
// same enqueue path the dep-tracker refresh hook uses. TEST-ONLY — a
// stable seam so refresher tests (and the Ship C falsifiers) do not
// depend on the queue's internal shape. Production code MUST NOT call
// it.
func enqueueRefreshForTest(l1Key string) {
	refresherSingleton().enqueue(l1Key)
}

// DirtyMarkForTest delivers ONE plain dirty mark for l1Key through the
// refresher's production dirty-mark hook (onDirtyMark): residency decision,
// trigger merge, the #354/#547 dirty window, and the enqueue — exactly what a
// dep event does. TEST-ONLY (#677 arms in the dispatchers package); production
// code MUST NOT call it.
func DirtyMarkForTest(l1Key string) {
	refresherSingleton().onDirtyMark(l1Key, schema.GroupVersionResource{}, nil)
}
