// build_flight.go — #1646: single-flight per L1 key for the resolved path.
//
// THE GAP. A brand-new identity's first /call arrives about 0.5 s after its
// login. If a seed (the first-login lane, the engine) is building the very
// cell the call asks for, the call used to resolve it a second time; two
// resolves of one key, one wasted, and the customer paid the full cold cost.
//
// THE RULE. At most one build per L1 key is "in flight" at a time. A builder
// that is about to resolve registers the key (beginBuild) and ends it when its
// handler or seed unit returns, after the terminal Put. A /call, before its
// L1 lookup, joins (joinBuild): if a build for ITS OWN key is in flight it
// waits for it to end and then runs the unchanged lookup, so a built cell is
// served by the ordinary hit path.
//
// WHAT A JOINER RECEIVES. Nothing from the build, with one exception (below): it only
// waits, then reads L1 under the key it minted itself from its own identity. A different
// identity mints a different key, finds no flight and resolves for itself, and
// the same-key case hands it exactly the cell L1 would have handed it anyway.
//
// THE EXCEPTION: an answer that would be stored for a time (externalCacheTTLAnnotation)
// but for an older response in it. Its leader hands it over (handOver), after every
// check that a stored answer passes, and a joiner that takes an older response (max-stale)
// serves it with its age, unless a kept response in it has ended since it was used (a write
// or a refusal with the same Secret, a new version of that: api.TakeOlder). It lives on the
// flight: the last joiner that has it drops it.
//
// ERRORS AND CANCELLATION. The wait is bound to the joiner's own ctx; a
// cancelled joiner just leaves. A leader that fails, is cancelled or panics
// still ends the flight (deferred), which wakes every joiner; their lookup
// misses and they resolve for themselves, once, without joining again (the
// call site joins before the lookup only), so a failing leader never builds a
// serial chain of waiters and no request ever inherits another's error.
//
// WHO STOPS WAITING. Everybody, when the build sends a call whose answer it cannot share:
// one that carries the token of who asks, or one to a service outside Kubernetes when an
// answer of this build with such data is never stored (its builder says so: a RESTAction, a
// widget without externalCacheTTLAnnotation, a seed). The wait could only end with nothing.
// A read that says an older response will do (max-stale) stops at any call to such a
// service: the build then takes as long as the service, and this read needs no answer of
// it. Who stops, or comes later, resolves for itself. A build that sends no such call is
// waited for to its end.
//
// WHO NEVER JOINS OR LEADS (the call sites decide): demand revalidations, keys
// the cache refuses to serve (#95), and trusted self-loopback requests: a
// nested HTTP re-entry could otherwise wait on a build that waits on it.

package dispatchers

import (
	"context"
	"expvar"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// A flight is in one of four states. A flight a resolve registered is
// flightBuilding from the start. A CLAIM (the first-login lane's landing keys,
// #1718) starts flightClaimed: registered, nobody resolving yet. A claim is
// then started by its owner (flightBuilding), promoted by a customer /call that
// builds it itself (flightPromoted), or released unbuilt (flightReleased).
// Only flightBuilding and flightPromoted are builds in flight; an unstarted
// claim never makes anyone wait (see joinBuild).
const (
	flightBuilding int32 = iota
	flightClaimed
	flightPromoted
	flightReleased
)

type buildFlight struct {
	done    chan struct{}
	key     string
	claim   bool         // registered as a claim (#1718), whatever its state now
	state   atomic.Int32 // flight*
	counted atomic.Bool  // counted in buildInflight (a build in flight)
	once    sync.Once
	// outside is closed when the build sends its first request to a third party, unshared
	// when it sends one whose answer it can't share (then outside is closed as well).
	outside      chan struct{}
	outsideOnce  sync.Once
	unshared     chan struct{}
	unsharedOnce sync.Once
	older        *olderAnswer // read it only once done is closed
}

// olderAnswer is a finished answer with an older response of an outside service in it.
type olderAnswer struct {
	body          []byte
	stageOutcomes string
	sent          time.Time // when the request for the oldest response in it was sent
	from          api.KeptFrom
	read          context.Context // the resolve's, with what it read
	turn          uint64          // the signs' when its request began (customerServe.since)
}

// newBuildFlight is a flight of key that nobody has registered yet.
func newBuildFlight(key string) *buildFlight {
	return &buildFlight{done: make(chan struct{}), outside: make(chan struct{}), unshared: make(chan struct{}), key: key}
}

// handOver gives a to those who wait for f. Only its leader calls it, before it ends f.
// nil-safe.
func (f *buildFlight) handOver(a *olderAnswer) {
	if f != nil {
		f.older = a
	}
}

// withFlightNotice has f told when the resolve under ctx, which leads it, sends a request
// to a third party. stored: the answer may be stored for a time with what a third party
// says on the endpoint's own credential. f nil (the caller leads no flight): ctx unchanged.
func withFlightNotice(ctx context.Context, f *buildFlight, stored bool) context.Context {
	if f == nil {
		return ctx
	}
	return api.WithOutsideNotice(ctx, func(signedIn bool) {
		f.outsideOnce.Do(func() { close(f.outside) })
		if signedIn || !stored {
			f.unsharedOnce.Do(func() { close(f.unshared) })
		}
	})
}

// buildRegistry is a sync.Map of L1 key -> *buildFlight. Every /call asks it
// "is my key in flight" (hits included), and nearly always the answer is no:
// Load on a sync.Map reads a lock-free snapshot, so that common case takes no
// shared lock and scales with the CPUs. Only a leader (LoadOrStore) and its end
// (CompareAndDelete) write.
type buildRegistry struct {
	m sync.Map // string -> *buildFlight
}

var builds = &buildRegistry{}

// markBuilding counts the flight as a build in flight (once).
func (f *buildFlight) markBuilding() {
	if f.counted.CompareAndSwap(false, true) {
		buildInflight.Add(1)
	}
}

// complete ends the flight: it leaves the registry and wakes every waiter.
// Idempotent. It is the ONLY place a flight ends, so a waiter's wake is
// guaranteed by whoever owns the flight finishing it, whatever the path.
func (f *buildFlight) complete() {
	f.once.Do(func() {
		builds.m.CompareAndDelete(f.key, f)
		if f.counted.Load() {
			buildInflight.Add(-1)
		}
		close(f.done)
	})
}

// start moves an unstarted claim to building. false when the claim is no
// longer unstarted (a customer promoted it, or it was released).
func (f *buildFlight) start() bool {
	if f.state.CompareAndSwap(flightClaimed, flightBuilding) {
		f.markBuilding()
		return true
	}
	return false
}

// promote hands an unstarted claim to the customer /call that arrived for it:
// the caller builds it and ends it. false when it is no longer unstarted.
func (f *buildFlight) promote() bool {
	if f.state.CompareAndSwap(flightClaimed, flightPromoted) {
		f.markBuilding()
		return true
	}
	return false
}

// release ends a claim nobody built. It releases only an UNSTARTED claim; a
// started or promoted one is ended by the builder that owns it. Reports whether
// this call released it.
func (f *buildFlight) release() bool {
	if f.state.CompareAndSwap(flightClaimed, flightReleased) {
		f.complete()
		return true
	}
	return false
}

// claimBuild registers key as CLAIMED: it will be built by the caller, not yet.
// nil when key is empty or a flight for it already exists (the caller then
// joins or builds it as before). The claim must be ended: started and built, or
// released.
func claimBuild(key string) *buildFlight {
	if key == "" {
		return nil
	}
	f := newBuildFlight(key)
	f.claim = true
	f.state.Store(flightClaimed)
	if _, busy := builds.m.LoadOrStore(key, f); busy {
		return nil
	}
	return f
}

// beginBuildState registers key as being built, or takes over an unstarted
// claim of it. lead is the flight the caller then leads: nil (and end a no-op) when a
// build for key is already in flight; promoted reports that the flight in the way is a claim a
// customer /call took over, whose cell that customer is building.
func beginBuildState(key string) (end func(), lead *buildFlight, promoted bool) {
	if key == "" {
		return func() {}, nil, false
	}
	f := newBuildFlight(key)
	if act, busy := builds.m.LoadOrStore(key, f); busy {
		g := act.(*buildFlight)
		if g.start() {
			return g.complete, g, false
		}
		return func() {}, nil, g.state.Load() == flightPromoted
	}
	f.markBuilding()
	return f.complete, f, false
}

// beginBuild registers key as being built. leader is false (and end a no-op)
// when a build for key is already in flight: the caller is then not the
// builder of record. end is idempotent; call it with defer.
func beginBuild(key string) (end func(), leader bool) {
	end, lead, _ := beginBuildState(key)
	return end, lead != nil
}

// beginSeedBuild is the seeds' step past the admission: register the build (or
// start the claim the seed owns). lead is nil when another build has the key. skip is
// true when a customer /call promoted the key's claim while this seed was parked: that
// customer builds it, so the seed must not.
func beginSeedBuild(key string) (end func(), lead *buildFlight, skip bool) {
	return beginBuildState(key)
}

// buildInFlight reports whether a build for key is in flight (tests, and the
// lane's gauge reasoning).
func buildInFlight(key string) bool {
	_, ok := builds.m.Load(key)
	return ok
}

// joinResult is what a /call (or a seed) learned from the registry.
type joinResult struct {
	waited   bool         // a build was in flight and has ended, or this read needn't wait for it any longer
	claim    bool         // the flight waited on or taken over was a claim
	promoted *buildFlight // non-nil: the caller took over an unstarted claim and must end it
	older    *olderAnswer // what the build handed over, if anything
	err      error        // the caller's ctx error when it left first
}

// endPromoted ends a claim this caller promoted (nil-safe, idempotent). Call it
// with defer right after the join: it is the safety net for every exit of a
// request that took a claim over, hit included, so a promoted claim can never
// outlive its request.
func (r joinResult) endPromoted() {
	if r.promoted != nil {
		r.promoted.complete()
	}
}

// joinBuild waits for the in-flight build of key, if any. An UNSTARTED claim is
// not a build in flight: with mayPromote (a customer /call) the caller takes it
// over and returns at once with promoted set; without it (a seed, which starts
// the claim itself past its admission) there is nothing to wait for. The wait is
// bounded by the flight's own end (build done, or the claim released), by the
// caller's ctx, and by the build's first call whose answer it can't share (for a
// max-stale read: its first request to a third party); no other limit.
func joinBuild(ctx context.Context, key string, mayPromote bool) joinResult {
	if key == "" {
		return joinResult{}
	}
	v, busy := builds.m.Load(key)
	if !busy {
		return joinResult{}
	}
	f := v.(*buildFlight)
	if f.state.Load() == flightClaimed {
		if !mayPromote {
			return joinResult{}
		}
		if f.promote() {
			return joinResult{claim: true, promoted: f}
		}
	}
	leave := f.unshared
	if api.OlderWillDo(ctx) {
		leave = f.outside
	}
	start := time.Now()
	buildJoinWaiting.Add(1)
	defer buildJoinWaiting.Add(-1)
	r := joinResult{waited: true, claim: f.claim}
	select {
	case <-f.done:
		select {
		case <-leave:
			// It holds what a service answered during the build, and that has no kept
			// response to say whether it has ended. This read wouldn't have waited for it.
		default:
			r.older = f.older
		}
	case <-leave:
	case <-ctx.Done():
		buildJoinCancelled.Add(1)
		r.err = ctx.Err()
	}
	buildJoinTotal.Add(1)
	buildJoinWait.observe(time.Since(start))
	return r
}

// joinBuildFellThrough counts a joiner whose lookup after the wait still
// missed (the build failed, was cancelled, can't share its answer, or its cell was
// declined): it resolves for itself.
func joinBuildFellThrough() { buildJoinFellThrough.Add(1) }

// ── metrics (bounded: counters and one fixed-bucket histogram, no key, no
// identity) ──────────────────────────────────────────────────────────────────

var (
	buildInflight        atomic.Int64
	buildJoinWaiting     atomic.Int64
	buildJoinTotal       atomic.Uint64
	buildJoinFellThrough atomic.Uint64
	buildJoinCancelled   atomic.Uint64
	buildJoinWait        = newSecondsHistogram()
	buildMetricsOnce     sync.Once
)

func init() {
	if cache.Disabled() {
		return
	}
	registerBuildFlightMetrics()
}

func registerBuildFlightMetrics() {
	buildMetricsOnce.Do(func() {
		expvar.Publish("snowplow_build_inflight", expvar.Func(func() any { return buildInflight.Load() }))
		expvar.Publish("snowplow_build_join_waiting", expvar.Func(func() any { return buildJoinWaiting.Load() }))
		expvar.Publish("snowplow_build_join_total", expvar.Func(func() any { return buildJoinTotal.Load() }))
		expvar.Publish("snowplow_build_join_fell_through_total", expvar.Func(func() any { return buildJoinFellThrough.Load() }))
		expvar.Publish("snowplow_build_join_cancelled_total", expvar.Func(func() any { return buildJoinCancelled.Load() }))
		expvar.Publish("snowplow_build_join_wait_seconds", expvar.Func(func() any { return buildJoinWait.snapshot() }))
	})
}

// secondsHistogram is a fixed-bucket duration histogram, cumulative as
// Prometheus reads it: le_<bound> counts observations <= the bound.
type secondsHistogram struct {
	bounds []float64
	counts []atomic.Uint64 // len(bounds)+1; the last is +Inf
	sumUs  atomic.Uint64
	n      atomic.Uint64
}

func newSecondsHistogram() *secondsHistogram {
	b := []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30}
	return &secondsHistogram{bounds: b, counts: make([]atomic.Uint64, len(b)+1)}
}

func (h *secondsHistogram) observe(d time.Duration) {
	s := d.Seconds()
	i := 0
	for i < len(h.bounds) && s > h.bounds[i] {
		i++
	}
	h.counts[i].Add(1)
	h.sumUs.Add(uint64(d.Microseconds()))
	h.n.Add(1)
}

func (h *secondsHistogram) reset() {
	for i := range h.counts {
		h.counts[i].Store(0)
	}
	h.sumUs.Store(0)
	h.n.Store(0)
}

func (h *secondsHistogram) snapshot() map[string]any {
	out := map[string]any{
		"count":   h.n.Load(),
		"sum_sec": float64(h.sumUs.Load()) / 1e6,
	}
	var cum uint64
	buckets := make(map[string]uint64, len(h.counts))
	for i := range h.bounds {
		cum += h.counts[i].Load()
		buckets[boundLabel(h.bounds[i])] = cum
	}
	cum += h.counts[len(h.bounds)].Load()
	buckets["+Inf"] = cum
	out["buckets"] = buckets
	return out
}

func boundLabel(b float64) string {
	switch b {
	case 0.01:
		return "0.01"
	case 0.05:
		return "0.05"
	case 0.1:
		return "0.1"
	case 0.25:
		return "0.25"
	case 0.5:
		return "0.5"
	case 1:
		return "1"
	case 2:
		return "2"
	case 5:
		return "5"
	case 10:
		return "10"
	}
	return "30"
}

// ── the /call call sites (widgets.go, restactions.go) ───────────────────────

// isNestedLoopbackRequest reports a request that is a nested resolve's HTTP
// re-entry: it carries the loopback guard's headers (nested_resolve_ingest.go).
// Such a request neither joins nor leads a build, so no wait can run through
// the loopback (a build waiting on a request that waits on that build).
func isNestedLoopbackRequest(req *http.Request) bool {
	return req.Header.Get(cache.NestedDepthHeader) != "" ||
		req.Header.Get(cache.ResolveAncestorsHeader) != ""
}

// joinableRequest is the one predicate for "this /call takes part in the
// single flight of its own L1 key": a real customer lookup (not a demand
// revalidation, which resolves and never reads a cell), a key the cache will
// serve (#95), and not a nested loopback re-entry.
func joinableRequest(req *http.Request, demand bool, handle cacheHandle, inputs *cache.ResolvedKeyInputs, key string) bool {
	return !demand && handle != nil && key != "" && serveFromCacheEligible(inputs) &&
		!isNestedLoopbackRequest(req)
}

// awaitInFlightBuild is the join step a /call runs BEFORE its L1 lookup. A build
// in flight is waited for; an unstarted claim of its key is taken over (the
// caller then builds it: see leadBuild) instead of waited for. A cancelled
// caller returns at once; its lookup and resolve then fail on its own ctx like
// any cancelled request. The caller MUST defer the result's endPromoted().
func awaitInFlightBuild(ctx context.Context, joinable bool, key string) joinResult {
	if !joinable {
		return joinResult{}
	}
	r := joinBuild(ctx, key, true)
	switch {
	case r.promoted != nil:
		cache.NoteFirstLoginLane(cache.LaneCallPromoted)
	case r.waited && r.claim:
		cache.NoteFirstLoginLane(cache.LaneCallJoinedClaim)
	default:
		cache.NoteFirstLoginLane(cache.LaneCallNoClaim)
	}
	return r
}

// leadBuild is the step a /call runs once its lookup missed and it is about to
// resolve: it registers the key (when joinable) and returns the end func to
// defer, and the flight when this call leads it (nil: it does not). A joiner that
// waited and still missed counts as fell-through here. A call that took a claim
// over leads that claim.
func leadBuild(joinable bool, joined joinResult, key string) (end func(), lead *buildFlight) {
	if !joinable {
		return func() {}, nil
	}
	if joined.promoted != nil {
		return joined.promoted.complete, joined.promoted
	}
	if joined.waited {
		joinBuildFellThrough()
	}
	end, lead, _ = beginBuildState(key)
	return end, lead
}

// seedAwaitInFlightBuild is the seeds' join step (seedOneWidget /
// seedOneRestaction): when another build of the SAME key is in flight, wait for
// it, then re-apply the mode's OWN skip rule (seedSkipDecision, the one
// derivation: boot and rbac-shift skip a live cell, keepwarm skips by age,
// gvr-discovered never skips except its resume) and report skip=true when it
// says so. There is no separate liveness rule here: a build that left a cell the
// mode would not skip (gvr-discovered must re-resolve to record its dep edge,
// F4-C3) is resolved by this seed as before. A build that left nothing (it
// failed or was cancelled) is resolved by this seed too. A cancelled seed
// returns skip=false and fails on its own ctx at the admission.
func seedAwaitInFlightBuild(ctx context.Context, mode seedScopeMode, handle cacheHandle, key, class, target string) (skip bool) {
	jr := joinBuild(ctx, key, false)
	if !jr.waited || jr.err != nil || handle == nil {
		return false
	}
	if seedSkipDecision(ctx, mode, handle, key, class, target) {
		return true
	}
	joinBuildFellThrough()
	return false
}

// resetBuildFlightForTest clears the registry and the counters.
func resetBuildFlightForTest() {
	builds.m.Range(func(k, _ any) bool { builds.m.Delete(k); return true })
	buildInflight.Store(0)
	buildJoinWaiting.Store(0)
	buildJoinTotal.Store(0)
	buildJoinFellThrough.Store(0)
	buildJoinCancelled.Store(0)
	buildJoinWait.reset()
}
