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
// WHAT A JOINER RECEIVES. Never anything from the build: it only waits, then
// reads L1 under the key it minted itself from its own identity. A different
// identity mints a different key, finds no flight and resolves for itself, and
// the same-key case hands it exactly the cell L1 would have handed it anyway.
// There is no result channel to leak through.
//
// ERRORS AND CANCELLATION. The wait is bound to the joiner's own ctx; a
// cancelled joiner just leaves. A leader that fails, is cancelled or panics
// still ends the flight (deferred), which wakes every joiner; their lookup
// misses and they resolve for themselves, once, without joining again (the
// call site joins before the lookup only), so a failing leader never builds a
// serial chain of waiters and no request ever inherits another's error.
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
)

type buildFlight struct {
	done chan struct{}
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

// beginBuild registers key as being built. leader is false (and end a no-op)
// when a build for key is already in flight: the caller is then not the
// builder of record. end is idempotent; call it with defer.
func beginBuild(key string) (end func(), leader bool) {
	if key == "" {
		return func() {}, false
	}
	f := &buildFlight{done: make(chan struct{})}
	if _, busy := builds.m.LoadOrStore(key, f); busy {
		return func() {}, false
	}
	buildInflight.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			builds.m.CompareAndDelete(key, f)
			buildInflight.Add(-1)
			close(f.done)
		})
	}, true
}

// buildInFlight reports whether a build for key is in flight (tests, and the
// lane's gauge reasoning).
func buildInFlight(key string) bool {
	_, ok := builds.m.Load(key)
	return ok
}

// joinBuild waits for the in-flight build of key, if any. waited reports
// whether a build was in flight; err is the caller's ctx error when it left
// first. The caller then runs its own lookup either way.
func joinBuild(ctx context.Context, key string) (waited bool, err error) {
	if key == "" {
		return false, nil
	}
	v, busy := builds.m.Load(key)
	if !busy {
		return false, nil
	}
	f := v.(*buildFlight)
	start := time.Now()
	buildJoinWaiting.Add(1)
	defer buildJoinWaiting.Add(-1)
	select {
	case <-f.done:
		buildJoinTotal.Add(1)
		buildJoinWait.observe(time.Since(start))
		return true, nil
	case <-ctx.Done():
		buildJoinTotal.Add(1)
		buildJoinCancelled.Add(1)
		buildJoinWait.observe(time.Since(start))
		return true, ctx.Err()
	}
}

// joinBuildFellThrough counts a joiner whose lookup after the wait still
// missed (the build failed, was cancelled, or its cell was declined): it
// resolves for itself.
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

// awaitInFlightBuild is the join step a /call runs BEFORE its L1 lookup. It
// returns whether a build was waited for. A cancelled caller returns at once;
// its lookup and resolve then fail on its own ctx like any cancelled request.
func awaitInFlightBuild(ctx context.Context, joinable bool, key string) (waited bool) {
	if !joinable {
		return false
	}
	waited, _ = joinBuild(ctx, key)
	return waited
}

// leadBuild is the step a /call runs once its lookup missed and it is about to
// resolve: it registers the key (when joinable) and returns the end func to
// defer. A joiner that waited and still missed counts as fell-through here.
func leadBuild(joinable, waited bool, key string) (end func()) {
	if !joinable {
		return func() {}
	}
	if waited {
		joinBuildFellThrough()
	}
	end, _ = beginBuild(key)
	return end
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
	waited, err := joinBuild(ctx, key)
	if !waited || err != nil || handle == nil {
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
