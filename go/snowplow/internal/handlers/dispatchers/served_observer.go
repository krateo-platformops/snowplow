package dispatchers

// served_observer.go — #1735: the served-objects observer.
//
// WHAT IT IS. A hook a program registers to learn which objects snowplow has just
// SERVED to a top-level customer call: after the 2xx body of a restactions or widgets
// /call is written, the observer is handed the exact objects (group/resource,
// namespace, name) the served cell depends on. Production never registers one: the
// hook is nil, and every notify site is then a single atomic load and a return (no
// counter, header, span or log moves; TestServedObserver_NilObserverChangesNothing).
// The sandbox's js main registers the fake apiserver's, so a scripted status write
// can start its timer when the visitor is first shown an object instead of when the
// object was written.
//
// WHEN IT IS CALLED. For exactly the population customerServe counts (customer_serves.go,
// isTopLevelCustomerCall) and nothing else, so a refresher refill, a seed, a prewarm
// walk, a demand revalidation, a stale re-run, an export page and a nested self-loopback
// never reach it: the same gate, not a copy of it. It is called for a fresh hit, a stale
// hit and a cold resolve alike, and never for a refused call (nothing was served) or for
// a response that is not a 2xx body (the sites below call it after writeResolvedJSON,
// and only where the body written is the served cell's).
//
// WHAT IT RECEIVES. Exact object edges only (cache.DepKey with a name; a list edge, name
// "*", names no object): no identity (no user, group or token), no key, no body.
//
//   - A serve of a RESIDENT cell (a fresh or stale hit, a seeded cell) reads the cell's
//     edges from the dependency tracker, cache.Deps().EdgesUnder(key).
//   - A COLD serve reads the edges its own resolve recorded, from the resolve's dep-gen
//     sink (cache.DepGenDepsFromContext). It does not read the tracker: a cold serve
//     whose cell is not resident (a Put gate declined it, the Put was refused, or a
//     concurrent call of the same key ended declined and stripped the key's edges,
//     releaseUnstored) has no edges under its key by the time the body is written, yet
//     its resolve read the objects all the same. The sink is that resolve's own record,
//     and is filled before the cap check, so it is complete even when
//     DEPS_MAX_RECORDS dropped the tracker's edge.
//   - Three cold causes carry no resolve record by construction
//     (TestServedObserver_EveryColdCauseResolvesUnderADepGenSink): cache_off and cache_off_l1 (no
//     key is minted, so nothing is recorded anywhere) and dry_run (an inert resolve records nothing).
//     Cache off is refused at setup, not per serve: SetServedObjectsObserver returns an error
//     (ServedObserverAvailable), the sandbox's js main stops at boot on it ("served rules need
//     the cache on"), and the fake refuses to load `served` rules when told the observer is
//     unavailable (fakeapiserver Options.ServedObserverUnavailable). A dry run is no serve the
//     visitor sees: it never arms and logs nothing. The per-serve WARN of a cold serve with no
//     record at all stays as the last resort for any path not named here.
//   - An edge a RESIDENT cell lacks because the tracker's cap dropped it cannot be read
//     back. That is not worked around: the observer sees nothing for that cell, and a
//     WARN names the state (servedEdgesCapWarning), once per process.
//
// IT NEVER BLOCKS THE SERVE. The notify site copies the edges and puts them on a bounded
// queue (servedQueueCap); one worker goroutine calls the observer. A full queue drops
// the notification and says so (a WARN with the running drop count, then once per
// servedDropLogEvery drops), never blocking and never growing without bound. The
// observer is therefore called off the request goroutine, shortly after the body is
// written, and may take locks or run slowly: it delays later notifications, not a serve.
// A panic in the observer is recovered and logged; it kills neither the worker nor a serve.
//
// ONCE-NESS is the observer's: this hook reports every qualifying serve, the same
// object again on a page served again. The fake apiserver arms a rule once per object
// uid.

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

// ServedObjectsObserver receives the objects one top-level customer call was served: the exact
// object edges of the cell it answered with. It must not retain the slice. See the file comment.
type ServedObjectsObserver func(objs []cache.DepKey)

const (
	// servedQueueCap bounds the notifications waiting for the worker. One per served call; the
	// sandbox serves one visitor, so a page's few calls never come near it.
	servedQueueCap = 256
	// servedDropLogEvery spaces the WARN of a full queue: the first drop and every Nth after it.
	servedDropLogEvery = 100
)

type servedNote struct {
	ctx  context.Context // the request's values (trace correlation), never its cancellation
	objs []cache.DepKey
}

// servedObserverState is one registration: the observer, its queue and its worker.
type servedObserverState struct {
	fn      ServedObjectsObserver
	queue   chan servedNote
	done    chan struct{} // closed when this registration is replaced: the worker drains and ends
	stopped chan struct{} // closed when the worker has ended
	dropped atomic.Uint64
}

var (
	// servedObserver is nil in production. SetServedObjectsObserver is its only writer.
	servedObserver atomic.Pointer[servedObserverState]
	servedSetMu    sync.Mutex
	// servedEdgesCapWarned makes the cap warning once per process.
	servedEdgesCapWarned atomic.Bool
)

// SetServedObjectsObserver registers fn as the served-objects observer, replacing any earlier
// one; nil removes it. Call it at program start, before the server takes requests (the sandbox's
// js main does; nothing in the server build does). A replaced observer's worker drains what it
// was already handed and ends.
//
// It returns an error, and registers nothing, when the observer could never be told anything
// (ServedObserverAvailable): a caller that needs it must stop at boot on that error.
func SetServedObjectsObserver(fn ServedObjectsObserver) error {
	servedSetMu.Lock()
	defer servedSetMu.Unlock()
	var next *servedObserverState
	if fn != nil {
		if err := ServedObserverAvailable(); err != nil {
			return err
		}
		next = &servedObserverState{fn: fn, queue: make(chan servedNote, servedQueueCap), done: make(chan struct{}), stopped: make(chan struct{})}
		go next.run()
	}
	if prev := servedObserver.Swap(next); prev != nil {
		close(prev.done)
		<-prev.stopped
	}
	return nil
}

// ServedObserverAvailable returns nil when a served-objects observer can ever be told something,
// and otherwise why not: with the resolved-output cache off (CACHE_ENABLED, RESOLVED_CACHE_ENABLED)
// no key is minted and no dependency edge is recorded, so every serve is cold with nothing to
// report. A program that depends on the observer (the sandbox with `served` rules) fails at boot
// on this error, rather than running with its rules silently inert.
func ServedObserverAvailable() error {
	if !cache.ResolvedCacheEnabled() {
		return errors.New("served rules need the cache on: the served-objects observer reads dependency edges, and none is recorded while CACHE_ENABLED or RESOLVED_CACHE_ENABLED is off")
	}
	return nil
}

func (st *servedObserverState) run() {
	defer close(st.stopped)
	for {
		select {
		case n := <-st.queue:
			st.call(n)
		case <-st.done:
			for { // what the replaced observer was already handed is still its to see
				select {
				case n := <-st.queue:
					st.call(n)
				default:
					return
				}
			}
		}
	}
}

func (st *servedObserverState) call(n servedNote) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(n.ctx, "served-objects observer panicked; the notification is lost",
				slog.String("subsystem", "served_observer"), slog.Any("panic", r))
		}
	}()
	st.fn(n.objs)
}

// notify queues objs for the observer without blocking.
func (st *servedObserverState) notify(ctx context.Context, objs []cache.DepKey) {
	n := servedNote{ctx: pagebudget.Detach(ctx), objs: objs}
	select {
	case st.queue <- n:
	default:
		d := st.dropped.Add(1)
		if d == 1 || d%servedDropLogEvery == 0 {
			slog.WarnContext(ctx, "served-objects observer queue is full; a notification was dropped",
				slog.String("subsystem", "served_observer"),
				slog.Uint64("dropped_total", d), slog.Int("queue_cap", servedQueueCap))
		}
	}
}

// exactObjects keeps the edges that name one object: not a list edge (name "*", or "").
func exactObjects(edges []cache.DepKey) []cache.DepKey {
	var out []cache.DepKey
	for _, e := range edges {
		if e.Name == "" || e.Name == "*" {
			continue
		}
		out = append(out, e)
	}
	return out
}

// servedObjects is the ONE place that decides where the objects of a serve are read from, by the
// serve's outcome; every serve site calls it right after the body was written. resolveCtx is the
// resolve's context for a cold serve (nil for a serve of a resident cell); key is the cell's key.
// No-op without an observer, on a call customerServe does not count, and on one that was refused.
//
//   - cold: the resolve's own dep-gen sink (see the file comment). A cold serve whose ctx carries
//     no sink is said loudly (a WARN) and reports nothing: no other source is read in its place.
//   - fresh or stale (a hit, a seeded cell): the tracker's edges under key.
func (s *customerServe) servedObjects(resolveCtx context.Context, key string) {
	st := servedObserver.Load()
	if st == nil || !s.servable() || cache.Inert(s.ctx) {
		return // a dry run is no serve the visitor sees: it never arms and says nothing
	}
	var edges []cache.DepKey
	if s.outcome == serveOutcomeCold {
		var ok bool
		if edges, _, ok = cache.DepGenDepsFromContext(resolveCtx); !ok {
			slog.WarnContext(s.ctx, "a cold serve's resolve carries no dependency record; the served-objects observer sees nothing for it (#1735)",
				slog.String("subsystem", "served_observer"), slog.String("cause", s.cause))
			return
		}
	} else {
		edges = cache.Deps().EdgesUnder(key)
	}
	objs := exactObjects(edges)
	if len(objs) == 0 && cache.Deps().Stats().RecordDroppedCap > 0 && servedEdgesCapWarned.CompareAndSwap(false, true) {
		// The cell may have lost its edge to the DEPS_MAX_RECORDS cap: the observer can not be told
		// what it was served, and a rule waiting on it will not arm. Said, not worked around.
		// No key, rule or object is logged: a key hash folds identity inputs, and a cell that lost its edge has no object to name.
		slog.WarnContext(s.ctx, "served rule may miss an object: the dependency tracker has dropped records at its cap (#1735)",
			slog.String("subsystem", "served_observer"),
			slog.Uint64("dropped_records", cache.Deps().Stats().RecordDroppedCap))
	}
	if len(objs) > 0 {
		st.notify(s.ctx, objs)
	}
}

// servable reports whether this call was a counted top-level customer call that was served (not
// refused): the one population the observer is told about.
func (s *customerServe) servable() bool {
	return s.counted && s.decided && s.outcome != serveOutcomeRefused
}
