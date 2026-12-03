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
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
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
func SetServedObjectsObserver(fn ServedObjectsObserver) {
	servedSetMu.Lock()
	defer servedSetMu.Unlock()
	var next *servedObserverState
	if fn != nil {
		next = &servedObserverState{fn: fn, queue: make(chan servedNote, servedQueueCap), done: make(chan struct{}), stopped: make(chan struct{})}
		go next.run()
	}
	if prev := servedObserver.Swap(next); prev != nil {
		close(prev.done)
		<-prev.stopped
	}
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
	n := servedNote{ctx: context.WithoutCancel(ctx), objs: objs}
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

// servedCellObjects notifies the observer of the objects the resident cell stored under key was
// served from. Call it right after the cell's body was written. No-op without an observer, on a
// call customerServe does not count, and on one that was refused.
func (s *customerServe) servedCellObjects(key string) {
	st := servedObserver.Load()
	if st == nil || !s.servable() {
		return
	}
	objs := exactObjects(cache.Deps().EdgesUnder(key))
	if len(objs) == 0 && cache.Deps().Stats().RecordDroppedCap > 0 && servedEdgesCapWarned.CompareAndSwap(false, true) {
		// The cell may have lost its edge to the DEPS_MAX_RECORDS cap: the observer can not be told
		// what it was served, and a rule waiting on it will not arm. Said, not worked around.
		slog.WarnContext(s.ctx, "a served cell has no object edge while the dependency tracker has dropped records at its cap; the served-objects observer sees nothing for it (#1735)",
			slog.String("subsystem", "served_observer"), slog.String("key_hash", redact.Digest(key)))
	}
	if len(objs) > 0 {
		st.notify(s.ctx, objs)
	}
}

// servedLiveObjects notifies the observer of the objects a cold serve's own resolve read, from the
// resolve's dep-gen sink under ctx (the resolve's context). Call it right after the body was
// written. See the file comment for why the tracker is not read here.
func (s *customerServe) servedLiveObjects(ctx context.Context) {
	st := servedObserver.Load()
	if st == nil || !s.servable() {
		return
	}
	edges, _, ok := cache.DepGenDepsFromContext(ctx)
	if !ok {
		return
	}
	if objs := exactObjects(edges); len(objs) > 0 {
		st.notify(s.ctx, objs)
	}
}

// servable reports whether this call was a counted top-level customer call that was served (not
// refused): the one population the observer is told about.
func (s *customerServe) servable() bool {
	return s.counted && s.decided && s.outcome != serveOutcomeRefused
}
