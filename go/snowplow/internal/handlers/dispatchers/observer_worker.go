package dispatchers

// observer_worker.go — the hand-off the sandbox observers share (#1735 served-objects, #1759 read-set).
//
// An observer is a hook a program registers to learn what a top-level customer call did. Both
// observers hand their notification to a bounded queue and one worker goroutine calls the hook, so
// a hook that is slow, takes locks or panics never delays or breaks a serve:
//
//   - a full queue drops the notification and says so (a WARN with the running drop count, the
//     first drop and then every servedDropLogEvery-th), never blocking and never growing without bound;
//   - a panic in the hook is recovered and logged; it kills neither the worker nor a serve;
//   - a replaced registration's worker drains what it was already handed and ends.
//
// The request's context rides along for trace correlation only, detached from its cancellation.

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

type observerNote[T any] struct {
	ctx context.Context // the request's values (trace correlation), never its cancellation
	v   T
}

// observerWorker is one registration: the hook, its queue and its worker.
type observerWorker[T any] struct {
	label     string // "served-objects", "read-set": in the log messages
	subsystem string
	fn        func(T)
	queueCap  int
	queue     chan observerNote[T]
	done      chan struct{} // closed when this registration is replaced: the worker drains and ends
	stopped   chan struct{} // closed when the worker has ended
	dropped   atomic.Uint64
}

// startObserverWorker starts the worker of a new registration.
func startObserverWorker[T any](label, subsystem string, queueCap int, fn func(T)) *observerWorker[T] {
	w := &observerWorker[T]{label: label, subsystem: subsystem, fn: fn, queueCap: queueCap,
		queue: make(chan observerNote[T], queueCap), done: make(chan struct{}), stopped: make(chan struct{})}
	go w.run()
	return w
}

// replaceObserverWorker swaps slot's registration for next (nil removes) and waits for the
// replaced worker to drain.
func replaceObserverWorker[T any](slot *atomic.Pointer[observerWorker[T]], next *observerWorker[T]) {
	if prev := slot.Swap(next); prev != nil {
		close(prev.done)
		<-prev.stopped
	}
}

func (w *observerWorker[T]) run() {
	defer close(w.stopped)
	for {
		select {
		case n := <-w.queue:
			w.call(n)
		case <-w.done:
			for { // what the replaced observer was already handed is still its to see
				select {
				case n := <-w.queue:
					w.call(n)
				default:
					return
				}
			}
		}
	}
}

func (w *observerWorker[T]) call(n observerNote[T]) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(n.ctx, w.label+" observer panicked; the notification is lost",
				slog.String("subsystem", w.subsystem), slog.Any("panic", r))
		}
	}()
	w.fn(n.v)
}

// notify queues v for the hook without blocking.
func (w *observerWorker[T]) notify(ctx context.Context, v T) {
	n := observerNote[T]{ctx: pagebudget.Detach(ctx), v: v}
	select {
	case w.queue <- n:
	default:
		d := w.dropped.Add(1)
		if d == 1 || d%servedDropLogEvery == 0 {
			slog.WarnContext(ctx, w.label+" observer queue is full; a notification was dropped",
				slog.String("subsystem", w.subsystem),
				slog.Uint64("dropped_total", d), slog.Int("queue_cap", w.queueCap))
		}
	}
}
