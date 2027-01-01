package cache

// events_in_work.go: which dependency events are finished.
//
// An event takes its number first and makes its marks after (bumpCoordinateGen,
// bumpResourceTypeGen). In between, what depends on it has moved and has no mark
// yet, and nothing is missing. healMissedMarks therefore judges only the events
// that are finished.

import "sync"

// depEventsInWork belongs to depEventSeq, and like it to the process: events are
// handled by the worker, and those of a type outside it too.
var depEventsInWork eventsInWork

// eventsInWork holds, for every event being handled, the last number given before
// it began. The event's own numbers are all higher.
type eventsInWork struct {
	mu    sync.Mutex
	began []uint64
}

// begin signs an event on, before it takes its number. What it returns goes to
// finish, which has to be deferred: an event that panics is finished as well, and
// the marks that it did not make are missing for good.
func (w *eventsInWork) begin() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	seq := depEventSeq.Load()
	w.began = append(w.began, seq)
	return seq
}

// finish signs an event off. Of two that began at the same number it does not
// matter which one goes.
func (w *eventsInWork) finish(began uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, seq := range w.began {
		if seq == began {
			last := len(w.began) - 1
			w.began[i] = w.began[last]
			w.began = w.began[:last]
			return
		}
	}
}

// finishedUpTo is a number up to which every event is finished.
func (w *eventsInWork) finishedUpTo() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	upTo := depEventSeq.Load()
	for _, seq := range w.began {
		upTo = min(upTo, seq)
	}
	return upTo
}
