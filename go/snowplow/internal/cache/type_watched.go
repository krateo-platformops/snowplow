// type_watched.go — #1787: "snowplow now watches this type" is an event.
//
// THE GAP. A type's informer starts at the first read of the type. Until its first
// LIST has arrived, reads of it are answered by the apiserver, and what a background
// resolve got that way is stored and served. The objects of the first LIST reach the
// handlers as the informer's initial list, which raises no dependency event
// (deps_watch.go). So an object created or changed between such a read and the first
// LIST changed nothing in the store: the answer stayed old until something else
// refreshed it, and since #1724 a stored answer with edges has no time limit.
//
// THE EVENT. The first time a type is SERVABLE after its registration (first LIST
// done, watch healthy, type confirmed), every dependency on it is marked
// (DepTracker.OnResourceTypeWatched). From then on the informer answers the reads
// and its events reach the cells.
//
//   - ONCE PER REGISTRATION (typeWatched, one of perGVRFields). A type that stops
//     being servable and recovers raises nothing: its informer held the objects all
//     along and what changed meanwhile arrives as ordinary events. A teardown forgets
//     the mark, so a new registration raises a new event; a store swap keeps it.
//   - ALSO WITH NO EDGE YET. The event moves the type's sequence, and every accepted
//     Put compares its reads with it (remarkIfDepsMovedFrom): a resolve that read the
//     type before the event and is stored after it is refreshed like the others.
//   - AT EVERY PLACE THAT CAN MAKE A TYPE SERVABLE: the end of the first LIST
//     (watchFirstList), a confirmation pass (applyConfirmLocked, which all three
//     passes share) and the install of a store swap (installBuild).
//   - BEFORE ANYBODY WHO WAITS FOR THE TYPE GOES ON: the event of the first LIST is over
//     when the registration's sync channel closes, and WaitForCacheSync and the barrier
//     of the start (WaitAllInformersSynced) wait for that. Not
//     so if discovery does not know the type yet by then: the channel closes at the end of
//     the LIST, and the event comes with the confirmation, which may take long. A
//     reader that asks IsServable instead can be ahead of it for a moment: client-go says
//     that the LIST is in the store, and the event follows at once. It is refreshed.
//   - A TYPE THAT COULD NOT BE READ ALSO ASKS FOR A PREWARM PASS (unreadable_note.go): what
//     failed because of it has no cell to mark.
//   - A PANIC COSTS THIS ONE EVENT, like any other (raiseTypeWatched), and the event
//     ends with its watcher: Stop waits for one that runs, and none starts after it.
//
// It replaces the mark a type got at its REGISTRATION, when discovery found it: that
// one came before the first LIST, so the refresh it asked for read the apiserver, and
// the objects of the first LIST were missed all the same.

package cache

import (
	"context"
	"log/slog"
	"time"

	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// noteTypeWatchedLocked reports whether gvr is servable and, if it is and no event was
// raised since its registration, returns the event for the caller to run, once, without
// rw.mu: it walks the dependency index and hands keys to the refresher. rw.mu held for
// writing.
func (rw *ResourceWatcher) noteTypeWatchedLocked(gvr schema.GroupVersionResource) (servable bool, event func()) {
	if _, ok := rw.servableLocked(gvr); !ok {
		return false, nil
	}
	if _, raised := rw.typeWatched[gvr]; raised || rw.stopRequestedLocked() {
		return true, nil
	}
	if rw.typeWatched == nil {
		rw.typeWatched = map[schema.GroupVersionResource]chan struct{}{}
	}
	over := make(chan struct{})
	rw.typeWatched[gvr] = over
	tracker := Deps() // read here, so the event stays with the tracker of its watcher
	in := rw.instances[gvr]
	return true, func() {
		defer close(over)
		workclass.ClearGoroutine() // the event is nobody's request
		select {
		case <-rw.stopCh:
		default:
			raiseTypeWatched(tracker, gvr)
			in.tellIfUnreadable() // after the marks: the pass it asks for reads the informer
		}
	}
}

// raiseTypeWatchedLocked is noteTypeWatchedLocked for a caller that holds rw.mu and may be
// a customer's request (ConfirmResourceType, informer_dispatch.go): the event runs on a
// goroutine of its own. It reports whether gvr is servable. rw.mu held for writing.
func (rw *ResourceWatcher) raiseTypeWatchedLocked(gvr schema.GroupVersionResource) bool {
	servable, event := rw.noteTypeWatchedLocked(gvr)
	if event != nil {
		rw.goroutineWG.Add(1)
		go func() {
			defer rw.goroutineWG.Done()
			event()
		}()
	}
	return servable
}

// raiseTypeWatched runs the event under its own recover, as handleDepEvent runs the
// object events: a panic below it (the store, the refresher's queue) is counted and
// logged with them and ends this event, not the process.
func raiseTypeWatched(d *DepTracker, gvr schema.GroupVersionResource) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		depWatchSingleton().counters.workerPanics.Add(1)
		// log-ctx-waiver: worker: the goroutine of a type's event, nobody's request
		slog.Warn("deps.delete_worker.panic",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.Any("panic", rec),
			slog.String("site", "on_resource_type_watched"),
			slog.String("effect", "snowplow watches this type now, and some of the cells that depend on it were "+
				"not told: they stay as they were read before, until the next event on what they read or the "+
				"reaper's missed-mark heal, within one reaper tick"),
		)
	}()
	d.OnResourceTypeWatched(gvr)
}

// WaitTypesWatchedForTest waits until every one of types has raised its event since its
// registration and the event is over; without types, every registered type, except one
// that has listed and still is not servable. A fixture that waits for the registration's
// sync channel or calls WaitForCacheSync needs this only for the types it does not wait
// for, for example when it waits for the event sequence to move (the RBAC types raise an
// event too), or when discovery confirms the type later. Production code MUST NOT call this.
func (rw *ResourceWatcher) WaitTypesWatchedForTest(t interface {
	Helper()
	Fatalf(string, ...any)
}, types ...schema.GroupVersionResource) {
	t.Helper()
	open := func() (left []schema.GroupVersionResource) {
		rw.mu.RLock()
		defer rw.mu.RUnlock()
		all := types
		if len(all) == 0 {
			for gvr, gi := range rw.informers {
				if _, ok := rw.servableLocked(gvr); ok || !gi.Informer().HasSynced() {
					all = append(all, gvr)
				}
			}
		}
		for _, gvr := range all {
			select {
			case <-rw.typeWatched[gvr]: // a nil channel, no event yet, never answers
			default:
				left = append(left, gvr)
			}
		}
		return left
	}
	for end := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		left := open()
		if len(left) == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("no finished watched event (#1787) within 30s for %v", left)
		}
	}
}

// watchFirstList is gvr's sync goroutine. It waits until client-go has the first LIST in
// the store (listed), raises the type's event and then closes ch, the registration's sync
// channel: whoever waited for the type goes on after everybody was told.
//
// A type is normally servable by then: its registration asked discovery at once
// (primeConfirmAsyncLocked). It is not when that question failed or came too early (a
// CRD the apiserver did not list yet), or when the first LIST failed before one
// succeeded, which leaves the watch marked broken. Only a confirmation pass clears
// either, and the next one is up to discoveryRefreshInterval away. Something changed
// just now, so one is made here.
//
// A type whose registration asked nothing (no discovery client yet: the RBAC types of
// the constructor) is left to that pass, unless its watch is marked broken.
func (rw *ResourceWatcher) watchFirstList(gvr schema.GroupVersionResource, listed <-chan struct{}, ch chan struct{}, stop <-chan struct{}) {
	var servable, broken bool
	var primed <-chan struct{}
	arrived := waitInformerSync(listed, ch, stop, func() { servable, primed, broken = rw.noteFirstList(gvr) })
	if !arrived || servable {
		return
	}
	if primed != nil {
		select {
		case <-primed: // the registration's own question is answered
		case <-stop:
			return
		}
		if servable, _, _ = rw.noteFirstList(gvr); servable {
			return
		}
	} else if !broken {
		return
	}
	// log-ctx-waiver: detached: the first LIST ends in the watcher's own time, not in that of what registered the type
	rw.ConfirmResourceType(context.Background(), gvr)
}

// noteFirstList raises gvr's event if gvr is servable, and returns when it is over, also if
// a confirmation pass raised it a moment before.
func (rw *ResourceWatcher) noteFirstList(gvr schema.GroupVersionResource) (servable bool, primed <-chan struct{}, broken bool) {
	rw.mu.Lock()
	servable, event := rw.noteTypeWatchedLocked(gvr)
	over := rw.typeWatched[gvr]
	if in := rw.instances[gvr]; in != nil {
		primed = in.primed
	}
	_, broken = rw.watchBroken[gvr]
	rw.mu.Unlock()
	if event != nil {
		event()
	}
	if over != nil {
		<-over
	}
	return servable, primed, broken
}
