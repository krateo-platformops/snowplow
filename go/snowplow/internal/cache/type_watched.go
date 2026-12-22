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
//     (afterFirstList), a confirmation pass (applyConfirmLocked, which all three
//     passes share) and the install of a store swap (installBuild).
//
// It replaces the mark a type got at its REGISTRATION, when discovery found it: that
// one came before the first LIST, so the refresh it asked for read the apiserver, and
// the objects of the first LIST were missed all the same.

package cache

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// noteTypeWatchedLocked raises gvr's event if gvr is servable and has not raised one
// since its registration, and reports whether gvr is servable. rw.mu held for writing.
//
// The event runs on a goroutine of its own, never under rw.mu: it walks the
// dependency index and hands keys to the refresher. It does not run on the caller's
// goroutine after the unlock either, because one caller is a customer's request
// (ConfirmResourceType, informer_dispatch.go).
func (rw *ResourceWatcher) noteTypeWatchedLocked(gvr schema.GroupVersionResource) bool {
	if _, ok := rw.servableLocked(gvr); !ok {
		return false
	}
	if _, raised := rw.typeWatched[gvr]; raised || rw.stopRequestedLocked() {
		return true
	}
	setMember(&rw.typeWatched, gvr, true)
	rw.goroutineWG.Add(1)
	go func() {
		defer rw.goroutineWG.Done()
		workclass.ClearGoroutine() // the event is nobody's request
		Deps().OnResourceTypeWatched(gvr)
	}()
	return true
}

// afterFirstList runs on gvr's sync goroutine once the informer has listed.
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
func (rw *ResourceWatcher) afterFirstList(gvr schema.GroupVersionResource, hasSynced func() bool, stop <-chan struct{}) {
	if !hasSynced() {
		return // stopped before the first LIST
	}
	servable, primed, broken := rw.noteFirstList(gvr)
	if servable {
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
	rw.ConfirmResourceType(context.Background(), gvr)
}

func (rw *ResourceWatcher) noteFirstList(gvr schema.GroupVersionResource) (servable bool, primed <-chan struct{}, broken bool) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	servable = rw.noteTypeWatchedLocked(gvr)
	if in := rw.instances[gvr]; in != nil {
		primed = in.primed
	}
	_, broken = rw.watchBroken[gvr]
	return servable, primed, broken
}
