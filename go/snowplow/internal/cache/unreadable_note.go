// unreadable_note.go — the note "this type could not be read": an informer that
// did not sync within a wait, and a live LIST of the type that failed after it.
//
// WaitForGVRSync has no memory. A type that exists and cannot be read (a
// conversion webhook that is gone: each LIST is a 500) never syncs its informer,
// and each read of it in a prewarm pass ran out the whole wait before it asked
// the apiserver and got the same failure. With the note the next read asks the
// apiserver at once.
//
// WHAT REMOVES IT: a LIST that covers the one that failed, so one of the whole
// type or one of the same namespace. A namespace without objects of the type has
// nothing to convert and is listed fine while the type still can't be read.
//
// THE NOTE IS THE COPY'S, not the type's name: it is a field of the
// storeInstance, so a type that is removed and comes back starts without it, and
// a read that began before the removal writes to the old copy, which nobody asks
// any more. Two reads at the same moment can set and clear it in either order;
// the worst outcome is one wait too many or one wait less.
//
// WHEN THE TYPE IS WATCHED AT LAST (type_watched.go), what the passes could not
// prepare because of it is still missing: it has no stored answer that the
// type's event could mark, and the passes don't come back to it: what was declined is
// not retried, and what fails again and again is given up. So
// a type that ever had a note tells the prewarm engine (onUnreadableTypeWatched),
// once per registration. "Ever" and not "still": a LIST that succeeds just before
// the informer syncs removes the note. A store swap hands it to the new copy.
// A LIST that fails only after the event tells the engine itself (Set). That can't go
// round: a read that begins after the event finds the informer synced and does not wait,
// and a note taken after the event tells nobody.
// Only the reads of a prewarm pass set a note, so a type that nothing prepared
// reads tells nobody anything.
package cache

import (
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// UnreadableNote is the note of one informer copy. The zero value (no informer)
// never holds, and setting or clearing it does nothing.
type UnreadableNote struct {
	rw *ResourceWatcher
	in *storeInstance
	// watched: the type's event was over or under way when the note was taken.
	watched bool
}

// UnreadableNoteFor returns the note of gvr's informer as registered now. Take it
// before the wait it is about.
func (rw *ResourceWatcher) UnreadableNoteFor(gvr schema.GroupVersionResource) UnreadableNote {
	if rw == nil {
		return UnreadableNote{}
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	_, watched := rw.typeWatched[gvr]
	return UnreadableNote{rw: rw, in: rw.instances[gvr], watched: watched}
}

// Holds reports whether a read should ask the apiserver without waiting for the
// informer. The informer is asked first: once it has synced, the note says nothing.
func (n UnreadableNote) Holds() bool {
	return n.in != nil && !n.in.gi.Informer().HasSynced() && n.in.unreadable.Load() != nil
}

// Set notes that the wait ran out and the LIST after it failed: that of namespace,
// or of the whole type if it is empty. The LIST can take long: if the type's event came
// after the note was taken, the event knew nothing of it, and the engine is told here.
func (n UnreadableNote) Set(namespace string) {
	if n.in == nil {
		return
	}
	n.in.unreadable.Store(&namespace)
	if raised := n.rw.markEverUnreadable(n.in.gvr); raised && !n.watched {
		tellUnreadableTypeWatched(n.in.gvr)
	}
}

// markEverUnreadable marks the copy that is registered now, which a store swap may have
// put in the place of the note's, and reports whether the type's event was raised. The
// event is raised, and a swap copies the mark, under rw.mu: whoever comes second sees
// what the first one wrote.
func (rw *ResourceWatcher) markEverUnreadable(gvr schema.GroupVersionResource) (raised bool) {
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	if in := rw.instances[gvr]; in != nil {
		in.everUnreadable.Store(true)
	}
	_, raised = rw.typeWatched[gvr]
	return raised
}

// Clear removes the note if the LIST that succeeded, of namespace or of the whole
// type, covers the one that failed.
func (n UnreadableNote) Clear(namespace string) {
	if n.in == nil {
		return
	}
	if failed := n.in.unreadable.Load(); failed != nil && (namespace == "" || namespace == *failed) {
		n.in.unreadable.CompareAndSwap(failed, nil)
	}
}

// onUnreadableTypeWatched is the prewarm engine's: the cache cannot import it.
var onUnreadableTypeWatched atomic.Pointer[func(schema.GroupVersionResource)]

// SetUnreadableTypeWatchedHook names what is called when a type that could not be
// read is watched for the first time; nil for nothing. It is called on the goroutine of
// the type's event, which others wait for, or of a read: fn must not block. More than
// one call for one registration is possible.
func SetUnreadableTypeWatchedHook(fn func(schema.GroupVersionResource)) {
	onUnreadableTypeWatched.Store(&fn)
}

// tellIfUnreadable is the end of the type's event for the copy in.
func (in *storeInstance) tellIfUnreadable() {
	if in == nil || !in.everUnreadable.Load() {
		return
	}
	tellUnreadableTypeWatched(in.gvr)
}

func tellUnreadableTypeWatched(gvr schema.GroupVersionResource) {
	if fn := onUnreadableTypeWatched.Load(); fn != nil && *fn != nil {
		(*fn)(gvr)
	}
}
