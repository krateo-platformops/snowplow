// unreadable_note.go — the note "this type could not be read": an informer that
// did not sync within a wait, and a live LIST of the type that failed after it.
//
// WaitForGVRSync has no memory. A type that exists and cannot be read (a
// conversion webhook that is gone: each LIST is a 500) never syncs its informer,
// and each read of it in a prewarm pass ran out the whole wait before it asked
// the apiserver and got the same failure. With the note the next read asks the
// apiserver at once. The first LIST that succeeds removes it.
//
// THE NOTE IS THE COPY'S, not the type's name: it is a field of the
// storeInstance, so a type that is removed and comes back starts without it, and
// a read that began before the removal writes to the old copy, which nobody asks
// any more. Two reads at the same moment can set and clear it in either order;
// the worst outcome is one wait too many or one wait less.
package cache

import "k8s.io/apimachinery/pkg/runtime/schema"

// UnreadableNote is the note of one informer copy. The zero value (no informer)
// never holds, and setting or clearing it does nothing.
type UnreadableNote struct{ in *storeInstance }

// UnreadableNoteFor returns the note of gvr's informer as registered now. Take it
// before the wait it is about.
func (rw *ResourceWatcher) UnreadableNoteFor(gvr schema.GroupVersionResource) UnreadableNote {
	return UnreadableNote{in: rw.liveInstance(gvr)}
}

// Holds reports whether a read should ask the apiserver without waiting for the
// informer. The informer is asked first: once it has synced, the note says nothing.
func (n UnreadableNote) Holds() bool {
	return n.in != nil && !n.in.gi.Informer().HasSynced() && n.in.unreadable.Load()
}

// Set notes that the wait ran out and the LIST after it failed.
func (n UnreadableNote) Set() {
	if n.in != nil {
		n.in.unreadable.Store(true)
	}
}

// Clear removes the note: a LIST succeeded.
func (n UnreadableNote) Clear() {
	if n.in != nil {
		n.in.unreadable.Store(false)
	}
}
