// watch_signs_fortest.go: test seams of watch_signs.go for the packages that serve
// answers and streams. Production MUST NOT call them; same convention as the other
// *ForTest seams outside _test.go.

package cache

import (
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SetWatchSignsClockForTest installs now as the clock of the watch signs and returns the
// restore.
func SetWatchSignsClockForTest(now func() time.Time) (restore func()) {
	prev := watchSignsClock.Swap(&now)
	return func() { watchSignsClock.Store(prev) }
}

// SetWatchQuietForTest makes gvr quiet in the process's watcher, as 75 s without a sign
// do, or ends that, as the last step of an end does.
func SetWatchQuietForTest(gvr schema.GroupVersionResource, quiet bool) {
	b := liveWatchSigns.Load()
	b.mu.Lock()
	defer b.unlock()
	s := b.signsForTestLocked(gvr)
	if quiet {
		now := watchSignsNow()
		s.last.Store(now)
		s.periodic.Store(true)
		s.startLocked()
		b.reviewLocked(now)
	} else {
		s.allTold = true
		s.endLocked()
		b.reviewLocked(watchSignsNow())
	}
}

// SetWatchLastSignForTest makes gvr a type of the process's watcher whose watch sends
// periodic signs and gave its last one that long ago.
func SetWatchLastSignForTest(gvr schema.GroupVersionResource, ago time.Duration) {
	b := liveWatchSigns.Load()
	b.mu.Lock()
	defer b.unlock()
	s := b.signsForTestLocked(gvr)
	now := watchSignsNow()
	s.last.Store(now - int64(ago))
	s.watch = nil               // else its opening could be later than that sign
	if !s.periodic.Swap(true) { // a later sign tells nobody, as in heard
		b.reviewLocked(now)
	}
}

func (b *watchSignBook) signsForTestLocked(gvr schema.GroupVersionResource) *watchSigns {
	if b.live[gvr] == nil {
		b.live[gvr] = &watchSigns{gvr: gvr, book: b}
	}
	return b.live[gvr]
}
