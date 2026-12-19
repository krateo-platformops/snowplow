// servable_remark.go — #1787: a GVR becoming servable refreshes the resident
// cells whose refresh was declined because that GVR was not servable.
//
// THE DEFECT. A RESTAction api step that GETs a named object of a type whose
// informer has not synced yet (the first read since the pod started: the
// informer starts on demand) gets a 404 that is not definite — WatchedAbsent is
// false while the type is unservable — so the resolve is a stage error and the
// refresh of the resident cell is declined (#547: the cell stays known-stale).
// An object created before the informer syncs produces no dependency event
// (the initial replay is gated, deps_watch.go), so nothing ever re-marks the
// cell when the informer becomes servable, and the open page gets no `refresh`
// frame.
//
// THE FIX, PRECISE. Exactly the keys declined for this reason are recorded,
// (GVR -> keys), at the decline site (RecordNotServableDecline, called by the
// api resolver where it classifies a named GET's 404 as not definite). When the
// GVR transitions to servable (noteServableEntry: informer sync completion;
// applyConfirmLocked: type confirmation and watch recovery — whichever
// conjunct lands last), every recorded key is handed to the refresher's own
// dirty-mark path (Deps().enqueueRemark -> onDirtyMark), with its normal
// residency check, admission and customer yield, and the record is dropped.
// The re-resolve's Put publishes the refresh frame through the existing
// Put -> publishRefresh path. No new queue, no new publish path.
//
// BOUNDED BY REALITY. The set holds only keys that were declined for this
// reason and were RESIDENT when declined, and the keys of the PROVISIONAL cells
// a first view stores (provisional.go: the first view has no cell to refresh,
// so it stores one that is never served, and the store records it here as it
// writes it). An entry leaves when its GVR becomes servable (enqueued, or
// dropped if the key is no longer resident) or when its key leaves the store
// (RemoveL1Key, the one strip funnel). No timer, no TTL, no size knob.
//
// DOUBLE FIRING. The transition is observed at up to three points (sync, type
// confirmation, watch recovery) because any one of the four servability
// conjuncts can be the last to hold. Each point re-evaluates servableLocked,
// and the drain removes the records, so a second observation finds none and
// does nothing. A record made while the transition happens is closed by
// re-checking servability after the insert (no lost wake-up).
package cache

import (
	"context"
	"expvar"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

type servableRemarkSet struct {
	mu    sync.Mutex
	byGVR map[schema.GroupVersionResource]map[string]struct{}
	byKey map[string]map[schema.GroupVersionResource]struct{}
	// n is the number of (gvr, key) records held; read lock-free by the hot
	// paths (RemoveL1Key, the transition probes).
	n atomic.Int64

	recorded atomic.Uint64
	enqueued atomic.Uint64
	dropped  atomic.Uint64
}

var servableRemarks = &servableRemarkSet{
	byGVR: map[schema.GroupVersionResource]map[string]struct{}{},
	byKey: map[string]map[schema.GroupVersionResource]struct{}{},
}

func (s *servableRemarkSet) any() bool { return s.n.Load() > 0 }

func (s *servableRemarkSet) hasGVR(gvr schema.GroupVersionResource) bool {
	if !s.any() {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byGVR[gvr]) > 0
}

func (s *servableRemarkSet) add(gvr schema.GroupVersionResource, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := s.byGVR[gvr]
	if keys == nil {
		keys = map[string]struct{}{}
		s.byGVR[gvr] = keys
	}
	if _, dup := keys[key]; dup {
		return
	}
	keys[key] = struct{}{}
	gs := s.byKey[key]
	if gs == nil {
		gs = map[schema.GroupVersionResource]struct{}{}
		s.byKey[key] = gs
	}
	gs[gvr] = struct{}{}
	s.n.Add(1)
	s.recorded.Add(1)
}

// drain removes and returns every key recorded for gvr.
func (s *servableRemarkSet) drain(gvr schema.GroupVersionResource) []string {
	if !s.any() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := s.byGVR[gvr]
	if len(keys) == 0 {
		return nil
	}
	out := make([]string, 0, len(keys))
	for k := range keys {
		out = append(out, k)
		if gs := s.byKey[k]; gs != nil {
			delete(gs, gvr)
			if len(gs) == 0 {
				delete(s.byKey, k)
			}
		}
	}
	delete(s.byGVR, gvr)
	s.n.Add(-int64(len(out)))
	return out
}

// forget drops every record of key (it left the store).
func (s *servableRemarkSet) forget(key string) {
	if !s.any() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	gs := s.byKey[key]
	if len(gs) == 0 {
		return
	}
	for gvr := range gs {
		if keys := s.byGVR[gvr]; keys != nil {
			delete(keys, key)
			if len(keys) == 0 {
				delete(s.byGVR, gvr)
			}
		}
		s.n.Add(-1)
		s.dropped.Add(1)
	}
	delete(s.byKey, key)
}

func (s *servableRemarkSet) reset() {
	s.mu.Lock()
	s.byGVR = map[schema.GroupVersionResource]map[string]struct{}{}
	s.byKey = map[string]map[schema.GroupVersionResource]struct{}{}
	s.n.Store(0)
	s.mu.Unlock()
	s.recorded.Store(0)
	s.enqueued.Store(0)
	s.dropped.Store(0)
	// The provisional-cell counters are published in the same expvar map and
	// are meaningful only beside the records, so they are zeroed with them.
	provisionalStoredTotal.Store(0)
	provisionalReadThroughTotal.Store(0)
}

// RecordNotServableDecline records that the resolve running under ctx declined
// (a stage error) because gvr's informer is not servable, so a named GET's 404
// was not a definite answer. The key is ctx's L1 key; it is recorded only when
// that cell is resident (a refresh of it was declined, #547). A no-op for an
// inert resolve, an empty key, a GVR that is servable now, a passthrough or
// absent watcher, and a key with no resident cell (the first view: its
// provisional cell is recorded by the store when it is written, provisional.go).
func RecordNotServableDecline(ctx context.Context, gvr schema.GroupVersionResource) {
	key := L1KeyFromContext(ctx)
	if key == "" || Inert(ctx) {
		return
	}
	rw := Global()
	if rw == nil || rw.mode == modePassthrough || rw.IsServable(gvr) {
		return
	}
	if c := ResolvedCache(); c == nil || !c.Has(key) {
		return
	}
	servableRemarks.add(gvr, key)
	// The GVR may have become servable between the check above and the insert:
	// look again, so the record cannot outlive a transition that already passed.
	rw.noteServableEntry(gvr)
}

// noteServableEntry fires gvr's recorded keys if gvr is servable now. Callers
// must not hold rw.mu.
func (rw *ResourceWatcher) noteServableEntry(gvr schema.GroupVersionResource) {
	if rw == nil || !servableRemarks.hasGVR(gvr) || !rw.IsServable(gvr) {
		return
	}
	fireServableRemarks(gvr)
}

// noteServableEntryLocked is noteServableEntry for a caller holding rw.mu: the
// enqueue (store residency, refresher queue) runs off the lock, in a goroutine
// the watcher's shutdown waits for. It spawns one only when gvr has records and
// is servable, so it costs a map miss otherwise.
func (rw *ResourceWatcher) noteServableEntryLocked(gvr schema.GroupVersionResource) {
	if !servableRemarks.hasGVR(gvr) {
		return
	}
	if _, ok := rw.servableLocked(gvr); !ok || rw.stopRequestedLocked() {
		return
	}
	rw.goroutineWG.Add(1)
	go func() {
		defer rw.goroutineWG.Done()
		fireServableRemarks(gvr)
	}()
}

// fireServableRemarks hands every key recorded for gvr to the refresher's
// dirty-mark path, with gvr as the trigger (a content cell of that GVR is
// force-missed on the re-resolve), and drops the record.
func fireServableRemarks(gvr schema.GroupVersionResource) {
	keys := servableRemarks.drain(gvr)
	if len(keys) == 0 {
		return
	}
	c := ResolvedCache()
	for _, k := range keys {
		if c == nil || !c.Has(k) {
			servableRemarks.dropped.Add(1)
			continue
		}
		Deps().enqueueRemark(k, []schema.GroupVersionResource{gvr})
		servableRemarks.enqueued.Add(1)
	}
}

// ServableRemarkStatsForTest reports recorded / enqueued / dropped and the
// number of records held.
func ServableRemarkStatsForTest() (recorded, enqueued, dropped uint64, held int64) {
	s := servableRemarks
	return s.recorded.Load(), s.enqueued.Load(), s.dropped.Load(), s.n.Load()
}

// ServableRemarkHeldForTest reports whether key is recorded for gvr.
func ServableRemarkHeldForTest(gvr schema.GroupVersionResource, key string) bool {
	s := servableRemarks
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.byGVR[gvr][key]
	return ok
}

var servableRemarkOnce sync.Once

func init() {
	if Disabled() {
		return
	}
	registerServableRemarkExpvar()
}

func registerServableRemarkExpvar() {
	servableRemarkOnce.Do(func() {
		expvar.Publish("snowplow_servable_remark", expvar.Func(func() any {
			s := servableRemarks
			return map[string]uint64{
				"recorded_total": s.recorded.Load(),
				"enqueued_total": s.enqueued.Load(),
				"dropped_total":  s.dropped.Load(),
				"held":           uint64(max(s.n.Load(), 0)),
				// The first view (provisional.go): provisional cells stored, and
				// the customer reads that found one and resolved live.
				"provisional_stored_total":       provisionalStoredTotal.Load(),
				"provisional_read_through_total": provisionalReadThroughTotal.Load(),
			}
		}))
	})
}

// RegisterServableRemarkExpvarForTest forces registration under a test that
// flips CACHE_ENABLED=true after init() ran cache-off. Idempotent.
func RegisterServableRemarkExpvarForTest() { registerServableRemarkExpvar() }
