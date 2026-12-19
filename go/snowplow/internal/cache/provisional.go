// provisional.go — #1787, the first view: a PROVISIONAL cell.
//
// THE DEFECT. A /call reads a resource type that has no servable informer yet
// (the first read of that type since the pod started: the informer is
// registered on demand by that very read), so the read goes to the apiserver
// under the requester's own credential. Whatever the apiserver answered,
// nothing was stored:
//
//   - the object, or a list: the own dial is an external touch, and a resolve
//     that touched one is not stored (no dependency edge can invalidate it
//     while the informer is not there to deliver the events);
//   - a named object's NotFound: not a DEFINITE answer (#1080), because
//     WatchedAbsent is false until the informer is servable.
//
// With no cell, the response carried no X-Snowplow-Refresh-Key (#548: only a
// stored cell arms). The browser opened no subscription, and the open page
// never updated: not when the type finished loading, not when the object was
// created or changed. The resident-cell hook (servable_remark.go) had no cell
// to refresh and no subscriber to push to.
//
// THE SAME GAP, IN THE BACKGROUND. The refresher, the seeds and the prewarm
// passes read through the service-account dial, which leaves no external touch:
// its answer for a type whose informer had not delivered its first LIST WAS
// stored, as an ordinary cell, served to every reader of the key, with the same
// nothing to invalidate it (and, for a type whose LIST never succeeds, nothing
// ever).
//
// THE PROPERTY THE RULE IS ABOUT: NO WATCH EVENT OF THE TYPE CAN REACH THE
// CELL YET. That is so exactly while the type's informer has not delivered its
// first LIST: the objects of that LIST arrive as ADDs the dependency watcher
// drops (deps_watch.go, the pre-sync gate), so an answer stored before it is
// never corrected by it. It is NOT so for a type whose informer has synced and
// is not servable for another reason (its type no longer confirmed by
// discovery, its watch broken): its events still reach the cells (the
// dependency watcher retries, then dirty-marks so the refresher asks the
// apiserver, and a recovered watch replays through the relist bridge), so what
// is stored for it CAN be invalidated, and it is stored and served exactly as
// before #1787. Measured (arm FV-F, a discovery flap): treating such a type as
// awaited served viewers the object from before a change and flipped the cell
// between served and unserved at every refresh, where the unchanged behaviour
// serves the apiserver's latest answer.
//
// THE RULE. A read of a type whose informer is registered and HAS NOT
// DELIVERED ITS FIRST LIST (AwaitsServable, decided by the informer pivot
// before the dial) is a PROVISIONAL read, and a resolve that made one NEVER
// PRODUCES A SERVED CELL, whoever resolved it and whatever the dial answered:
// it produces a cell that becomes servable at the transition. The api resolver records the read exactly
// as before (the same body, the same stage outcome, the same external touch)
// and COUNTS it apart (PerIdentityForbiddenSink.BumpProvisional). The Put gate
// (PutGateVerdict), when provisional reads are the only thing between the
// resolve and a store (provisionalOnly), stores it as a PROVISIONAL cell, for
// every writer: the two /call handlers, the refresher, the seeds, the shell
// walker. The one difference between writers is not in the cache: a viewer's
// handler also answers its own request with the live result.
//
//   - NEVER SERVED. A customer read of a provisional cell is a miss
//     (getCore): the request resolves live under its own identity. So no
//     identity is answered from a stored answer that nothing can invalidate.
//   - ARMED. The cell is resident, so a /call response stamps the refresh key
//     (#548) and the browser subscribes.
//   - REFRESHED AT THE TRANSITION, AND ONLY THEN. The store records
//     (GVR -> key) on the servable-transition set as it stores the cell, under
//     its own lock. When the GVR becomes servable the #1787 hook hands the key
//     to the refresher, which re-resolves it under the cell's own identity: the
//     informer answers now, so the write is an ordinary cell holding its
//     dependency edges, announced to the armed subscribers. That re-resolve is
//     also what sees an object created or changed before the sync (the initial
//     replay records no dependency event), and every other dependency as it is
//     then. Until then nothing re-resolves the cell (unservedAwaiting): refresh
//     work is for served cells, and a refresh of this one would answer nobody.
//     The transition is "servable", not "synced": only a servable informer
//     answers the read, and a re-resolve before that would be one more dial.
//     A seed that meets a cold type is therefore a DEFERRED seed: the cell it
//     stores is filled at the transition, with no viewer involved.
//
// FRAMES. A provisional cell was never served, so no subscriber holds "its"
// bytes: each holds the live answer of its own /call. The publish gate's
// compare against a provisional prior is therefore void
// (provisionalPriorOutcome, put_outcome.go). The ordinary cell that replaces it
// is announced to every armed subscriber, whatever its bytes: one frame per
// viewer, answered by a hit. A provisional answer that replaces a provisional
// one (the next live read of the key) announces nothing, whatever its bytes: a
// live answer may differ from read to read (a list envelope carries the
// apiserver's moving resourceVersion), and announcing it would keep every
// subscriber refetching for as long as the type is cold. For the same reason
// the /refreshes arm catch-up never compares a tab against a provisional cell
// (dispatchers.BehindKeys).
//
// SEVERAL TYPES. A cell awaits every not-yet-synced type its resolve read.
// Each record leaves at ITS type's transition (or with the cell, or when the
// type's informer is torn down); the cell is re-resolved when the last one
// has left.
//
// A SERVED CELL WHOSE TYPE STOPS BEING SERVABLE (a broken watch, a type no
// longer confirmed) is outside the rule: its informer has synced, and it
// behaves as before #1787. A served cell whose refresh reads a type whose
// informer is NEW (torn down and registered again, not synced yet) is inside
// it: the refresh's result is a provisional cell, it replaces the served one,
// the subscribers are told (they held the served bytes), and every read of the
// key is live until the type is servable.
//
// A TYPE THAT NEVER BECOMES SERVABLE (its LIST is refused; or it syncs and its
// type is never confirmed) keeps the cells stored before its first LIST
// provisional: every read of them is live and
// answers what the apiserver answers, and no background work re-dials them
// while they are resident. A provisional cell is bounded like every cell of
// its class (entry TTL, maximum entry age, the LRU); after it expires a seed
// pass that meets the unit again resolves it once and stores a new one.
//
// THE CELLS READ AS INPUT hold no provisional cell (holdsProvisional): for the
// full list a resolve that awaits a type is a transient decline
// (PutReasonAwaitsServable), a resident one goes known-stale and is read
// through (#547), and the transition re-resolves it (RecordAwaitedRead).
//
// NO NEW KEY DIMENSION, no timer, no TTL, no knob, no resource or page
// knowledge: the cell is keyed and bounded like every cell of its class, and
// the only thing that tells it apart is this mark, which the store sets from
// the Put verdict and nothing else can set.
package cache

import (
	"context"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// AwaitsServable reports whether the read of gvr that the informer pivot just
// declined to serve was declined because gvr's informer, which is registered,
// HAD NOT DELIVERED ITS FIRST LIST when the read arrived. ctx is the one the
// pivot returned: it carries the pivot's fall-through reason
// (RecordApiserverFallthrough), the pivot's own account of why it did not
// serve. Under the not-synced reason every other gate held (a plain GET of a
// parseable apiserver path of this cluster, no subresource, the default
// representation, a query the informer reproduces), so the informer answers
// this very read once it is servable.
//
// The decision is the pivot's, taken BEFORE the dial that follows: the
// informer's first LIST and that dial run side by side, and a type that turns
// servable while the dial is in flight was still awaited when the dial was
// chosen (the provisional store then hands the cell to the refresher at once,
// afterProvisionalPut). So the watcher is asked only whether the informer
// exists: a GVR whose registration was refused (an unserved group, an
// unwatchable resource) has none, and its reads are not awaited.
//
// The pivot's OTHER servability reason (not servable: an informer that has
// synced and whose type is not confirmed or whose watch is broken; and a
// servable informer whose answer could not be built) is NOT awaited: the
// events of a synced informer reach the cell, see the header.
//
// A ctx that is not a resolve's carries no reason (WithFallthroughScope) and
// answers false, as do a nil or passthrough watcher. No side effect: it never
// registers a GVR.
func AwaitsServable(ctx context.Context, gvr schema.GroupVersionResource) bool {
	if FallthroughReasonOf(ctx) != ReasonInformerNotSynced {
		return false
	}
	rw := Global()
	if rw == nil || rw.mode == modePassthrough {
		return false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	_, registered := rw.informers[gvr]
	return registered
}

// provisionalAnswer is the mark of a provisional verdict and of the cell it
// stores: the GVRs whose servability the answer awaits. Immutable once built.
type provisionalAnswer struct {
	gvrs []schema.GroupVersionResource
}

// provisionalOnly returns the awaited GVRs when the ONLY thing between this
// resolve and a store is its provisional reads: with those set aside, what is
// left is a resolve the class stores. nil otherwise (and with no provisional
// read at all).
//
//   - an identity-bound class: every remaining stage error is a per-identity
//     definite answer and no other external endpoint was touched (DenialOnly's
//     own conditions);
//   - an identity-free class: no stage error at all, provisional ones
//     included (a named object's NotFound becomes a per-identity definite
//     answer at the transition, which a shared cell never holds), and no other
//     external endpoint touched;
//   - never a degraded resolve, and never a class that holds no provisional
//     cell (holdsProvisional).
func provisionalOnly(g PutGateSinks, class string) *provisionalAnswer {
	stage, external, gvrs := g.Forbidden.provisionalCounts()
	if len(gvrs) == 0 || g.Stage.Degraded() || !holdsProvisional(class) {
		return nil
	}
	if IsIdentityFreeClass(class) && g.Stage.Count() > 0 {
		return nil
	}
	if g.Stage.Count() != g.Forbidden.Stage()+stage {
		return nil
	}
	if g.External.Count()-g.Forbidden.External()-external > 0 {
		return nil
	}
	return &provisionalAnswer{gvrs: gvrs}
}

// holdsProvisional reports whether class may hold a provisional cell. A
// provisional cell is safe because its one reader, the customer read, misses it
// (getCore). A cell read as INPUT by other resolves, also by background ones
// that read without a customer's touch, holds none: the full list apiref
// slices pages out of, and the apistage content cell (which no Put-gate verdict
// writes today). A resolve of such a cell that awaits a type is not stored
// (PutReasonAwaitsServable); a resident one is then known-stale, which its
// readers already read through (#547), and it is rebuilt by the re-resolve at
// the transition (its own, RecordAwaitedRead; and the one of the widget cell
// sliced from it, which is provisional).
func holdsProvisional(class string) bool {
	return class != CacheEntryClassRAFullList && class != CacheEntryClassApistage
}

// Provisional reports whether the verdict stores a PROVISIONAL cell (#1787).
func (v PutVerdict) Provisional() bool { return v.decision == PutStore && v.provisional != nil }

// stamp marks entry, ahead of a gated write v allowed, as provisional or not
// FROM THE VERDICT: the one writer of that mark, so no Put site can store a
// provisional answer as an ordinary cell, or leave a stale mark on an ordinary
// one. Every verdict-gated write of put_gated.go calls it
// (TestIssue1787_EveryGatedWriteStampsTheVerdict).
func (v PutVerdict) stamp(entry *ResolvedEntry) {
	if entry != nil && v.decision == PutStore {
		entry.provisional = v.provisional
	}
}

// Provisional reports whether the cell is provisional (#1787): resident, never
// served, owed a refresh when the GVRs it awaits become servable.
func (e *ResolvedEntry) Provisional() bool { return e != nil && e.provisional != nil }

var (
	provisionalStoredTotal      atomic.Uint64
	provisionalReadThroughTotal atomic.Uint64
	// refreshSkippedUnservedTotal: refresh work not done because its cell is
	// never served and still awaits a type (unservedAwaiting).
	refreshSkippedUnservedTotal atomic.Uint64
)

// unservedAwaiting reports whether key's cell is one no reader is served from
// that still has its refresh trigger ahead of it: a provisional cell recorded
// against at least one type that has not turned servable. REFRESH WORK IS FOR
// SERVED CELLS: re-resolving such a cell before that transition answers nobody
// (every reader of it resolves live) and can only store another provisional
// cell, announced to nobody. So a dependency mark, a keep-warm or re-mint
// enqueue and a seed pass leave it alone; the transition of the last type it
// awaits re-resolves it, and that resolve reads every dependency as it is
// then. A provisional cell with no record left (its transition's re-resolve
// did not store an ordinary cell) is not held back: any refresh may retry it.
func (c *ResolvedCacheStore) unservedAwaiting(key string) bool {
	if c == nil || !servableRemarks.hasKey(key) {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	return ok && el.Value.(*lruItem).entry.provisional != nil
}

// UnservedAwaiting is unservedAwaiting on the process store, for the writers
// outside this package that decide whether to re-resolve a resident cell (the
// seed passes).
func UnservedAwaiting(key string) bool { return ResolvedCache().unservedAwaiting(key) }

// NoteRefreshSkippedUnserved counts one piece of refresh work not done because
// its cell is unservedAwaiting.
func NoteRefreshSkippedUnserved() { refreshSkippedUnservedTotal.Add(1) }

// RefreshSkippedUnservedForTest reports that count.
func RefreshSkippedUnservedForTest() uint64 { return refreshSkippedUnservedTotal.Load() }

// noteProvisionalPutLocked records a provisional cell, as it is written under
// key, against every GVR it awaits. c.mu held, called by putCoreLocked: the
// store lock is what ties the record to the cell (RemoveL1Key drops it when the
// key leaves). An ordinary cell replacing a provisional one leaves the records
// alone: each leaves at its own GVR's transition, whose re-resolve of an
// ordinary cell is an ordinary refresh.
func (c *ResolvedCacheStore) noteProvisionalPutLocked(key string, entry *ResolvedEntry) {
	if entry.provisional == nil {
		return
	}
	provisionalStoredTotal.Add(1)
	for _, gvr := range entry.provisional.gvrs {
		servableRemarks.add(gvr, key)
	}
}

// afterProvisionalPut closes the lost wake-up of a provisional store: a GVR
// that became servable between the resolve and the record is fired now. Called
// by the gated writes after the store lock is released (the fire reads
// residency).
func afterProvisionalPut(entry *ResolvedEntry, stored bool) {
	if !stored || entry == nil || entry.provisional == nil {
		return
	}
	rw := Global()
	for _, gvr := range entry.provisional.gvrs {
		rw.noteServableEntry(gvr)
	}
}

// ProvisionalStatsForTest reports the provisional cells stored and the customer
// reads that found one and resolved live.
func ProvisionalStatsForTest() (stored, readThrough uint64) {
	return provisionalStoredTotal.Load(), provisionalReadThroughTotal.Load()
}
