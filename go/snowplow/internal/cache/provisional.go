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
// THE FIX. Such a read is PROVISIONAL: a read of a type whose informer is
// registered and NOT SERVABLE YET (AwaitsServable). The api
// resolver records it exactly as before (the same body, the same stage
// outcome, the same external touch) and only COUNTS it apart
// (PerIdentityForbiddenSink.BumpProvisional). The Put gate still declines the
// resolve for every writer, exactly as before, but it remembers when
// provisional reads are the ONLY obstacle (provisionalOnly), and the two
// handlers that answer a viewer (the /call RESTAction and widget handlers) turn
// that decline into the store of a provisional cell (PutVerdict.ForViewer):
//
//   - NEVER SERVED. A customer read of a provisional cell is a miss
//     (getCore): the request resolves live under its own identity, as it did
//     when nothing was stored. So no identity is ever answered from a stored
//     answer that nothing can invalidate, before or after the informer is
//     servable, and a type that never becomes servable costs what it cost
//     before (one apiserver call per read).
//   - ARMED. The cell is resident, so the response stamps the refresh key
//     (#548) and the browser subscribes. The cell holds the bytes of the last
//     live answer of its key, which the /refreshes arm catch-up (#1324)
//     compares the tab's digest against.
//   - REFRESHED AT THE TRANSITION. The store records (GVR -> key) on the
//     servable-transition set as it stores the cell, under its own lock. When
//     the GVR becomes servable the #1787 hook hands the key to the refresher,
//     which re-resolves it under the cell's own identity: the informer answers
//     now, so the write is an ordinary cell holding its dependency edges, and a
//     changed answer is published to the armed subscriber. That forced
//     re-resolve is also what sees an object created or changed before the
//     sync, whose initial-replay ADD records no dependency event.
//
// FRAMES. A provisional cell was never served, so no subscriber holds "its"
// bytes: each holds the live answer of its own /call. The publish gate's
// compare against a provisional prior is therefore void
// (provisionalPriorOutcome, put_outcome.go). The ordinary cell that replaces it
// is announced to every armed subscriber, whatever its bytes: one frame per
// awaited type per viewer, answered by a hit. A provisional answer that
// replaces a provisional one (the next live read of the key) announces nothing,
// whatever its bytes: a live answer may differ from read to read (a list
// envelope carries the apiserver's moving resourceVersion), and announcing it
// would keep every subscriber refetching for as long as the type is cold.
//
// SEVERAL TYPES. A cell awaits every not-yet-servable type its resolve read,
// and each record leaves only at ITS type's transition (or with the cell). A
// re-resolve at the first transition that still reads another cold type either
// is declined (the cell stays provisional) or is stored by the refresher as it
// always stored such a resolve; in both cases the other type's record is still
// there, and its transition re-resolves the cell again.
//
// A TYPE THAT NEVER BECOMES SERVABLE (its LIST is refused, its type is never
// confirmed) keeps its cells provisional: every read of them is live and
// answers what the apiserver answers, as before.
//
// WHY ONLY A VIEWER'S HANDLER. A provisional cell is not content: it is the
// anchor of a subscription for someone who was answered live. A background
// resolve (the refresher, a seed, a prewarm pass) answers no viewer, and the
// full-list cell is read as INPUT by other resolves: for all of them the Put
// gate's verdict is unchanged. A refresh of a provisional cell that is declined
// is declined like any refresh (#547) and the cell stays, still never served.
//
// NO NEW KEY DIMENSION, no timer, no TTL, no knob, no resource or page
// knowledge: the cell is keyed and bounded like every per-identity cell, and
// the only thing that tells it apart is this mark, which the store sets from
// the Put verdict and nothing else can set.
package cache

import (
	"context"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// AwaitsServable reports whether the read of gvr that the informer pivot just
// declined to serve was declined ONLY because gvr's informer, which is
// registered, is not servable yet. ctx is the one the pivot returned: it
// carries the pivot's fall-through reason (RecordApiserverFallthrough), the
// pivot's own account of why it did not serve. Under the two reasons read here
// every other gate held (a plain GET of a parseable apiserver path of this
// cluster, no subresource, the default representation, a query the informer
// reproduces), so the informer answers this very read once it is servable.
//
// The decision is the pivot's, taken BEFORE the dial that follows: the
// informer's first LIST and that dial run side by side, and a type that turns
// servable while the dial is in flight was still awaited when the dial was
// chosen (the provisional store then hands the cell to the refresher at once,
// afterProvisionalPut). So a not-synced fall-through asks the watcher only
// whether the informer exists: a GVR whose registration was refused (an
// unserved group, an unwatchable resource) has none, and its reads are not
// awaited. The not-servable reason is also what a servable informer's failed
// marshal falls through with (informer_dispatch.go), so under it the watcher
// must still say not servable.
//
// A ctx that is not a resolve's carries no reason (WithFallthroughScope) and
// answers false, as do a nil or passthrough watcher. No side effect: it never
// registers a GVR.
func AwaitsServable(ctx context.Context, gvr schema.GroupVersionResource) bool {
	reason := FallthroughReasonOf(ctx)
	if reason != ReasonInformerNotSynced && reason != ReasonInformerNotServable {
		return false
	}
	rw := Global()
	if rw == nil || rw.mode == modePassthrough {
		return false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	if _, registered := rw.informers[gvr]; !registered {
		return false
	}
	if reason == ReasonInformerNotServable {
		_, servable := rw.servableLocked(gvr)
		return !servable
	}
	return true
}

// provisionalAnswer is the mark of a provisional verdict and of the cell it
// stores: the GVRs whose servability the answer awaits, and the decline the
// store replaced (what a customer read of the cell is told it missed for).
// Immutable once built.
type provisionalAnswer struct {
	gvrs     []schema.GroupVersionResource
	declined PutReason
}

// provisionalOnly returns the awaited GVRs when the ONLY thing between this
// resolve and a store is its provisional reads: with those set aside, every
// stage error is a per-identity definite answer, no external endpoint was
// touched and the class is identity-bound (DenialOnly's own conditions). nil
// otherwise. declined is the reason of the decline it is attached to.
func provisionalOnly(g PutGateSinks, class string, declined PutReason) *provisionalAnswer {
	stage, external, gvrs := g.Forbidden.provisionalCounts()
	if len(gvrs) == 0 || g.Stage.Degraded() || IsIdentityFreeClass(class) {
		return nil
	}
	if g.Stage.Count() != g.Forbidden.Stage()+stage {
		return nil
	}
	if g.External.Count()-g.Forbidden.External()-external > 0 {
		return nil
	}
	return &provisionalAnswer{gvrs: gvrs, declined: declined}
}

// Provisional reports whether the verdict stores a PROVISIONAL cell (#1787):
// only ForViewer produces one.
func (v PutVerdict) Provisional() bool { return v.decision == PutStore && v.provisional != nil }

// ForViewer applies the first-view rule (#1787) of the handlers that answer a
// viewer: a decline whose only obstacle is provisional reads becomes the store
// of a provisional cell. Every other verdict — a store, a declared write, a
// touch of any other endpoint, any other stage error — is returned unchanged.
func (v PutVerdict) ForViewer() PutVerdict {
	if v.decision == PutStore || v.provisional == nil {
		return v
	}
	return PutVerdict{decision: PutStore, provisional: v.provisional}
}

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
)

// noteProvisionalPutLocked records a provisional cell, as it is written under
// key, against every GVR it awaits. c.mu held, called by putCoreLocked: the
// store lock is what ties the record to the cell (RemoveL1Key drops it when the
// key leaves). An ordinary cell replacing a provisional one leaves the records
// alone: each leaves at its own GVR's transition, which re-resolves the cell
// (a refresher write that still read a cold type is owed exactly that).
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

func resetProvisionalForTest() {
	provisionalStoredTotal.Store(0)
	provisionalReadThroughTotal.Store(0)
}
