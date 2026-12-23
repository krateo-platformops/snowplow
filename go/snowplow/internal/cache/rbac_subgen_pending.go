// rbac_subgen_pending.go — #118 (c)-v2 GAP-2 fix: defer the per-subject
// sub-generation bump to snapshot-publish, closing the bump-vs-publish
// ordering race that (c) v1 left open.
//
// THE RACE (c) v1 LEFT OPEN
// (docs/118-cv2-rbac-ordering-rolerule-design-2026-07-23.md §GAP-2):
// (c) v1 bumped the sub-gen SYNCHRONOUSLY on the RBAC informer delta event
// (onBindingAdd/Update/Delete). But the RBAC snapshot the UAF refilter reads
// (EvaluateRBAC → rbacSnap.Load) is rebuilt ASYNC + debounced
// (scheduleRBACRebuild → detached goroutine → rebuildRBACSnapshot →
// rbacSnap.Store). In the window (bump landed, Store not yet) a request
// derives the NEW key (bump visible) but refilters against the OLD snapshot,
// caching the pre-change verdict UNDER the new key. Nothing re-bumps at
// publish, so that wrong-under-new-key cell sticks until TTL — the durable
// defect.
//
// THE FIX: accumulate the changed-subject set across the debounce and bump
// ALL of them INSIDE rebuildRBACSnapshot immediately AFTER rbacSnap.Store
// (the publish barrier, rbac_snapshot.go). By release/acquire, a request that
// observes a bumped sub-gen (new key) is guaranteed to observe a snapshot
// Store'd at or after the change that recorded the bump — the bump becomes
// visible only after the Store. So "a new key ⇒ a snapshot ≥ the change that
// rotated it" holds BY CONSTRUCTION: no stale-under-new-key window.
//
// DEBOUNCE SAFETY (record-then-rearm): the set is populated on EVERY event
// (record) and drained ONLY at publish (flush). The informer handler calls
// scheduleRBACRebuild BEFORE the delta hook records the subject, so a rebuild
// spawned by that first call could run its flush BEFORE the record lands — the
// subject would then sit unflushed until an unrelated future publish. To close
// that gap, recordPendingSubGenBumps RE-ARMS a rebuild AFTER inserting into the
// set: it sets rbacRebuildDirty and, if a rebuild is in flight, that rebuild's
// post-rebuild dirty re-check (rbac_snapshot.go dirty-loop) sees the flag and
// loops for another Store+flush that catches the just-recorded subject; if none
// is in flight, it spawns one via the global watcher. So a recorded subject is
// ALWAYS flushed by a publish sequenced AFTER its record — the happens-after
// invariant holds regardless of the record-vs-rebuild interleave.
//
// #703 (security) — ORDER IS NOT CONTENT. "Published after the record" is not
// "built after the change": a snapshot read from the indexers BEFORE an event
// and Stored after it used to flush that event's bump. The rebuild now TAKES
// the pending set before its indexer read and flushes only that set (see
// takePendingSubGenBumps), so the invariant is the content one: a key
// rotation is never published before a snapshot whose CONTENT includes the
// change that caused it. A record that misses the take rotates one rebuild
// late.
//
// PER-SUBJECT / NO-CHURN: the flushed set is exactly {subjects whose
// bindings/roles changed in this rebuild batch} — never global. A 50K install
// storm creating tenant-X bindings flushes only tenant-X subjects per rebuild,
// identical blast radius to (c) v1 (the 50K analysis already blessed it,
// rbac_subgen.go). This is why option (a) survives where a global PublishSeq
// fold (option b) would churn every identity-bound key on every rebuild.

// ROLES DO NOT COME THIS WAY. Everything above is about binding events. A
// binding change is in the key at the publish through the SubjectBindingSet
// digest, so its bump may come a rebuild late. A role change is not, so the
// rebuild finds it itself and publishes the bump inside the snapshot
// (rbac_role_rotation.go).

package cache

import (
	"sync"
	"sync/atomic"
)

// rebuildBarrierForTest, when non-nil, holds a callback invoked at the TOP of
// rebuildRBACSnapshot (rbac_snapshot.go) — after the informer event fired but
// before the snapshot Store + flush. TEST-ONLY: production leaves it nil and
// pays only a single atomic load. The falsifier's bump→publish-race arm sets
// it to block the rebuild goroutine in the window, injects an in-window
// request, then releases — making the race deterministic instead of flaky.
var rebuildBarrierForTest atomic.Pointer[func()]

// rebuildPostTakeHookForTest / rebuildPreStoreHookForTest (#703), when
// non-nil, run inside rebuildRBACSnapshot right after the pending sub-gen
// set is taken (before the indexer read) and right before the Store (after
// the snapshot is built). TEST-ONLY: one atomic load each in production. The
// #703 arms park a rebuild at either point to place an RBAC event exactly
// there.
var (
	rebuildPostTakeHookForTest atomic.Pointer[func(takenSubGenBumps)]
	rebuildPreStoreHookForTest atomic.Pointer[func()]
)

// rebuildPostStoreHookForTest (#1883), when non-nil, runs right after the Store
// and before the counters are raised: what a reader sees then of a rotation is
// what the snapshot itself carries. TEST-ONLY, as the two above.
var rebuildPostStoreHookForTest atomic.Pointer[func()]

// RebuildWindowsForTest are the three moments of one snapshot rebuild at which
// a reader can evaluate against a snapshot and a class that are not yet each
// other's (#1883): BeforeRead (the pending set is taken, the indexers are not
// read), BeforeStore (the snapshot is built, not published) and AfterStore
// (published, the counters not raised). Each runs on the rebuild goroutine.
type RebuildWindowsForTest struct{ BeforeRead, BeforeStore, AfterStore func() }

// SetRebuildWindowsForTest installs w and returns the func that removes it.
// TEST-ONLY.
func SetRebuildWindowsForTest(w RebuildWindowsForTest) (restore func()) {
	if w.BeforeRead != nil {
		h := func(takenSubGenBumps) { w.BeforeRead() }
		rebuildPostTakeHookForTest.Store(&h)
	}
	if w.BeforeStore != nil {
		rebuildPreStoreHookForTest.Store(&w.BeforeStore)
	}
	if w.AfterStore != nil {
		rebuildPostStoreHookForTest.Store(&w.AfterStore)
	}
	return func() {
		rebuildPostTakeHookForTest.Store(nil)
		rebuildPreStoreHookForTest.Store(nil)
		rebuildPostStoreHookForTest.Store(nil)
	}
}

// SetRebuildBarrierForTest installs (fn != nil) or clears (fn == nil) the
// rebuild barrier callback. TEST-ONLY.
func SetRebuildBarrierForTest(fn func()) {
	if fn == nil {
		rebuildBarrierForTest.Store(nil)
		return
	}
	rebuildBarrierForTest.Store(&fn)
}

// pendingSubGenBumps accumulates the subjects whose effective RBAC changed
// since the last snapshot publish. Populated (under mu) by the RBAC informer
// delta hooks via recordPendingSubGenBumps; drained (under mu) by
// takePendingSubGenBumps, at the top of a rebuild.
var pendingSubGenBumps = struct {
	mu  sync.Mutex
	set map[subjectKey]subGenBumpSource
}{set: map[subjectKey]subGenBumpSource{}}

// recordPendingSubGenBumps records the subjects whose effective RBAC changed
// on a binding event, to be bumped at the next snapshot publish. This
// REPLACES the synchronous BumpSubjectSubGens call the (c) v1 hooks made — the
// bump is deferred to the publish so the key does not rotate until
// the snapshot the refilter will read is already live. A map insert under a
// short lock; cheap, called on the informer goroutine.
//
// After recording, it RE-ARMS a rebuild (scheduleRBACRebuild via the global
// watcher) so the just-recorded subject is guaranteed to be flushed by a
// publish sequenced AFTER this record — the informer handler already scheduled
// a rebuild BEFORE calling the delta hook, and that rebuild's flush could race
// ahead of this record; re-arming forces the in-flight rebuild's dirty-loop to
// run one more Store+flush (or spawns a fresh one). See the file header's
// DEBOUNCE SAFETY note.
func recordPendingSubGenBumps(subjects []subjectKey, source subGenBumpSource) {
	if len(subjects) == 0 {
		return
	}
	pendingSubGenBumps.mu.Lock()
	for _, s := range subjects {
		// #260: OR the event source into the subject's pending mask (a subject
		// touched by >1 source in the window carries every bit; flush counts each).
		pendingSubGenBumps.set[s] |= source
	}
	pendingSubGenBumps.mu.Unlock()

	// Re-arm a rebuild so this record is flushed by a happens-after publish.
	// Global() is the singleton watcher; nil only before boot wiring (no
	// informer events can fire then) or under cache-off (hooks are inert).
	if rw := Global(); rw != nil {
		scheduleRBACRebuild(rw)
	}
}

// flushPendingSubGenBumps drains the accumulated set and bumps each subject's
// sub-generation, without a publish. For tests that drive the binding hooks
// alone; a rebuild takes the set before it reads, publishes it and then raises
// the counters.
func flushPendingSubGenBumps() {
	if t := takePendingSubGenBumps(); len(t.subjects) > 0 {
		bumpTakenSubGens(t, nextRBACState())
	}
}

// takenSubGenBumps is a drained pending set: subjects and their source masks.
type takenSubGenBumps struct {
	subjects []subjectKey
	masks    []subGenBumpSource
}

// takePendingSubGenBumps drains the pending set. rebuildRBACSnapshot calls it
// BEFORE it reads the RBAC indexers and bumps exactly the result after its
// Store (#703).
//
// WHY BEFORE THE READ. The informer runs, for every RBAC event, in this order
// (rbacSnapshotEventHandlers, rbac_snapshot.go; client-go updates the store
// before it calls a handler):
//
//	(1) the object is written to the indexer;
//	(2) scheduleRBACRebuild marks dirty (and maybe spawns the writer);
//	(3) the delta hook records the subject (recordPendingSubGenBumps), which
//	    marks dirty again.
//
// So a record visible to this take had its indexer write happen before the
// take, and therefore before this rebuild's indexer read: the snapshot built
// below CONTAINS every change whose bump it flushes. A record that lands
// after the take stays pending. Its object may or may not be in this
// snapshot; either way its (2)/(3) dirty mark makes the writer loop run
// another rebuild, whose take sees the record and whose read follows (1).
// That subject rotates one rebuild late, which is the safe side (old-key
// cells for one more rebuild), never a rotation published ahead of the
// content that caused it.
//
// The pre-#703 code drained at the flush, after the Store: a record landing
// between the read and the flush was rotated against a snapshot built without
// its change. On a revoke, that pairs the new key with the pre-revoke grant,
// and the cell cached under it survives the next publish until TTL.
func takePendingSubGenBumps() takenSubGenBumps {
	pendingSubGenBumps.mu.Lock()
	defer pendingSubGenBumps.mu.Unlock()
	if len(pendingSubGenBumps.set) == 0 {
		return takenSubGenBumps{}
	}
	t := takenSubGenBumps{
		subjects: make([]subjectKey, 0, len(pendingSubGenBumps.set)),
		masks:    make([]subGenBumpSource, 0, len(pendingSubGenBumps.set)),
	}
	for s, m := range pendingSubGenBumps.set {
		t.subjects = append(t.subjects, s)
		t.masks = append(t.masks, m)
	}
	// Clear by reallocating — cheaper than deleting each key and lets the old
	// backing map be GC'd once the drained slice is done with the keys.
	pendingSubGenBumps.set = map[subjectKey]subGenBumpSource{}
	return t
}

// restorePendingSubGenBumps puts a taken set back (ORing masks with anything
// recorded since) and re-marks dirty, for a rebuild that took a set but did
// not reach its flush. Without it a panicking rebuild would lose the bumps it
// had taken.
func restorePendingSubGenBumps(t takenSubGenBumps) {
	if len(t.subjects) == 0 {
		return
	}
	pendingSubGenBumps.mu.Lock()
	for i, s := range t.subjects {
		pendingSubGenBumps.set[s] |= t.masks[i]
	}
	pendingSubGenBumps.mu.Unlock()
	rbacRebuildDirty.Store(true)
}

// bumpTakenSubGens does both halves below. For tests; a rebuild notes between
// them that its publish is done.
func bumpTakenSubGens(t takenSubGenBumps, state uint64) {
	raiseTakenSubGens(t, state)
	announceTakenSubGens(t)
}

// raiseTakenSubGens raises the counters of the subjects a publish moved to the
// state that publish gave them. Called from rebuildRBACSnapshot right after
// rbacSnap.Store, on the same goroutine.
func raiseTakenSubGens(t takenSubGenBumps, state uint64) {
	if len(t.subjects) == 0 {
		return
	}
	// #260: attribute each subject's bump to its recorded source(s), counted
	// HERE at flush — the SAME (subject, publish) dedup point as bumps_total,
	// outside the lock.
	for _, m := range t.masks {
		countSubGenBumpSources(m)
	}
	raiseSubjectsTo(t.subjects, state)
}

// announceTakenSubGens tells whoever acts on a rotation, after the counters are
// raised. Called from rebuildRBACSnapshot, on the same goroutine.
func announceTakenSubGens(t takenSubGenBumps) {
	if len(t.subjects) == 0 {
		return
	}
	// #258 — fire the RBAC-shift reseed hook AFTER the counters are bumped, so
	// the dispatchers engine's scoped reseed mints each rotated subject's NEW
	// sub-gen key. Fired synchronously here (the sub-gen publish-barrier drain);
	// the hook handler is non-blocking (builds a prewarmScope + O(1)
	// enqueueScope). No-op when no hook is registered (prewarm off / cache-off).
	// Mirrors notifyGVRDiscoveredForReprewarm's placement at the discovery
	// publish point. Carries only the rotated subjects; every rotation takes the
	// same reseed path (see rbac_shift_hook.go).
	notifyRBACShift(t.subjects)

	// #1724 — drop the cells this rotation orphaned (rbac_orphan_drop.go): no
	// timer removes a tracked cell any more, so the event that made its key
	// unreachable does. Off this goroutine (it only schedules).
	scheduleOrphanDrop(t.subjects)
}

// ResetPendingSubGenBumpsForTest clears the accumulator. TEST-ONLY — production
// never resets (the set self-drains at every publish).
func ResetPendingSubGenBumpsForTest() {
	pendingSubGenBumps.mu.Lock()
	pendingSubGenBumps.set = map[subjectKey]subGenBumpSource{}
	pendingSubGenBumps.mu.Unlock()
}
