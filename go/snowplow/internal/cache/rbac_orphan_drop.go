package cache

// rbac_orphan_drop.go — #1724: a key-rotating RBAC event drops the cells its
// rotation orphaned, at the event, so removing the TTL does not leave them
// resident (and refreshed) until memory pressure.
//
// WHY IT IS NEEDED. An identity-bound cell's key folds the requester's RBAC
// class: the first-match BindingUID, the matching-binding-set digest and the
// per-subject sub-generation (ComputeKey, writeIdentitySegment). When a subject's
// RBAC changes, its sub-generation takes a new state (BumpSubjectSubGens), every
// identity that folds the subject derives a NEW key, and a cell no identity of
// its old class derives any more is never read again. Until #1724 their TTL (an
// hour) removed them. With no timer they would stay resident, and the refresher
// refreshes every resident cell on a dependency change, so they would cost
// refresh work for nobody.
//
// WHAT IS KEYED, AND WHAT IS NOT CHANGED. The keys stay exactly as they are:
// this file only READS the key inputs the entry already records and asks the
// same question the refresher already asks (#444, repickRepresentative): is
// there an identity in the cell's key class NOW? A cell whose recorded
// representative left the class survives while the canonical group
// representative or a recent hitter is still in it (it is then refreshed under
// that identity at its next dependency change, as before); it is dropped only
// when none is. The class test lives in the dispatchers package (it reads the
// RBAC evaluator, which imports this package), so the drop takes it through
// RegisterOrphanPredicate, installed once at boot.
//
// WHICH CELLS ARE EXAMINED. Only identity-bound cells whose recorded
// representative folds a subject the event rotated (RotatedSubjectSet.Rotated,
// the #258 predicate): a cell whose representative still derives its key is
// reachable by that representative and is left alone. The boot-window epoch
// rotates every identity, so it examines every identity-bound cell.
//
// THE EVENTS THAT ROTATE A KEY (traced from the key inputs; the hook sits on
// each):
//
//  1. announceTakenSubGens (rbac_subgen_pending.go), right after a snapshot publish:
//     a binding add, delete or subject edit, a role rule edit, a ServiceAccount
//     change. The one writer of per-subject counters.
//  2. rotateIfRBACEventSeenPreBuild (rbac_subgen_epoch.go), the #682 boot-window
//     epoch: every identity's sub-generation moves once, before readiness.
//
// One rotation has no event: a BindingUID that changes with no sub-generation
// bump (the #261 AtRiskImplicitGroup class, "keying fix v7-deferred"). Its cells
// are not detectable from state this file may read; they leave under memory
// eviction like any cell no identity reaches, and the refresher's own
// representative-drift handling (#444) removes the ones it refreshes. That
// residual is stated in the PR; no timer stands in for it.
//
// The drop is an invalidation (cold cause `evicted`), counted on
// orphan_drop_total. The generation tombstone removeElementLocked leaves refuses
// an in-flight write of the orphaned key, and the removal only happens if the
// live entry is still the one examined (a customer Put in between carries a
// fresh, in-class representative and survives).

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"
)

// orphanDropBatch is the per-hold batch of the walk, the same order as the
// reaper's and the reconcile audit's.
const orphanDropBatch = 512

// OrphanPredicate reports whether no identity is in the key class of the entry
// stored under in's key any more (installed by the dispatchers package: the
// refresher's #444 re-pick, run at the event). It must not take the store lock.
type OrphanPredicate func(in *ResolvedKeyInputs, entry *ResolvedEntry) bool

var orphanPredicate atomic.Pointer[OrphanPredicate]

// RegisterOrphanPredicate installs the class test. Called once at boot; nil
// clears it (the drop is then inert, never over-eager).
func RegisterOrphanPredicate(p OrphanPredicate) {
	if p == nil {
		orphanPredicate.Store(nil)
		return
	}
	orphanPredicate.Store(&p)
}

// orphanPending accumulates the rotations that arrived since the running pass
// took its set, so a burst of events costs one follow-up pass, not one each.
var orphanPending struct {
	mu  sync.Mutex
	all bool
	set map[subjectKey]struct{}
}

var orphanDropRunning atomic.Bool

// scheduleOrphanDrop queues an orphan pass for the rotated subjects (nil: every
// identity rotated, the boot-window epoch) and runs it off the caller's
// goroutine. It takes no store lock and does no walk inline, so the publish
// barrier and the index write lock that call it are never held across the work.
func scheduleOrphanDrop(rotated []subjectKey) {
	orphanPending.mu.Lock()
	if rotated == nil {
		orphanPending.all = true
	} else {
		if orphanPending.set == nil {
			orphanPending.set = map[subjectKey]struct{}{}
		}
		for _, s := range rotated {
			orphanPending.set[s] = struct{}{}
		}
	}
	orphanPending.mu.Unlock()
	if !orphanDropRunning.CompareAndSwap(false, true) {
		return // the running pass loops until nothing is pending
	}
	go func() {
		for {
			for {
				rs, all, ok := takeOrphanPending()
				if !ok {
					break
				}
				if c := resolvedCachePublished.Load(); c != nil { // non-constructing, like the stats readers
					c.dropRotatedOrphans(rs, all)
				}
			}
			orphanDropRunning.Store(false)
			// A rotation recorded between the last take and the Store above must
			// not be lost: take the slot back if so.
			orphanPending.mu.Lock()
			pending := orphanPending.all || len(orphanPending.set) > 0
			orphanPending.mu.Unlock()
			if !pending || !orphanDropRunning.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}

func takeOrphanPending() (RotatedSubjectSet, bool, bool) {
	orphanPending.mu.Lock()
	defer orphanPending.mu.Unlock()
	if !orphanPending.all && len(orphanPending.set) == 0 {
		return RotatedSubjectSet{}, false, false
	}
	rs, all := RotatedSubjectSet{set: orphanPending.set}, orphanPending.all
	orphanPending.set, orphanPending.all = nil, false
	return rs, all, true
}

// DropRotatedOrphans runs one pass for the subjects in rotated (all: every
// identity-bound cell) and returns how many cells it removed. Exported for the
// dispatchers and the tests; production reaches it through scheduleOrphanDrop.
func (c *ResolvedCacheStore) DropRotatedOrphans(rotated RotatedSubjectSet, all bool) int {
	return c.dropRotatedOrphans(rotated, all)
}

// examineForOrphan is the cheap first question, about a key made of in: could the
// rotation have orphaned it?
func examineForOrphan(in *ResolvedKeyInputs, rotated RotatedSubjectSet, all bool) bool {
	if IsIdentityFreeClass(in.CacheEntryClass) {
		return false
	}
	if in.RepresentativeUsername == "" && len(in.RepresentativeGroups) == 0 {
		return false // no recorded identity: nothing says whose the cell is
	}
	return all || rotated.Rotated(in.RepresentativeUsername, in.RepresentativeGroups) // else its representative still derives its key
}

type orphanCandidate struct {
	key   string
	entry *ResolvedEntry
}

func (c *ResolvedCacheStore) dropRotatedOrphans(rotated RotatedSubjectSet, all bool) int {
	if c == nil {
		return 0
	}
	pred := orphanPredicate.Load()
	if pred == nil {
		return 0
	}
	EngineDeclinedExternalSet().dropRotatedOrphans(rotated, all, *pred) // #1884: marks have keys too
	keys := c.snapshotKeysChunked()

	dropped := 0
	for len(keys) > 0 {
		n := min(orphanDropBatch, len(keys))
		chunk := keys[:n]
		keys = keys[n:]
		// Select under the lock (cheap, no RBAC reads beyond the subject fold)…
		var cands []orphanCandidate
		c.mu.Lock()
		for _, k := range chunk {
			el, ok := c.index[k]
			if !ok {
				continue
			}
			e := el.Value.(*lruItem).entry
			if e == nil || e.Inputs == nil {
				continue
			}
			if !examineForOrphan(e.Inputs, rotated, all) {
				continue
			}
			cands = append(cands, orphanCandidate{key: k, entry: e})
		}
		c.mu.Unlock()
		// …decide outside it (the class test reads the RBAC evaluator)…
		for _, cd := range cands {
			if !(*pred)(cd.entry.Inputs, cd.entry) {
				continue
			}
			// …and remove only if the live entry is still the one decided on.
			if c.evictOrphan(cd.key, cd.entry) {
				dropped++
			}
		}
	}
	return dropped
}

// orphanSnapshotChunk is how many keys one hold of c.mu copies while the pass
// takes its key snapshot.
const orphanSnapshotChunk = 4096

// orphanSnapshotMaxHoldNanos is the longest single hold of c.mu the snapshot
// took since process start (a measurement, read by the test and the bench).
var orphanSnapshotMaxHoldNanos atomic.Int64

// snapshotKeysChunked copies the resident keys WITHOUT holding c.mu for the whole
// copy: it walks the LRU list from the tail, taking at most
// orphanSnapshotChunk keys per hold, and resumes at the first element it has
// not examined. A customer hit moves a cell to the front of the list, so the
// resume element can move (or be evicted) between two holds; the walk then
// cannot trust the element and restarts from the tail, skipping every key it
// already took (a dedupe set, kept for the whole pass), still in chunk-sized
// holds. The result is every key resident for the whole pass exactly once: a
// cell touched meanwhile is reached at the front end, a cell evicted meanwhile
// may or may not appear (it is gone), and a cell minted after the rotation is in
// the new class. The old copy held c.mu for the whole index (4 ms at 200K keys,
// back to back in an RBAC storm).
func (c *ResolvedCacheStore) snapshotKeysChunked() []string {
	// Sized once, outside any hold, so no append regrows (and copies) the slice
	// while c.mu is held.
	c.mu.Lock()
	size := len(c.index)
	c.mu.Unlock()
	keys := make([]string, 0, size+size/8+orphanSnapshotChunk)
	seen := make(map[string]struct{}, size+size/8+orphanSnapshotChunk)
	var (
		cur     *list.Element // the next element to examine; nil before the first hold
		curKey  string
		curNext *list.Element // cur's tail-side neighbour when the last hold ended
		started bool
	)
	for {
		c.mu.Lock()
		t0 := time.Now() // the HOLD, not the wait for the lock
		var el *list.Element
		switch {
		case !started:
			el = c.order.Back()
		case cur == nil:
			c.mu.Unlock()
			return keys
		default:
			if e, ok := c.index[curKey]; ok && e == cur && cur.Next() == curNext {
				el = cur // in place: resume
			} else {
				el = c.order.Back() // moved or evicted: restart from the tail, dedupe
			}
		}
		started = true
		// The budget counts keys TAKEN, not elements examined: a restart from the
		// tail must pass the already-taken prefix to make progress, so a hold that
		// follows a disturbance can be as long as the old single copy (never
		// longer), and every hold takes orphanSnapshotChunk new keys or ends the
		// walk. An undisturbed hold examines exactly what it takes.
		taken := 0
		for ; el != nil && taken < orphanSnapshotChunk; el = el.Prev() {
			k := el.Value.(*lruItem).key
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
			taken++
		}
		cur = el
		if el != nil {
			curKey, curNext = el.Value.(*lruItem).key, el.Next()
		}
		c.mu.Unlock()
		d := time.Since(t0).Nanoseconds()
		if d > orphanSnapshotMaxHoldNanos.Load() {
			orphanSnapshotMaxHoldNanos.Store(d)
		}
		if f := orphanSnapshotHoldObserver; f != nil {
			f(d)
		}
		if cur == nil {
			return keys
		}
		if f := orphanSnapshotBetweenChunks; f != nil {
			f(curKey)
		}
	}
}

// orphanSnapshotHoldObserver receives each hold's duration (a measurement seam;
// production never sets it).
var orphanSnapshotHoldObserver func(nanos int64)

// orphanSnapshotBetweenChunks is a test seam run between two holds. Production
// never sets it.
var orphanSnapshotBetweenChunks func(bookmark string)

// evictOrphan removes key's cell iff the live entry is still want. A page that watches it
// is told that it left. A connection whose own key moved is told of that too (#819), so it
// can get two frames for this key: one more refetch at most.
func (c *ResolvedCacheStore) evictOrphan(key string, want *ResolvedEntry) bool {
	c.mu.Lock()
	defer c.unlockAndTell()
	el, ok := c.index[key]
	if !ok || el.Value.(*lruItem).entry != want {
		return false
	}
	c.tellIfWatchedLocked(key)
	c.removeElementLocked(el, absenceEvicted)
	c.orphanDropTotal.Add(1)
	return true
}
