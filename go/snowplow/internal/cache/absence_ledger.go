package cache

// absence_ledger.go — #1265: WHY a key has no resident cell, recorded where the
// cell leaves (or is refused) and read where a customer lookup finds nothing, so
// a cold serve names its cause from the decision that made it, not by inference
// from the counters.
//
// WHAT IS RECORDED, at the source of each decision:
//   - a removal (removeElementLocked, deleteForDep): the departure reason —
//     the TTL / max-age expiry (with the cell's age and TTL class), the LRU
//     capacity sweep, an invalidation (DELETE, unrefreshable, stale-derived);
//   - a Put-gate decline (NoteDeclined, EvictUnstorable): the key is left
//     with no cell and the resolve that would have stored one was refused.
//
// A re-Put of the key (putCoreLocked insert) clears its record: the cell is
// resident again, and the record described a cell that no longer matters.
//
// BOUND. The ledger holds at most the store's own entry budget (maxEntries)
// records: a fixed-size FIFO over the departures, the oldest forgotten first. It
// is never an unbounded map and never grows with identities — keys are the opaque
// L1 key digests the store already holds, and nothing here reaches a response,
// a header or a metric label (the lookup result carries the cause, an age and a
// closed TTL class only). A key whose record was forgotten, or that never had
// one, reads LookupAbsent (never_stored): the ledger cannot tell those two
// apart, and the docs say so.

import "time"

// TTLClass is which bound governs a cell's TTL expiry.
type TTLClass uint8

const (
	// TTLClassStore — the store-wide TTL (RESOLVED_CACHE_TTL_SECONDS, 3600 s).
	TTLClassStore TTLClass = iota
	// TTLClassUAFOverride — the short per-entry cap a userAccessFilter-narrowed
	// cell carries (UAF_RESOLVED_TTL_SECONDS, 300 s).
	TTLClassUAFOverride
	// TTLClassOtherOverride — any other per-entry TTLOverride that is shorter
	// than the store TTL (the catalog-unservable backstop, an external-TTL
	// widget).
	TTLClassOtherOverride
)

func (t TTLClass) String() string {
	switch t {
	case TTLClassUAFOverride:
		return "uaf_override"
	case TTLClassOtherOverride:
		return "other_override"
	}
	return "store"
}

// TTLClasses is the closed class set, in emit order.
var TTLClasses = []TTLClass{TTLClassStore, TTLClassUAFOverride, TTLClassOtherOverride}

// ttlClassOfLocked classifies the TTL that governs entry: an override only when
// it is the shorter bound (effectiveTTLLocked). Callers hold c.mu.
func (c *ResolvedCacheStore) ttlClassOfLocked(entry *ResolvedEntry) TTLClass {
	if entry == nil || entry.TTLOverride <= 0 || (c.ttl > 0 && entry.TTLOverride >= c.ttl) {
		return TTLClassStore
	}
	if entry.Inputs != nil && entry.Inputs.HasUAF {
		return TTLClassUAFOverride
	}
	return TTLClassOtherOverride
}

// LookupResult is what one lookup found: the miss reason, and, for a cell that
// left by expiry, its age when it did and the TTL class that governed it.
type LookupResult struct {
	Miss LookupMiss
	// AgeAtExpiry and TTLClass are set only for LookupExpiredTTL and
	// LookupPastMaxAge. AgeAtExpiry is the cell's age when the store noticed
	// the expiry (the lookup, or the reaper): CreatedAt-based for a TTL expiry,
	// BornAt-based for a max-age one.
	AgeAtExpiry time.Duration
	TTLClass    TTLClass
}

// absenceReason is why a key's cell is gone.
type absenceReason uint8

const (
	absenceEvicted    absenceReason = iota // the LRU sweep, or an invalidation
	absenceDeclined                        // a Put-gate decline
	absenceExpiredTTL                      // past its TTL
	absenceExpiredMax                      // past the max entry age
)

func (r absenceReason) miss() LookupMiss {
	switch r {
	case absenceDeclined:
		return LookupDeclined
	case absenceExpiredTTL:
		return LookupExpiredTTL
	case absenceExpiredMax:
		return LookupPastMaxAge
	}
	return LookupEvicted
}

type absenceRecord struct {
	reason absenceReason
	age    time.Duration
	class  TTLClass
	seq    uint64
}

type absenceSlot struct {
	key string
	seq uint64
}

// absenceLedger is the bounded FIFO. Guarded by the store's mu.
type absenceLedger struct {
	recs map[string]absenceRecord
	ring []absenceSlot
	head int // the oldest slot, once the ring is full
	seq  uint64
}

// noteLocked records key's departure, forgetting the oldest record when the
// ledger holds limit slots already.
func (l *absenceLedger) noteLocked(key string, rec absenceRecord, limit int) {
	if limit <= 0 {
		return
	}
	if l.recs == nil {
		l.recs = map[string]absenceRecord{}
	}
	l.seq++
	rec.seq = l.seq
	l.recs[key] = rec
	slot := absenceSlot{key: key, seq: rec.seq}
	if len(l.ring) < limit {
		l.ring = append(l.ring, slot)
		return
	}
	old := l.ring[l.head]
	if cur, ok := l.recs[old.key]; ok && cur.seq == old.seq {
		delete(l.recs, old.key)
	}
	l.ring[l.head] = slot
	l.head = (l.head + 1) % len(l.ring)
}

func (l *absenceLedger) clearLocked(key string) {
	if len(l.recs) > 0 {
		delete(l.recs, key)
	}
}

// resultLocked is the lookup result for an absent key: its record, else
// LookupAbsent.
func (l *absenceLedger) resultLocked(key string) LookupResult {
	rec, ok := l.recs[key]
	if !ok {
		return LookupResult{Miss: LookupAbsent}
	}
	return LookupResult{Miss: rec.reason.miss(), AgeAtExpiry: rec.age, TTLClass: rec.class}
}

// recordDepartureLocked records why item's cell is leaving. Callers hold c.mu.
func (c *ResolvedCacheStore) recordDepartureLocked(item *lruItem, why absenceReason, now time.Time) absenceRecord {
	rec := absenceRecord{reason: why}
	if item.entry != nil {
		switch why {
		case absenceExpiredTTL:
			rec.age, rec.class = now.Sub(item.entry.CreatedAt), c.ttlClassOfLocked(item.entry)
		case absenceExpiredMax:
			rec.age, rec.class = now.Sub(item.entry.BornAt), c.ttlClassOfLocked(item.entry)
		}
	}
	c.absences.noteLocked(item.key, rec, c.maxEntries)
	return rec
}

// NoteDeclined records that the resolve for key was refused by a Put gate, so a
// later lookup that finds no cell reads LookupDeclined. A key with a live cell is
// left alone (a transient decline keeps the cell, and a permanent one evicts it
// through EvictUnstorable, which records its own). Nil-safe; the caller has
// already excluded an inert resolve (#443).
func (c *ResolvedCacheStore) NoteDeclined(key string) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, live := c.index[key]; live {
		return
	}
	c.absences.noteLocked(key, absenceRecord{reason: absenceDeclined}, c.maxEntries)
}

// AbsenceLedgerLenForTest reports how many departure records the ledger holds.
// TEST-ONLY.
func (c *ResolvedCacheStore) AbsenceLedgerLenForTest() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.absences.recs)
}
