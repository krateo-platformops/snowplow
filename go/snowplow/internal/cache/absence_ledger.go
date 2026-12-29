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
// records: a fixed-size FIFO over the departures, the oldest forgotten first. A
// key that already has a record is updated in place, so the bound is on DISTINCT
// keys and one key noted again and again forgets nobody. Worst case at the
// default 100,000 entries: about 160 B per record (the 64-byte key digest shared
// by the map and the ring, a 16-byte ring string header, a 32-byte record, map
// overhead), so about 16 MB. Every record forgotten for room counts on
// absence_ledger_overwrites_total (resolved_cache stats on /debug/vars and
// snowplow_resolved_cache{stat} on OTLP), so a saturated ledger is readable. It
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
	// TTLClassOtherOverride — any other per-entry TTLOverride that is shorter
	// than the store TTL (the catalog-unservable backstop, an external-TTL
	// widget).
	TTLClassOtherOverride
)

func (t TTLClass) String() string {
	switch t {
	case TTLClassOtherOverride:
		return "other_override"
	}
	return "store"
}

// TTLClasses is the closed class set, in emit order.
var TTLClasses = []TTLClass{TTLClassStore, TTLClassOtherOverride}

// ttlClassOfLocked classifies the TTL that governs entry: an override only when
// it is the shorter bound (effectiveTTLLocked). Callers hold c.mu.
func (c *ResolvedCacheStore) ttlClassOfLocked(entry *ResolvedEntry) TTLClass {
	if entry == nil || entry.TTLOverride <= 0 || (c.ttl > 0 && entry.TTLOverride >= c.ttl) {
		return TTLClassStore
	}
	return TTLClassOtherOverride
}

// LookupResult is what one lookup found: the miss reason, and, for a cell that
// left by expiry, its age when it did and the TTL class that governed it.
type LookupResult struct {
	Miss LookupMiss
	// tooOld: this very lookup removed the cell because of its age, so whoever reads the
	// result tells the pages that watch it (tellTooOld). A later lookup of the absent key
	// gets the same Miss, and says nothing. Beside Miss it takes no room of its own.
	tooOld bool
	// AgeAtExpiry and TTLClass are set only for LookupExpiredTTL and
	// LookupPastMaxAge. AgeAtExpiry is the cell's age when the store noticed
	// the expiry (the lookup, or the reaper): CreatedAt-based for a TTL expiry,
	// BornAt-based for a max-age one.
	AgeAtExpiry time.Duration
	TTLClass    TTLClass
	// Decline is set only for LookupDeclined (#1725): why the resolve was
	// refused. DeclineNone when the record has none.
	Decline DeclineReason
	// dirty is set only for LookupHit (#1972): the hit's open window, read in the
	// critical section that took the entry, so it belongs to that body. Filled only
	// for a customer's read. nil: no open window, or an internal read.
	dirty *dirtyStamp
}

// InputsMoved reports whether an input of the body this lookup returned has moved
// (InputsMovedSincePut, asked together with taking the entry). Asked later, by key,
// it would answer for whatever body is stored by then: a refresh that lands between
// the two removes the mark, and the old body would read as fresh (#1972).
func (r LookupResult) InputsMoved() bool { return r.dirty != nil }

// absenceReason is why a key's cell is gone.
type absenceReason uint8

const (
	absenceEvicted       absenceReason = iota // the LRU sweep, or an invalidation
	absenceDeclined                           // a Put-gate decline
	absenceExpiredTTL                         // past its TTL
	absenceExpiredMax                         // past the max entry age
	absenceEvictedMemory                      // #1724: the LRU capacity sweep (memory pressure) only
)

func (r absenceReason) miss() LookupMiss {
	switch r {
	case absenceDeclined:
		return LookupDeclined
	case absenceExpiredTTL:
		return LookupExpiredTTL
	case absenceExpiredMax:
		return LookupPastMaxAge
	case absenceEvictedMemory:
		return LookupEvictedMemory
	}
	return LookupEvicted
}

type absenceRecord struct {
	reason absenceReason
	age    time.Duration
	class  TTLClass
	slot   int // this record's position in the ring
	// decline is the #1725 closed reason of an absenceDeclined record
	// (DeclineNone otherwise): measurement only, read to name a cold serve.
	decline DeclineReason
}

// absenceLedger is the bounded FIFO. Guarded by the store's mu.
//
// INVARIANT. ring[i] is the key whose record sits in slot i, or "" for a dead
// slot (its record was cleared by a re-Put), and every dead slot is in free.
// A key with a record occupies exactly one slot for as long as it has one, so
// the slots count DISTINCT keys: repeated notes of one key, and note/clear
// cycles of one key, neither add slots nor push another key's record out.
type absenceLedger struct {
	recs map[string]absenceRecord
	ring []string
	free []int // dead slots, reused before the ring overwrites a live record
	head int   // the oldest slot, once the ring is full and no slot is free
}

// noteLocked records key's departure. A key that already has a record is
// updated in place. A new key takes a dead slot if there is one, else a fresh
// slot while the ring holds fewer than limit, else it overwrites the oldest
// record. It reports whether a live record of ANOTHER key was forgotten to make
// room (a ring overwrite).
func (l *absenceLedger) noteLocked(key string, rec absenceRecord, limit int) (overwrote bool) {
	if limit <= 0 {
		return false
	}
	if l.recs == nil {
		l.recs = map[string]absenceRecord{}
	}
	if cur, ok := l.recs[key]; ok {
		rec.slot = cur.slot
		l.recs[key] = rec
		return false
	}
	switch {
	case len(l.free) > 0:
		rec.slot = l.free[len(l.free)-1]
		l.free = l.free[:len(l.free)-1]
		l.ring[rec.slot] = key
	case len(l.ring) < limit:
		rec.slot = len(l.ring)
		l.ring = append(l.ring, key)
	default:
		rec.slot = l.head
		delete(l.recs, l.ring[l.head]) // free is empty, so the slot is live
		overwrote = true
		l.ring[l.head] = key
		l.head = (l.head + 1) % len(l.ring)
	}
	l.recs[key] = rec
	return overwrote
}

func (l *absenceLedger) clearLocked(key string) {
	rec, ok := l.recs[key]
	if !ok {
		return
	}
	delete(l.recs, key)
	l.ring[rec.slot] = ""
	l.free = append(l.free, rec.slot)
}

// resultLocked is the lookup result for an absent key: its record, else
// LookupAbsent.
func (l *absenceLedger) resultLocked(key string) LookupResult {
	rec, ok := l.recs[key]
	if !ok {
		return LookupResult{Miss: LookupAbsent}
	}
	return LookupResult{Miss: rec.reason.miss(), AgeAtExpiry: rec.age, TTLClass: rec.class, Decline: rec.decline}
}

// noteAbsenceLocked writes one record and counts a ring overwrite (a live record
// forgotten for room): the saturation signal. A never_stored reading while
// absence_ledger_overwrites_total climbs may be a forgotten key. Callers hold c.mu.
func (c *ResolvedCacheStore) noteAbsenceLocked(key string, rec absenceRecord) {
	if c.absences.noteLocked(key, rec, c.maxEntries) {
		c.absenceOverwrites.Add(1)
	}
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
	c.noteAbsenceLocked(item.key, rec)
	return rec
}

// NoteDeclined records that the resolve for key was refused by a Put gate for
// why (#1725), so a
// later lookup that finds no cell reads LookupDeclined. A key with a live cell is
// left alone (a transient decline keeps the cell, and a permanent one evicts it
// through EvictUnstorable, which records its own). Nil-safe; the caller has
// already excluded an inert resolve (#443).
func (c *ResolvedCacheStore) NoteDeclined(key string, why DeclineReason) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, live := c.index[key]; live {
		return
	}
	c.noteAbsenceLocked(key, absenceRecord{reason: absenceDeclined, decline: why})
}

// AbsenceLedgerLenForTest reports how many departure records the ledger holds.
// TEST-ONLY.
func (c *ResolvedCacheStore) AbsenceLedgerLenForTest() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.absences.recs)
}
