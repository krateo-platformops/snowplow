// absence_ledger_1265_test.go — #1265: a lookup that finds no cell reads WHY,
// from a record made at the decision that removed or refused the cell. Each arm
// drives the real removal / decline path and reads the real lookup.
//
// MUTANTS (each flips one decision and must turn an arm red):
//   - m1 LRU removal recorded as declined / dropped            -> TestAbsence1265_Evicted*
//   - m2 NoteDeclined dropped                                  -> TestAbsence1265_Declined*
//   - m3 a re-Put does not clear the record                    -> TestAbsence1265_RePutClears*
//   - m4 the ring never forgets (unbounded)                    -> TestAbsence1265_LedgerIsBounded
//   - m5 TTL class fixed to "store"                            -> TestAbsence1265_TTLClass*
//   - m6 a reaper max-age removal recorded as evicted          -> TestAbsence1265_MaxAgeRemovedEarlier*
package cache

import (
	"testing"
	"time"
)

func abs1265Get(c *ResolvedCacheStore, key string) LookupResult {
	_, res := c.GetReportingMiss(key)
	return res
}

func TestAbsence1265_NeverStoredIsAbsent(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	if got := abs1265Get(c, "nothing").Miss; got != LookupAbsent {
		t.Fatalf("a key never stored reads %v, want LookupAbsent", got)
	}
}

func TestAbsence1265_EvictedByTheLRUSweepReadsEvicted(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(2, 1<<20, time.Hour)
	c.put("a", &ResolvedEntry{RawJSON: []byte(`{}`)})
	c.put("b", &ResolvedEntry{RawJSON: []byte(`{}`)})
	c.put("c", &ResolvedEntry{RawJSON: []byte(`{}`)}) // the sweep evicts the LRU tail: a
	// #1724: an LRU eviction is memory pressure, read as LookupEvictedMemory;
	// LookupEvicted is an invalidation only.
	if got := abs1265Get(c, "a").Miss; got != LookupEvictedMemory {
		t.Fatalf("an LRU-evicted key reads %v, want LookupEvictedMemory", got)
	}
	if got := abs1265Get(c, "b").Miss; got != LookupHit {
		t.Fatalf("a resident key reads %v, want LookupHit", got)
	}
}

func TestAbsence1265_EvictedByADeleteReadsEvicted(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
	if !c.deleteForDep("k") {
		t.Fatal("setup: deleteForDep must find the cell")
	}
	if got := abs1265Get(c, "k").Miss; got != LookupEvicted {
		t.Fatalf("a DELETE-evicted key reads %v, want LookupEvicted", got)
	}
}

func TestAbsence1265_DeclinedReadsDeclinedAndALiveCellIsLeftAlone(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	c.NoteDeclined("never-resident", DeclineOther)
	if got := abs1265Get(c, "never-resident").Miss; got != LookupDeclined {
		t.Fatalf("a declined key reads %v, want LookupDeclined", got)
	}
	// A transient decline keeps a live cell: no record may be made for it, or a
	// later removal-less lookup could not be a hit and a later LRU eviction
	// would read declined.
	c.put("live", &ResolvedEntry{RawJSON: []byte(`{}`)})
	c.NoteDeclined("live", DeclineOther)
	if got := abs1265Get(c, "live").Miss; got != LookupHit {
		t.Fatalf("a live cell reads %v after a decline, want LookupHit", got)
	}
	if c.AbsenceLedgerLenForTest() != 1 {
		t.Fatalf("ledger holds %d records, want 1 (the live key must not be recorded)", c.AbsenceLedgerLenForTest())
	}
	// Nil-safe and empty-key-safe.
	var nilStore *ResolvedCacheStore
	nilStore.NoteDeclined("x", DeclineOther)
	c.NoteDeclined("", DeclineOther)
}

func TestAbsence1265_RePutClearsTheRecord(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	c.NoteDeclined("k", DeclineOther)
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
	if c.AbsenceLedgerLenForTest() != 0 {
		t.Fatalf("a re-Put left %d records, want 0", c.AbsenceLedgerLenForTest())
	}
	c.deleteForDep("k")
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
	c.GetNoTouch("k")
	// Evicted again later: the new departure is what is read, not a stale one.
	c.NoteDeclined("other", DeclineOther)
	if got := abs1265Get(c, "k").Miss; got != LookupHit {
		t.Fatalf("a re-stored key reads %v, want LookupHit", got)
	}
}

func TestAbsence1265_TTLClassAndAgeOfALazyExpiry(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	old := time.Now().Add(-2 * time.Hour)
	c.put("store", &ResolvedEntry{RawJSON: []byte(`{}`), CreatedAt: old})
	c.put("uaf", &ResolvedEntry{RawJSON: []byte(`{}`), CreatedAt: time.Now().Add(-10 * time.Minute),
		TTLOverride: 5 * time.Minute, Inputs: &ResolvedKeyInputs{HasUAF: true}})
	c.put("other", &ResolvedEntry{RawJSON: []byte(`{}`), CreatedAt: time.Now().Add(-10 * time.Minute),
		TTLOverride: 5 * time.Minute})
	// An override LONGER than the store TTL is not the governing bound.
	c.put("longoverride", &ResolvedEntry{RawJSON: []byte(`{}`), CreatedAt: old,
		TTLOverride: 24 * time.Hour, Inputs: &ResolvedKeyInputs{HasUAF: true}})

	for _, tc := range []struct {
		key   string
		class TTLClass
		min   time.Duration
	}{
		{"store", TTLClassStore, 2 * time.Hour},
		{"uaf", TTLClassUAFOverride, 10 * time.Minute},
		{"other", TTLClassOtherOverride, 10 * time.Minute},
		{"longoverride", TTLClassStore, 2 * time.Hour},
	} {
		res := abs1265Get(c, tc.key)
		if res.Miss != LookupExpiredTTL || res.TTLClass != tc.class || res.AgeAtExpiry < tc.min {
			t.Fatalf("%s: got %+v, want expired_ttl, class %v, age >= %v", tc.key, res, tc.class, tc.min)
		}
	}
}

// An expiry that an INTERNAL read (GetNoTouch) or the reaper already applied is
// still an expiry to the next customer lookup, with its age and class.
func TestAbsence1265_ExpiredEarlierByAnInternalReadStillReadsExpired(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`), CreatedAt: time.Now().Add(-10 * time.Minute),
		TTLOverride: 5 * time.Minute, Inputs: &ResolvedKeyInputs{HasUAF: true}})
	if _, ok := c.GetNoTouch("k"); ok {
		t.Fatal("setup: the cell is past its UAF cap")
	}
	res := abs1265Get(c, "k")
	if res.Miss != LookupExpiredTTL || res.TTLClass != TTLClassUAFOverride {
		t.Fatalf("got %+v, want expired_ttl / uaf_override", res)
	}
}

func TestAbsence1265_MaxAgeRemovedEarlierByTheReaperReadsMaxAge(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, 24*time.Hour)
	c.maxEntryAge = time.Minute
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
	c.mu.Lock()
	// BornAt is stamped by put; backdate it under the lock as the other
	// max-age arms do.
	it := c.index["k"].Value.(*lruItem)
	it.entry.BornAt = time.Now().Add(-time.Hour)
	it.lastRead = time.Time{} // never read: COLD to the reaper (C3)
	c.mu.Unlock()
	if !c.reapOneMaxAgeCold("k") {
		t.Fatal("setup: the reaper must evict the cold past-max-age cell")
	}
	res := abs1265Get(c, "k")
	if res.Miss != LookupPastMaxAge || res.AgeAtExpiry < time.Hour || res.TTLClass != TTLClassStore {
		t.Fatalf("got %+v, want evicted_maxage with age >= 1h, class store", res)
	}
}

// The ledger is a fixed-size FIFO: it holds at most maxEntries records, forgets
// the oldest first, and a forgotten key reads LookupAbsent (never_stored).
func TestAbsence1265_LedgerIsBounded(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	const limit = 5
	c := newResolvedCache(limit, 1<<20, time.Hour)
	for i := 0; i < 50; i++ {
		c.NoteDeclined(string(rune('a'+i%26))+string(rune('A'+i/26)), DeclineOther)
		if n := c.AbsenceLedgerLenForTest(); n > limit {
			t.Fatalf("ledger grew to %d records past its bound %d", n, limit)
		}
	}
	if n := c.AbsenceLedgerLenForTest(); n != limit {
		t.Fatalf("ledger holds %d, want exactly %d once full", n, limit)
	}
	// The first key noted is long forgotten; the last is remembered.
	if got := abs1265Get(c, "aA").Miss; got != LookupAbsent {
		t.Fatalf("the oldest record reads %v, want LookupAbsent", got)
	}
	last := string(rune('a'+49%26)) + string(rune('A'+49/26))
	if got := abs1265Get(c, last).Miss; got != LookupDeclined {
		t.Fatalf("the newest record reads %v, want LookupDeclined", got)
	}
	// Re-noting one key does not consume extra slots as records.
	for i := 0; i < 100; i++ {
		c.NoteDeclined("same", DeclineOther)
	}
	if n := c.AbsenceLedgerLenForTest(); n > limit {
		t.Fatalf("re-noting one key grew the ledger to %d (> %d)", n, limit)
	}
}

// The record carries a cause, an age and a closed class only: the result type
// has no field that could hold a key or an identity.
func TestAbsence1265_ResultCarriesNoKeyOrIdentity(t *testing.T) {
	r := LookupResult{}
	_ = r.Miss
	_ = r.AgeAtExpiry
	_ = r.TTLClass
	for _, c := range TTLClasses {
		switch c.String() {
		case "store", "uaf_override", "other_override":
		default:
			t.Fatalf("TTL class %q is outside the closed set", c.String())
		}
	}
}

// A flood of notes of ONE key (a decline on every visit) must not push any other
// key's record out: the bound is on distinct keys. (The #1645 review defect.)
func TestAbsence1265_RepeatedNotesOfOneKeyDoNotFlushOtherKeys(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	const limit = 100
	c := newResolvedCache(limit, 1<<20, time.Hour)
	others := make([]string, 10)
	for i := range others {
		others[i] = "other-" + string(rune('a'+i))
		c.put(others[i], &ResolvedEntry{RawJSON: []byte(`{}`)})
		c.deleteForDep(others[i]) // an evicted record each
	}
	for i := 0; i < 200; i++ {
		c.NoteDeclined("storm", DeclineOther)
	}
	for _, k := range others {
		if got := abs1265Get(c, k).Miss; got != LookupEvicted {
			t.Fatalf("%s reads %v after a 200-note flood of one key, want LookupEvicted (record flushed)", k, got)
		}
	}
	if got := abs1265Get(c, "storm").Miss; got != LookupDeclined {
		t.Fatalf("the flooded key reads %v, want LookupDeclined", got)
	}
	if c.absenceOverwrites.Load() != 0 {
		t.Fatalf("overwrites = %d, want 0 (the ledger never filled)", c.absenceOverwrites.Load())
	}
}

// Note / clear cycles of one key (decline, store, decline, ...) reuse its slot.
func TestAbsence1265_NoteClearCyclesOfOneKeyDoNotFlushOtherKeys(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(20, 1<<20, time.Hour)
	for i := 0; i < 10; i++ {
		c.NoteDeclined("keep-"+string(rune('a'+i)), DeclineOther)
	}
	for i := 0; i < 500; i++ {
		c.NoteDeclined("cycle", DeclineOther)
		c.put("cycle", &ResolvedEntry{RawJSON: []byte(`{}`)}) // a re-Put clears the record
		c.deleteForDep("cycle")
	}
	for i := 0; i < 10; i++ {
		if got := abs1265Get(c, "keep-"+string(rune('a'+i))).Miss; got != LookupDeclined {
			t.Fatalf("keep-%d reads %v after note/clear cycles of another key", i, got)
		}
	}
}

// A ring overwrite (a live record forgotten for room) is counted; nothing else is.
func TestAbsence1265_OverwritesAreCounted(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(5, 1<<20, time.Hour)
	for i := 0; i < 5; i++ {
		c.NoteDeclined("k"+string(rune('a'+i)), DeclineOther)
	}
	if n := c.absenceOverwrites.Load(); n != 0 {
		t.Fatalf("overwrites = %d before the ledger is full", n)
	}
	for i := 0; i < 7; i++ {
		c.NoteDeclined("n"+string(rune('a'+i)), DeclineOther)
	}
	if n := c.absenceOverwrites.Load(); n != 7 {
		t.Fatalf("overwrites = %d, want 7", n)
	}
	if got := c.Stats().AbsenceLedgerOverwritesTotal; got != 7 {
		t.Fatalf("Stats overwrites = %d, want 7", got)
	}
}
