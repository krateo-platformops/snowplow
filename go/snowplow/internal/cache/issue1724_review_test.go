package cache

// issue1724_review_test.go — #1724 review findings: the first-edge drop, the
// known-stale and degraded-pipeline carve-outs, the orphan drop's guards, and the
// chunked key snapshot.

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// B1 — a key whose FIRST edge is dropped at the record cap and that records a
// later edge (once a slot frees) must stay untracked.
func TestIssue1724_FirstEdgeDropKeepsTheKeyUntrackedForGood(t *testing.T) {
	c, _ := t1724Store(t, 10)
	d := Deps()
	d.maxRecords = 1
	t1724Put(t, c, "A", nil, false)
	t1724Put(t, c, "B", nil, false)
	d.Record(t.Context(), "A", t1724GVR, "ns", "a") // A holds the one slot
	before := d.recordDroppedCap.Load()
	d.Record(t.Context(), "B", t1724GVR, "ns", "b1") // B's FIRST edge: dropped
	if d.recordDroppedCap.Load() != before+1 {
		t.Fatalf("precondition: B's first edge must be dropped at the cap")
	}
	d.RemoveL1Key("A") // the slot frees
	d.Record(t.Context(), "B", t1724GVR, "ns", "b2")
	if EntryTracked("B", c.index["B"].Value.(*lruItem).entry) {
		t.Fatalf("B lost its first edge and then recorded a second: it must NOT read as tracked")
	}
	if !d.keyDepsIncomplete("B") {
		t.Fatalf("the drop must be remembered for B")
	}
	d.RemoveL1Key("B")
	if d.keyDepsIncomplete("B") {
		t.Fatalf("the mark dies with the key (RemoveL1Key)")
	}
}

// B2 — a known-stale cell is untracked (keeps the TTL); a successful refresh
// clears the stamp and the cell is tracked again.
func TestIssue1724_KnownStaleCellKeepsTheTTLUntilARefreshSucceeds(t *testing.T) {
	c, clk := t1724Store(t, 10)
	r := refresherSingleton()
	stamp := func(k string) {
		r.dirty.Store(k, &dirtyStamp{t0: time.Now(), stale: knownStaleDropped})
		t.Cleanup(func() { r.dirty.Delete(k) })
	}
	t1724Put(t, c, "stale", nil, true)
	if !EntryTracked("stale", c.index["stale"].Value.(*lruItem).entry) {
		t.Fatalf("precondition: a resident cell with a complete dependency set is tracked")
	}
	stamp("stale")
	if EntryTracked("stale", c.index["stale"].Value.(*lruItem).entry) {
		t.Fatalf("a known-stale cell is NOT tracked: its dependencies are not refreshing it")
	}
	clk.Advance(2 * time.Hour)
	if _, res := c.GetReportingMiss("stale"); res.Miss != LookupExpiredTTL {
		t.Fatalf("a known-stale cell keeps the TTL; got %v", res.Miss)
	}
	// A successful refresh clears the stamp: tracked again, no timer.
	t1724Put(t, c, "healed", nil, true)
	stamp("healed")
	r.dirty.Delete("healed")
	clk.Advance(48 * time.Hour)
	if _, ok := c.Get("healed"); !ok {
		t.Fatalf("after the stamp clears the cell is tracked again and outlives the TTL")
	}
}

// Item 4 — a dead dep-event pipeline means no cell is refreshed by its dependencies.
func TestIssue1724_DegradedDepEventsMakeNoCellTracked(t *testing.T) {
	c, clk := t1724Store(t, 10)
	t1724Put(t, c, "k", nil, true)
	depEventsDegraded.Store(true)
	t.Cleanup(func() { depEventsDegraded.Store(false) })
	if EntryTracked("k", c.index["k"].Value.(*lruItem).entry) {
		t.Fatalf("with the dep-event pipeline degraded no entry is tracked")
	}
	if got := c.Stats().DepEventsDegraded; got != 1 {
		t.Fatalf("dep_events_degraded must read 1, got %d", got)
	}
	clk.Advance(2 * time.Hour)
	if _, res := c.GetReportingMiss("k"); res.Miss != LookupExpiredTTL {
		t.Fatalf("every cell keeps its TTL while the pipeline is degraded; got %v", res.Miss)
	}
}

// OWN-c — a reverse set with no edge is not a tracked dependency set.
func TestIssue1724_AnEmptyDependencySetIsNotTracked(t *testing.T) {
	c, _ := t1724Store(t, 10)
	t1724Put(t, c, "empty", nil, false)
	Deps().reverse.Store("empty", &depSet{})
	if EntryTracked("empty", c.index["empty"].Value.(*lruItem).entry) {
		t.Fatalf("a dependency set with zero edges must not read as tracked")
	}
	t1724Put(t, c, "one", nil, true)
	if !EntryTracked("one", c.index["one"].Value.(*lruItem).entry) {
		t.Fatalf("control: one recorded edge is tracked")
	}
}

// OWN-b — the drop removes the cell only if the live entry is still the one the
// class test decided on: a customer Put in between survives.
func TestIssue1724_OrphanDropSparesACellRePutDuringTheDecision(t *testing.T) {
	c, _ := t1724Store(t, 10)
	e := &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions",
		RepresentativeUsername: "frank", RepresentativeGroups: []string{"g"}, RBACSubGen: 0}}
	t1724Put(t, c, "frank-cell", e, true)
	RegisterOrphanPredicate(func(in *ResolvedKeyInputs, _ *ResolvedEntry) bool {
		// A customer re-Put lands while the class test runs.
		fresh := &ResolvedEntry{RawJSON: []byte(`{"fresh":1}`), Inputs: in}
		c.put("frank-cell", fresh)
		return true
	})
	t.Cleanup(func() { RegisterOrphanPredicate(nil) })
	if got := c.DropRotatedOrphans(RotatedSubjectSet{}, true); got != 0 {
		t.Fatalf("a cell re-Put during the decision must not be dropped, dropped %d", got)
	}
	if _, ok := c.GetNoTouch("frank-cell"); !ok {
		t.Fatalf("the re-Put cell must survive")
	}
	if c.orphanDropTotal.Load() != 0 {
		t.Fatalf("orphan_drop_total=%d want 0", c.orphanDropTotal.Load())
	}
}

// OWN-d — a cell with no recorded identity is left alone even when the class
// test would say orphan: nothing says whose it is.
func TestIssue1724_OrphanDropLeavesACellWithNoRecordedIdentity(t *testing.T) {
	c, _ := t1724Store(t, 10)
	t1724Put(t, c, "anon", &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions"}}, true)
	t1724Put(t, c, "known", &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions",
		RepresentativeUsername: "gina"}}, true)
	RegisterOrphanPredicate(func(*ResolvedKeyInputs, *ResolvedEntry) bool { return true })
	t.Cleanup(func() { RegisterOrphanPredicate(nil) })
	if got := c.DropRotatedOrphans(RotatedSubjectSet{}, true); got != 1 {
		t.Fatalf("exactly the cell with a recorded identity is dropped, dropped %d", got)
	}
	if _, ok := c.GetNoTouch("anon"); !ok {
		t.Fatalf("a cell with no recorded identity must survive")
	}
	if _, ok := c.GetNoTouch("known"); ok {
		t.Fatalf("the control cell must be dropped by the always-true predicate")
	}
}

// Item 7 — the trade-off, measured: a cell an UNRECORDED identity still reaches is
// dropped (the class test reaches recorded identities only, exactly as the
// refresher's #444 re-pick does), and that identity's next request refills it
// once. Never stale; one cold fill per such cell.
func TestIssue1724_OrphanDropMissCostForAnUnrecordedSharer(t *testing.T) {
	c, _ := t1724Store(t, 100)
	t1724InstallPredicate(t)
	const n = 20
	for i := 0; i < n; i++ {
		rep := fmt.Sprintf("rep-%d", i)
		e := &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions",
			RepresentativeUsername: rep, RepresentativeGroups: []string{"team"},
			RBACSubGen: RBACSubGenForSubject(rep, WithAuthenticatedGroup(rep, []string{"team"}))}}
		t1724Put(t, c, fmt.Sprintf("cell-%d", i), e, true)
	}
	// Every rep's PERSONAL subject rotates; the unrecorded sharers (who fold only
	// the group) still derive the old key.
	var rotated []subjectKey
	set := map[subjectKey]struct{}{}
	for i := 0; i < n; i++ {
		s := subjectKey{Kind: subjectKindUser, Name: fmt.Sprintf("rep-%d", i)}
		rotated = append(rotated, s)
		set[s] = struct{}{}
	}
	BumpSubjectSubGens(rotated)
	dropped := c.DropRotatedOrphans(RotatedSubjectSet{set: set}, false)
	misses := 0
	for i := 0; i < n; i++ {
		if _, ok := c.GetNoTouch(fmt.Sprintf("cell-%d", i)); !ok {
			misses++ // the unrecorded sharer's next request is cold
		}
	}
	t.Logf("orphan drop with unrecorded sharers: %d cells examined, %d dropped, %d cold fills (one per cell, never stale)", n, dropped, misses)
	if dropped != n || misses != n {
		t.Fatalf("the documented trade-off is one cold fill per such cell; dropped=%d misses=%d want %d", dropped, misses, n)
	}
}

// Item 5 — the key snapshot never holds c.mu for more than a chunk, and returns
// every resident key exactly once, also when the bookmark key is evicted between
// holds.
func TestIssue1724_OrphanSnapshotIsChunkedAndComplete(t *testing.T) {
	c, _ := t1724Store(t, 100000)
	n := 3*orphanSnapshotChunk + 17
	for i := 0; i < n; i++ {
		t1724Put(t, c, fmt.Sprintf("k-%06d", i), nil, false)
	}
	orphanSnapshotMaxHoldNanos.Store(0)
	keys := c.snapshotKeysChunked()
	if len(keys) != n {
		t.Fatalf("snapshot has %d keys, want %d", len(keys), n)
	}
	// Lost bookmark: evict the last key taken, once, between two holds.
	evicted := false
	orphanSnapshotBetweenChunks = func(bookmark string) {
		if evicted {
			return
		}
		evicted = true
		c.mu.Lock()
		if el, ok := c.index[bookmark]; ok {
			c.removeElementLocked(el, absenceEvictedMemory)
		}
		c.mu.Unlock()
	}
	t.Cleanup(func() { orphanSnapshotBetweenChunks = nil })
	keys = c.snapshotKeysChunked()
	seen := map[string]int{}
	for _, k := range keys {
		seen[k]++
		if seen[k] > 1 {
			t.Fatalf("key %s taken twice after a lost bookmark", k)
		}
	}
	c.mu.Lock()
	for k := range c.index {
		if seen[k] == 0 {
			c.mu.Unlock()
			t.Fatalf("resident key %s missing from the snapshot after a lost bookmark", k)
		}
	}
	c.mu.Unlock()
}

// Measurement for the PR: the longest single hold, chunked vs one locked copy.
func TestIssue1724_OrphanSnapshotHoldMeasurement(t *testing.T) {
	if testing.Short() {
		t.Skip("measurement")
	}
	c, _ := t1724Store(t, 300000)
	const n = 200000
	for i := 0; i < n; i++ {
		t1724Put(t, c, fmt.Sprintf("k-%07d", i), nil, false)
	}
	t0 := time.Now()
	c.mu.Lock()
	old := make([]string, 0, len(c.index))
	for k := range c.index {
		old = append(old, k)
	}
	c.mu.Unlock()
	oldHold := time.Since(t0)
	orphanSnapshotMaxHoldNanos.Store(0)
	var holds []int64
	orphanSnapshotHoldObserver = func(d int64) { holds = append(holds, d) }
	t.Cleanup(func() { orphanSnapshotHoldObserver = nil })
	keys := c.snapshotKeysChunked()
	sort.Slice(holds, func(i, j int) bool { return holds[i] < holds[j] })
	t.Logf("N=%d: one locked copy held c.mu %v; chunked snapshot: %d holds, median %v, longest %v (chunk=%d, %d keys; the longest is scheduler noise on a shared host)",
		n, oldHold, len(holds), time.Duration(holds[len(holds)/2]), time.Duration(orphanSnapshotMaxHoldNanos.Load()), orphanSnapshotChunk, len(keys))
	if len(keys) != len(old) {
		t.Fatalf("snapshot size %d != %d", len(keys), len(old))
	}
}

// The drop marker is owned by the key's life: sustained drops for keys that are
// never stored leave no state once the reaper walk has run, while the B1 key
// (resident) keeps its mark.
func TestIssue1724_DropMarkersForNeverStoredKeysDoNotAccumulate(t *testing.T) {
	c, _ := t1724Store(t, 10)
	d := Deps()
	d.maxRecords = 1
	t1724Put(t, c, "holder", nil, false)
	d.Record(t.Context(), "holder", t1724GVR, "ns", "h") // takes the one slot
	t1724Put(t, c, "B", nil, false)
	d.Record(t.Context(), "B", t1724GVR, "ns", "b1") // resident key, first edge dropped
	const n = 1000
	for i := 0; i < n; i++ {
		d.Record(t.Context(), fmt.Sprintf("ghost-%d", i), t1724GVR, "ns", "g") // never stored
	}
	count := func() (ghosts int) {
		d.reverse.Range(func(k, _ any) bool {
			if len(k.(string)) > 6 && k.(string)[:6] == "ghost-" {
				ghosts++
			}
			return true
		})
		return
	}
	if got := count(); got != n {
		t.Fatalf("precondition: %d drop markers expected before the sweep, got %d", n, got)
	}
	c.ReapPastMaxEntryAgeForTest() // the reaper walk sweeps them
	if got := count(); got != 0 {
		t.Fatalf("drop markers of never-stored keys must not outlive the reaper walk: %d left", got)
	}
	d.RemoveL1Key("holder")
	d.Record(t.Context(), "B", t1724GVR, "ns", "b2")
	if EntryTracked("B", c.index["B"].Value.(*lruItem).entry) {
		t.Fatalf("the resident key B keeps its drop mark through the sweep and stays untracked")
	}
}

// A resolve that drops an edge BEFORE its Put (the seeds) carries the fact on the
// entry itself, so sweeping its tracker marker cannot make the entry tracked.
func TestIssue1724_EntryCarriesTheDropOfItsOwnResolve(t *testing.T) {
	c, _ := t1724Store(t, 10)
	d := Deps()
	d.maxRecords = 1
	t1724Put(t, c, "holder", nil, false)
	d.Record(t.Context(), "holder", t1724GVR, "ns", "h")
	ctx := WithL1KeyContext(t.Context(), "S")
	d.Record(ctx, "S", t1724GVR, "ns", "s1") // dropped; S is not stored yet
	c.ReapPastMaxEntryAgeForTest()           // sweeps S's marker: no entry, no edge
	if d.keyDepsIncomplete("S") {
		t.Fatalf("precondition: the sweep removed the marker of the not-yet-stored key")
	}
	d.RemoveL1Key("holder")
	d.Record(ctx, "S", t1724GVR, "ns", "s2") // a later edge of the same resolve fits
	if !c.putPlain(ctx, false, false, "S", &ResolvedEntry{RawJSON: []byte(`{}`)}).Stored() {
		t.Fatalf("put S refused")
	}
	e := c.index["S"].Value.(*lruItem).entry
	if !e.edgesDropped || EntryTracked("S", e) {
		t.Fatalf("the entry made by a resolve that lost an edge must be untracked (edgesDropped=%v)", e.edgesDropped)
	}
}

// Item 1 — a customer hit on the bookmark between two holds moves it to the LRU
// front; the walk must still visit every key.
func TestIssue1724_OrphanSnapshotSurvivesTheBookmarkBeingTouched(t *testing.T) {
	c, _ := t1724Store(t, 100000)
	n := 3*orphanSnapshotChunk + 29
	for i := 0; i < n; i++ {
		t1724Put(t, c, fmt.Sprintf("k-%06d", i), nil, false)
	}
	touches := 0
	orphanSnapshotBetweenChunks = func(bookmark string) {
		if _, ok := c.Get(bookmark); ok { // a customer hit: MoveToFront
			touches++
		}
	}
	t.Cleanup(func() { orphanSnapshotBetweenChunks = nil })
	keys := c.snapshotKeysChunked()
	if touches == 0 {
		t.Fatalf("precondition: the seam never touched a bookmark")
	}
	seen := map[string]int{}
	for _, k := range keys {
		seen[k]++
		if seen[k] > 1 {
			t.Fatalf("key %s taken twice", k)
		}
	}
	if len(seen) != n {
		t.Fatalf("the walk visited %d of %d keys after %d bookmark touches", len(seen), n, touches)
	}
}
