package cache

// issue1724_change_driven_expiry_test.go — #1724: tracked entries never expire
// on a timer; memory eviction and invalidation are the only exits.
//
// Every arm drives the real store and the real dep tracker. The store clock is
// virtual (SetClockForTest) so a "10 hour" idle pod costs nothing.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var t1724GVR = schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "things"}

type t1724Clock struct{ now atomic.Int64 }

func (k *t1724Clock) Now() time.Time          { return time.Unix(0, k.now.Load()) }
func (k *t1724Clock) Advance(d time.Duration) { k.now.Add(int64(d)) }

// t1724Store builds a store on a virtual clock with a 1 h TTL and the default
// 24 h max age, under a reset dep tracker and a complete RBAC snapshot.
func t1724Store(t *testing.T, maxEntries int) (*ResolvedCacheStore, *t1724Clock) {
	t.Helper()
	CompleteRBACSnapshotForTest(t)
	ResetDepsForTest()
	t.Cleanup(ResetDepsForTest)
	c := newResolvedCache(maxEntries, 1<<30, time.Hour)
	c.maxEntryAge = 24 * time.Hour
	k := &t1724Clock{}
	k.now.Store(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC).UnixNano())
	t.Cleanup(c.SetClockForTest(k.Now))
	return c, k
}

// t1724Put stores a body under key with one exact dep edge (a tracked entry).
func t1724Put(t *testing.T, c *ResolvedCacheStore, key string, e *ResolvedEntry, edges bool) {
	t.Helper()
	if e == nil {
		e = &ResolvedEntry{}
	}
	if e.RawJSON == nil {
		e.RawJSON = []byte(`{}`)
	}
	if !c.put(key, e) {
		t.Fatalf("put %s refused", key)
	}
	if edges {
		Deps().Record(context.Background(), key, t1724GVR, "ns", "obj")
	}
}

// markUntrackedForTest simulates the one thing that makes a cell with dependency
// edges untracked without a per-entry bound: an edge dropped at DEPS_MAX_RECORDS.
// The #248/#315/#316/#378 age-rule tests keep covering the UNTRACKED path
// through it (a tracked cell has no age rule at all, #1724).
func markUntrackedForTest(key string) {
	if dsI, ok := Deps().reverse.Load(key); ok {
		dsI.(*depSet).incomplete.Store(true)
	}
}

// t1724StampResolveStart records where the body's resolve began on the dep-event
// sequence, which a real Put takes from the resolve's dep-gen sink.
func t1724StampResolveStart(c *ResolvedCacheStore, key string, seq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.index[key].Value.(*lruItem).entry
	e.resolveStart, e.hasResolveStart = seq, true
}

func TestIssue1724_TrackedEntryOutlivesTTLAndMaxAge(t *testing.T) {
	c, clk := t1724Store(t, 10)
	t1724Put(t, c, "tracked", nil, true)
	clk.Advance(48 * time.Hour) // far past the 1 h TTL and the 24 h max age
	if _, ok := c.Get("tracked"); !ok {
		t.Fatalf("a tracked entry must outlive the TTL and the max entry age")
	}
	if _, ok := c.GetNoTouch("tracked"); !ok {
		t.Fatalf("the internal read path must agree")
	}
	if _, live := c.CellPutSeq("tracked"); !live {
		t.Fatalf("CellPutSeq must agree: the cell is live")
	}
	if got := c.ReapPastMaxEntryAgeForTest(); got != 0 {
		t.Fatalf("the reaper must not reap a tracked cell, reaped %d", got)
	}
	if _, ok := c.Get("tracked"); !ok {
		t.Fatalf("still resident after the reaper pass")
	}
}

// Each untracked class keeps today's bounds, one control per class.
func TestIssue1724_UntrackedClassesKeepTheirBounds(t *testing.T) {
	cases := []struct {
		name  string
		entry *ResolvedEntry
		edges bool
		setup func(key string)
	}{
		{"no_dependency_edges", nil, false, nil},
		{"own_ttl_override", &ResolvedEntry{TTLOverride: 30 * time.Minute}, true, nil},
		{"external_ttl", &ResolvedEntry{ExternalTTL: true}, true, nil},
		{"refresh_suppressed", nil, true, func(key string) { refreshSuppressed.Store(key, "declined") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, clk := t1724Store(t, 10)
			t.Cleanup(func() { refreshSuppressed.Delete("k") })
			t1724Put(t, c, "k", tc.entry, tc.edges)
			if tc.setup != nil {
				tc.setup("k")
			}
			clk.Advance(2 * time.Hour)
			if _, res := c.GetReportingMiss("k"); res.Miss != LookupExpiredTTL {
				t.Fatalf("an untracked entry (%s) must still expire on its TTL; got %v", tc.name, res.Miss)
			}
		})
	}
}

func TestIssue1724_DroppedEdgeMakesTheEntryUntracked(t *testing.T) {
	c, clk := t1724Store(t, 10)
	t1724Put(t, c, "k", nil, true)
	if !EntryTracked("k", c.index["k"].Value.(*lruItem).entry) {
		t.Fatalf("precondition: one recorded edge is tracked")
	}
	d := Deps()
	d.maxRecords = d.totalRecords.Load() // the cap is now reached
	before := d.recordDroppedCap.Load()
	d.Record(context.Background(), "k", t1724GVR, "ns", "second") // dropped at the cap
	if d.recordDroppedCap.Load() != before+1 {
		t.Fatalf("the second edge must have been dropped at the cap")
	}
	if EntryTracked("k", c.index["k"].Value.(*lruItem).entry) {
		t.Fatalf("an entry that lost an edge at DEPS_MAX_RECORDS must be untracked")
	}
	clk.Advance(2 * time.Hour)
	if _, res := c.GetReportingMiss("k"); res.Miss != LookupExpiredTTL {
		t.Fatalf("and it keeps the TTL; got %v", res.Miss)
	}
}

func TestIssue1724_MemoryEvictionHasItsOwnColdCause(t *testing.T) {
	c, _ := t1724Store(t, 2)
	t1724Put(t, c, "a", nil, true)
	t1724Put(t, c, "b", nil, true)
	t1724Put(t, c, "c", nil, true) // the entry cap evicts the LRU tail, "a"
	if _, res := c.GetReportingMiss("a"); res.Miss != LookupEvictedMemory {
		t.Fatalf("an LRU eviction must read LookupEvictedMemory, got %v", res.Miss)
	}
	// An invalidation keeps the other cause.
	want := c.index["b"].Value.(*lruItem).entry
	if !c.EvictUnrefreshable("b", want) {
		t.Fatalf("precondition: EvictUnrefreshable removes b")
	}
	if _, res := c.GetReportingMiss("b"); res.Miss != LookupEvicted {
		t.Fatalf("an invalidation must read LookupEvicted, got %v", res.Miss)
	}
	if c.evictLRUTotal.Load() != 1 {
		t.Fatalf("evict_lru_total must count the one memory eviction, got %d", c.evictLRUTotal.Load())
	}
}

// P3 — a missed dirty-mark is found from state.
func TestIssue1724_MissedMarkIsHealedFromState(t *testing.T) {
	c, _ := t1724Store(t, 10)
	var enq []string
	windowOpen := false
	oldEnq, oldOpen := missedMarkEnqueue, missedMarkWindowOpen
	missedMarkEnqueue = func(k string) { enq = append(enq, k) }
	missedMarkWindowOpen = func(string) bool { return windowOpen }
	t.Cleanup(func() { missedMarkEnqueue, missedMarkWindowOpen = oldEnq, oldOpen })

	start := depEventSeq.Load()
	t1724Put(t, c, "k", nil, true)
	t1724StampResolveStart(c, "k", start)

	c.ReapPastMaxEntryAgeForTest()
	if len(enq) != 0 {
		t.Fatalf("control: nothing moved after the body's resolve, nothing enqueued; got %v", enq)
	}
	Deps().bumpCoordinateGen(t1724GVR, "ns", "obj") // an event no mark followed
	c.ReapPastMaxEntryAgeForTest()
	if len(enq) != 1 || enq[0] != "k" || c.missedMarkHealedTotal.Load() != 1 {
		t.Fatalf("a dependency moved after the body resolved with no window open: want one enqueue of k; got %v healed=%d",
			enq, c.missedMarkHealedTotal.Load())
	}
	windowOpen = true // a mark DID arrive: the refresher owns the cell
	c.ReapPastMaxEntryAgeForTest()
	if len(enq) != 1 {
		t.Fatalf("an open dirty window must suppress the heal; got %v", enq)
	}
}

func TestIssue1724_UnrelatedEventDoesNotHeal(t *testing.T) {
	c, _ := t1724Store(t, 10)
	var enq []string
	oldEnq, oldOpen := missedMarkEnqueue, missedMarkWindowOpen
	missedMarkEnqueue = func(k string) { enq = append(enq, k) }
	missedMarkWindowOpen = func(string) bool { return false }
	t.Cleanup(func() { missedMarkEnqueue, missedMarkWindowOpen = oldEnq, oldOpen })
	start := depEventSeq.Load()
	t1724Put(t, c, "k", nil, true)
	t1724StampResolveStart(c, "k", start)
	Deps().bumpCoordinateGen(schema.GroupVersionResource{Group: "other", Version: "v1", Resource: "x"}, "ns", "obj")
	c.ReapPastMaxEntryAgeForTest()
	if len(enq) != 0 {
		t.Fatalf("an event on a coordinate the cell does not depend on must not enqueue; got %v", enq)
	}
}

// P2 — the audit's cursor visits every resident cell within ceil(N/sample) calls.
func TestIssue1724_ReconcileCursorCoversResidencyInBoundedCalls(t *testing.T) {
	c, _ := t1724Store(t, 100)
	const n, sample = 23, 5
	for i := 0; i < n; i++ {
		t1724Put(t, c, "key-"+string(rune('a'+i)), nil, true)
	}
	seen := map[string]int{}
	calls := 0
	for len(seen) < n && calls <= (n+sample-1)/sample {
		c.RangeMetadataCursor(sample, func(m ResolvedEntryMeta) bool { seen[m.KeyHash]++; return true })
		calls++
	}
	if len(seen) != n || calls != (n+sample-1)/sample {
		t.Fatalf("the cursor must cover all %d cells in exactly ceil(N/sample)=%d calls; covered %d in %d",
			n, (n+sample-1)/sample, len(seen), calls)
	}
	for k, v := range seen {
		if v != 1 {
			t.Fatalf("cell %s visited %d times within one pass", k, v)
		}
	}
	c.RangeMetadataCursor(sample, func(ResolvedEntryMeta) bool { return true }) // starts the next pass
	if c.cursorCyclesTotal.Load() != 1 {
		t.Fatalf("one completed pass must be counted, got %d", c.cursorCyclesTotal.Load())
	}
}

// t1724InstallPredicate installs the orphan predicate the dispatchers package
// installs in production, reduced to what this package can express: no identity
// the cell records derives its key's sub-generation any more.
func t1724InstallPredicate(t *testing.T) {
	t.Helper()
	derives := func(user string, groups []string, want uint64) bool {
		return RBACSubGenForSubject(user, WithAuthenticatedGroup(user, groups)) == want
	}
	RegisterOrphanPredicate(func(in *ResolvedKeyInputs, e *ResolvedEntry) bool {
		if derives(in.RepresentativeUsername, in.RepresentativeGroups, in.RBACSubGen) {
			return false
		}
		for _, h := range e.RecentHitters() {
			if derives(h.Username, h.Groups, in.RBACSubGen) {
				return false
			}
		}
		return true
	})
	t.Cleanup(func() { RegisterOrphanPredicate(nil) })
}

// The orphan drop: a key-rotating event drops the cells no known identity reaches.
func TestIssue1724_RBACRotationDropsOrphanedCells(t *testing.T) {
	c, _ := t1724Store(t, 10)
	ResetPendingSubGenBumpsForTest()
	alice := []string{"devs"}
	mk := func(user string, groups []string, hitters ...HitterIdentity) *ResolvedEntry {
		e := &ResolvedEntry{Inputs: &ResolvedKeyInputs{
			CacheEntryClass:        "restactions",
			RepresentativeUsername: user,
			RepresentativeGroups:   groups,
			RBACSubGen:             RBACSubGenForSubject(user, WithAuthenticatedGroup(user, groups)),
		}}
		for _, h := range hitters {
			e.NoteHitter(h.Username, h.Groups)
		}
		return e
	}
	t1724Put(t, c, "alice-cell", mk("alice", alice), true)
	t1724Put(t, c, "bob-cell", mk("bob", []string{"ops"}), true)
	t1724Put(t, c, "shared-cell", mk("alice", alice, HitterIdentity{Username: "bob", Groups: []string{"ops"}}), true)
	t1724Put(t, c, "free-cell", &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: CacheEntryClassWidgetContent}}, true)
	t1724Put(t, c, "anon-cell", &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions", RBACSubGen: 0}}, true)

	t1724InstallPredicate(t)
	if got := c.DropRotatedOrphans(RotatedSubjectSet{}, true); got != 0 {
		t.Fatalf("control: before any rotation nothing is an orphan, dropped %d", got)
	}
	rotated := []subjectKey{{Kind: subjectKindUser, Name: "alice"}}
	BumpSubjectSubGens(rotated) // alice's RBAC changed
	set := RotatedSubjectSet{set: map[subjectKey]struct{}{rotated[0]: {}}}
	if got := c.DropRotatedOrphans(set, false); got != 1 {
		t.Fatalf("exactly alice-cell is orphaned, dropped %d", got)
	}
	for key, want := range map[string]bool{
		"alice-cell":  false, // the only identity it records rotated
		"bob-cell":    true,  // bob's key did not move
		"shared-cell": true,  // bob, a recorded hitter, still derives its key
		"free-cell":   true,  // identity-free: its key folds no identity
		"anon-cell":   true,  // no recorded identity: nothing says whose it is
	} {
		if _, ok := c.GetNoTouch(key); ok != want {
			t.Fatalf("%s resident=%v want %v", key, ok, want)
		}
	}
	if _, res := c.GetReportingMiss("alice-cell"); res.Miss != LookupEvicted {
		t.Fatalf("an orphan drop is an invalidation (cold cause evicted); got %v", res.Miss)
	}
	if c.orphanDropTotal.Load() != 1 {
		t.Fatalf("orphan_drop_total=%d want 1", c.orphanDropTotal.Load())
	}
}

// The flush is the event: the drop runs from the publish barrier with no test call.
func TestIssue1724_TheFlushDropsTheOrphansAtTheEvent(t *testing.T) {
	c, _ := t1724Store(t, 10)
	ResetPendingSubGenBumpsForTest()
	t1724InstallPredicate(t)
	published := resolvedCachePublished.Load()
	resolvedCachePublished.Store(c)
	t.Cleanup(func() { resolvedCachePublished.Store(published) })
	e := &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions",
		RepresentativeUsername: "carol", RepresentativeGroups: []string{"g"},
		RBACSubGen: RBACSubGenForSubject("carol", WithAuthenticatedGroup("carol", []string{"g"}))}}
	t1724Put(t, c, "carol-cell", e, true)
	bumpTakenSubGens(takenSubGenBumps{
		subjects: []subjectKey{{Kind: subjectKindUser, Name: "carol"}},
		masks:    []subGenBumpSource{0},
	}, nextRBACState())
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := c.GetNoTouch("carol-cell"); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the publish-barrier flush must drop the orphaned cell without any further call")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The boot-window epoch is the second key-rotating event: it moves EVERY
// identity's sub-generation, so the cells minted before it are re-examined.
func TestIssue1724_TheBootWindowEpochDropsTheOrphansToo(t *testing.T) {
	c, _ := t1724Store(t, 10)
	ResetRBACSubGenForTest()
	t.Cleanup(ResetRBACSubGenForTest)
	t1724InstallPredicate(t)
	published := resolvedCachePublished.Load()
	resolvedCachePublished.Store(c)
	t.Cleanup(func() { resolvedCachePublished.Store(published) })
	e := &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions",
		RepresentativeUsername: "erin", RepresentativeGroups: []string{"g"},
		RBACSubGen: RBACSubGenForSubject("erin", WithAuthenticatedGroup("erin", []string{"g"}))}}
	t1724Put(t, c, "erin-cell", e, true)
	rbacEventSeenPreBuild.Store(true)
	if !rotateIfRBACEventSeenPreBuild() {
		t.Fatalf("the noted pre-build event must rotate")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := c.GetNoTouch("erin-cell"); !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the epoch rotation must drop the orphaned cell without any further call")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
