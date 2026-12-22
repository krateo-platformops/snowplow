package cache

// uaf_cell_lifetime_1651_test.go — #1651: a permission-filtered (userAccessFilter)
// cell takes the standard store lifetime and the same proactive keep-warm as every
// other identity-bound cell. These arms pin the store half of that ruling; the
// RBAC-rotation half (the Role / ClusterRole / group-binding falsifiers) runs
// through the real informers in internal/handlers/dispatchers
// (uaf_rbac_rotation_1651_test.go).
//
//	(e)  a UAF cell lives past 300 s (the retired #118 (d) cap) up to the store TTL
//	(f)  a UAF cell past 3/4 of the store TTL is kept warm (enqueued by the sweep)
//	(f2) the other TTLOverride cells keep their exclusion (the exclusion is decided
//	     from their own reason, not removed with the UAF cap)
//	BW   boot window: a UAF cell Put after the complete snapshot but BEFORE the
//	     bindings index is ready, then a Role rule edit in that window, is
//	     unreachable once the index is ready (#682 note → one rotation at ready).

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// uafInputs1651 is the shape every Put site stamps on a permission-filtered cell.
func uafInputs1651(name string) ResolvedKeyInputs {
	return ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "team-a", Name: name, HasUAF: true}
}

// (e) A HasUAF cell older than 300 s (the retired cap) is still a HIT under a 1 h
// store TTL, and its metadata reports no override and a remaining life measured
// against the store TTL. Mutant: stamp TTLOverride=300s for HasUAF at any Put.
func TestUAFCell_1651_LivesPastTheRetiredCap(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	in := uafInputs1651("aged")
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in, CreatedAt: time.Now().Add(-10 * time.Minute)})
	if _, ok := c.Get(key); !ok {
		t.Fatal("#1651 RED: a UAF cell 10 min old (past the retired 300 s cap, far inside the 1 h store TTL) is a MISS")
	}
	m, ok := c.MetadataForKey(key)
	if !ok || m.TTLOverrideSeconds != 0 || m.TTLRemainingSeconds < 40*60 {
		t.Fatalf("#1651 RED: UAF cell meta override=%d remaining=%ds, want 0 and ~50 min (ok=%v)", m.TTLOverrideSeconds, m.TTLRemainingSeconds, ok)
	}
}

// (f) A warm HasUAF cell past 3/4 of the store TTL is enqueued by the keep-warm
// sweep and re-resolved. Mutant: re-add a keep-warm exclusion that covers UAF
// cells (e.g. skip HasUAF, or re-stamp the cap so TTLOverrideSeconds != 0).
func TestUAFCell_1651_PastThreeQuartersTTLIsKeptWarm(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	cleanup := withCleanRefresher(t, 4, 0)
	defer cleanup()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "20") // 3/4 = 15 s
	t.Setenv("RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS", "86400")
	t.Setenv("RESOLVED_CACHE_SUMMARY_EVERY_SECONDS", "36000")
	t.Cleanup(SetRefresherRateFloorForTest("0"))
	resetResolvedCacheForTest()
	t.Cleanup(resetResolvedCacheForTest)
	resetRefresherForTest()

	c := ResolvedCache()
	if c == nil {
		t.Skip("resolved cache disabled in this environment")
	}
	Deps().SetStore(c)

	gvr := coherenceProbeGVR()
	in := uafInputs1651("uaf-warm")
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &in, CreatedAt: time.Now().Add(-16 * time.Second)})
	Deps().Record(context.Background(), key, gvr, "team-a", "uaf-warm")
	// #1724: with the cap gone (#1651) a UAF cell with a complete depSet is TRACKED
	// and change-driven, so keep-warm skips it (see the _TrackedCellIsNotKeptWarm
	// test below). This test holds the still-true case: an UNTRACKED UAF cell (an
	// edge dropped at DEPS_MAX_RECORDS) keeps the keep-warm age rule.
	MarkKeyUntrackedForTest(key)
	if _, ok := c.Get(key); !ok {
		t.Fatal("precondition: the UAF cell (4 s left of 20 s) must HIT, which warms it")
	}

	var reresolves atomic.Int32
	RegisterRefreshFunc("widgets", func(_ context.Context, k string, used ResolvedKeyInputs) error {
		reresolves.Add(1)
		c.put(k, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &used})
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)

	before := c.Stats().ProactiveRefreshTotal
	c.reapPastMaxEntryAge()
	if got := c.Stats().ProactiveRefreshTotal; got != before+1 {
		t.Fatalf("#1651 RED: a warm UAF cell past 3/4 TTL was not enqueued by the keep-warm sweep (%d->%d)", before, got)
	}
	for end := time.Now().Add(3 * time.Second); reresolves.Load() == 0 && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
	}
	if reresolves.Load() == 0 {
		t.Fatal("#1651 RED: the enqueued UAF cell was never re-resolved")
	}
}

// (f3) #1724 x #1651: a TRACKED per-identity UAF cell (complete depSet, no
// TTLOverride now that the cap is gone) is change-driven. Keep-warm must NOT
// enqueue it past 3/4 TTL (its freshness comes from listed-object dep edges; a
// caller RBAC change rotates its key), and a change to a listed object DOES
// refresh it through the dirty mark. Mutant: make reapPastMaxEntryAge keep-warm
// tracked cells again -> the first assertion goes RED.
func TestUAFCell_1651_TrackedCellIsNotKeptWarmButIsRefreshedOnDepChange(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	cleanup := withCleanRefresher(t, 4, 0)
	defer cleanup()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "20") // 3/4 = 15 s
	t.Setenv("RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS", "86400")
	t.Setenv("RESOLVED_CACHE_SUMMARY_EVERY_SECONDS", "36000")
	t.Cleanup(SetRefresherRateFloorForTest("0"))
	resetResolvedCacheForTest()
	t.Cleanup(resetResolvedCacheForTest)
	resetRefresherForTest()

	c := ResolvedCache()
	if c == nil {
		t.Skip("resolved cache disabled in this environment")
	}
	Deps().SetStore(c)

	gvr := coherenceProbeGVR()
	in := uafInputs1651("uaf-tracked")
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &in, CreatedAt: time.Now().Add(-16 * time.Second)})
	Deps().Record(context.Background(), key, gvr, "team-a", "uaf-tracked")
	got, ok := c.Get(key)
	if !ok {
		t.Fatal("precondition: the tracked UAF cell must HIT past 3/4 TTL")
	}
	if !EntryTracked(key, got) {
		t.Fatal("precondition: a UAF cell with a complete depSet and no override must be TRACKED")
	}

	var reresolves atomic.Int32
	RegisterRefreshFunc("widgets", func(_ context.Context, k string, used ResolvedKeyInputs) error {
		reresolves.Add(1)
		c.put(k, &ResolvedEntry{RawJSON: []byte(coherenceV2), Inputs: &used})
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)

	before := c.Stats().ProactiveRefreshTotal
	c.reapPastMaxEntryAge()
	if got := c.Stats().ProactiveRefreshTotal; got != before {
		t.Fatalf("#1724 RED: keep-warm enqueued a TRACKED UAF cell past 3/4 TTL (%d->%d); it is change-driven", before, got)
	}
	time.Sleep(200 * time.Millisecond)
	if n := reresolves.Load(); n != 0 {
		t.Fatalf("#1724 RED: the tracked UAF cell was re-resolved %d time(s) with no dependency change", n)
	}

	if marked := Deps().OnUpdate(gvr, "team-a", "uaf-tracked"); marked != 1 {
		t.Fatalf("OnUpdate dirty-marked %d keys, want 1 (the listed-object edge must mark the UAF cell)", marked)
	}
	for end := time.Now().Add(5 * time.Second); reresolves.Load() == 0 && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
	}
	if reresolves.Load() == 0 {
		t.Fatal("#1724 RED: a change to a listed object did not refresh the tracked UAF cell")
	}
}

// (f2) The exclusion stays for the cells whose bound IS their freshness mechanism
// (external-widget TTL, catalog-unservable backstop): same shape as (f) but with a
// TTLOverride, and it must NOT be enqueued. This is the discriminator that the
// exclusion was narrowed, not deleted: a mutant that drops the exclusion entirely
// turns this RED while (f) stays green.
func TestUAFCell_1651_ExternalTTLCellKeepsItsKeepWarmExclusion(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "20")
	t.Setenv("RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS", "86400")
	t.Setenv("RESOLVED_CACHE_SUMMARY_EVERY_SECONDS", "36000")
	resetResolvedCacheForTest()
	t.Cleanup(resetResolvedCacheForTest)
	c := ResolvedCache()
	if c == nil {
		t.Skip("resolved cache disabled in this environment")
	}
	Deps().SetStore(c)
	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Namespace: "team-a", Name: "ext"}
	key := ComputeKey(in)
	c.put(key, &ResolvedEntry{RawJSON: []byte(coherenceV1), Inputs: &in, CreatedAt: time.Now().Add(-7 * time.Second),
		TTLOverride: 8 * time.Second, ExternalTTL: true})
	Deps().Record(context.Background(), key, coherenceProbeGVR(), "team-a", "ext")
	if _, ok := c.Get(key); !ok {
		t.Fatal("precondition: the override cell must HIT")
	}
	before := c.Stats().ProactiveRefreshTotal
	c.reapPastMaxEntryAge()
	if got := c.Stats().ProactiveRefreshTotal; got != before {
		t.Fatalf("#1651: an external-TTL cell must stay excluded from keep-warm (a refresh would reset the TTL that bounds it); %d->%d", before, got)
	}
}

// BW — the boot window. A UAF cell is Put after the complete RBAC snapshot (the
// store admits nothing earlier, #1233) but before the bindings index is ready (the
// index is marked ready after the complete publish, rbac_snapshot.go). A Role rule
// edit in that window reaches onRoleUpdated through the REAL informer handler,
// which returns early (no per-subject bump, the index is not ready). The #682 note
// must make the ready transition rotate the key, so the cell minted before the
// edit is never looked up again. The edit here is a revoke (the cell holds a
// body the edit invalidates).
//
// Mutant: make notePreBuildRBACEvent a no-op (or drop the rotation at ready) and
// the old cell stays reachable under the post-ready key.
func TestUAFCell_1651_BootWindow_RoleEditBeforeIndexReadyRotatesAtReady(t *testing.T) {
	reset682(t)
	CompleteRBACSnapshotForTest(t)
	BumpRBACGenForTest() // the complete snapshot is published; the index is NOT ready

	c := newResolvedCache(10, 1<<20, time.Hour)
	mint := func() (string, ResolvedKeyInputs) {
		in := ResolvedKeyInputs{
			CacheEntryClass: "restactions", Group: "templates.krateo.io", Version: "v1", Resource: "restactions",
			Namespace: "krateo-system", Name: "uaf-ra", BindingUID: "C:uid1651", SubjectBindingSet: "set1651",
			RBACSubGen: RBACSubGenForSubject(identUser, identGroup), HasUAF: true,
		}
		return ComputeKey(in), in
	}
	oldKey, oldIn := mint()
	c.put(oldKey, &ResolvedEntry{RawJSON: []byte(`{"rows":["team-b/cm"]}`), Inputs: &oldIn})
	if _, ok := c.Get(oldKey); !ok {
		t.Fatal("precondition: the UAF cell Put in the boot window must be resident")
	}

	// The revoke, delivered by the real handler while the index is not ready.
	roleHandler682.OnUpdate(role682(cmRule682), role682(noRule682))

	SeedBindingsIndexFromSnapshotForTest(nil) // the ready transition
	newKey, _ := mint()
	if newKey == oldKey {
		t.Fatal("#1651 BOOT-WINDOW RED: a Role rule edit before the bindings index was ready did not rotate the key at ready — " +
			"the UAF cell minted before the edit is still served to its user, and with the #118 (d) cap gone nothing else evicts it")
	}
	if _, ok := c.Get(newKey); ok {
		t.Fatal("the post-ready key must miss: the pre-edit cell lives under the old key only")
	}
}
