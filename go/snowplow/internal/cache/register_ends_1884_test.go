package cache

// register_ends_1884_test.go — #1884: records no eviction can free have an end of their
// own: those of a pinned entry's earlier answers, those made for an entry that has gone,
// and those a declined-external mark holds (register_weight.go).

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// store1884 stores key under ctx, as a resolve does.
func store1884(t *testing.T, c *ResolvedCacheStore, ctx context.Context, key string, pinned bool) {
	t.Helper()
	if !c.putPlain(ctx, false, false, key, &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: pinned}).Stored() {
		t.Fatalf("PRECONDITION: %s was not stored", key)
	}
}

func names1884(d *DepTracker, key string) map[string]bool {
	out := map[string]bool{}
	for _, dk := range d.EdgesUnder(key) {
		out[dk.Name] = true
	}
	return out
}

// A refresh of a pinned entry leaves the records of its new answer and no other, in a
// store that is full of others. An entry that is not pinned keeps all: it can be evicted.
func TestRegisterEnds1884_APinnedRefreshDropsTheRecordsOfTheOldAnswer(t *testing.T) {
	for _, pinned := range []bool{true, false} {
		t.Run(map[bool]string{true: "pinned", false: "not pinned"}[pinned], func(t *testing.T) {
			d, c := setup1884(t, "20", 1000, 1<<30)
			const key = "list"
			for round := 0; round < 5; round++ { // each answer has one object more, and one less
				ctx := WithL1KeyContext(context.Background(), key)
				d.RecordList(ctx, key, gvr1884, "ns")
				for i := round; i < round+3; i++ {
					d.Record(ctx, key, gvr1884, "ns", "obj-"+itoa(i))
				}
				store1884(t, c, ctx, key, pinned)
				if pinned { // fill the store with others
					for i := 0; i < 10; i++ {
						answer1884(d, c, "other-"+itoa(round*10+i), 4)
					}
				}
			}
			got := names1884(d, key)
			if !pinned {
				if len(got) != 1+7 {
					t.Fatalf("RED: an entry that can be evicted lost records: %v", got)
				}
				return
			}
			if len(got) != 4 || !got["*"] || !got["obj-4"] || !got["obj-5"] || !got["obj-6"] || !d.keyDepsComplete(key) {
				t.Fatalf("RED: the fifth answer has the list and objects 4 to 6, the register %v", got)
			}
			if !c.Has(key) {
				t.Fatal("RED: a full store evicted the pinned entry")
			}
			if _, marked := d.OnObjectEvent(gvr1884, "ns", "obj-6", objExists); marked != 1 {
				t.Errorf("RED: a change of what the answer has marks %d entries, want 1", marked)
			}
			// 4 of the list, and what the stored others have; coordinates are those in use.
			if st, stored := d.Stats(), d.storedRecords.Load(); st.TotalRecords != stored+4 {
				t.Errorf("RED: %d records in all, %d of stored entries and 4 of the list", st.TotalRecords, stored)
			}
			buckets := int64(0)
			d.forward.Range(func(_, _ any) bool { buckets++; return true })
			if got := d.Stats().Coordinates; got != buckets {
				t.Errorf("RED: coordinates=%d, buckets %d", got, buckets)
			}
			books1884(t, d, c)
		})
	}
}

// Two builds of a pinned list at once: the first one stored drops a record of the second,
// which has it again when it is stored.
func TestRegisterEnds1884_AnotherBuildGetsItsRecordsBack(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	const key = "list"
	first, second := WithL1KeyContext(context.Background(), key), WithL1KeyContext(context.Background(), key)
	d.Record(first, key, gvr1884, "ns", "both")
	d.Record(second, key, gvr1884, "ns", "both")
	d.Record(second, key, gvr1884, "ns", "only-second")
	store1884(t, c, first, key, true)
	if got := names1884(d, key); len(got) != 1 {
		t.Fatalf("PRECONDITION: the first answer has one record, the register %v", got)
	}
	store1884(t, c, second, key, true)
	if got := names1884(d, key); !got["both"] || !got["only-second"] || len(got) != 2 {
		t.Fatalf("RED: the stored answer was read from two objects, the register has %v", got)
	}
	if _, marked := d.OnObjectEvent(gvr1884, "ns", "only-second", objExists); marked != 1 {
		t.Fatalf("RED: its change marks %d entries, want 1", marked)
	}
}

// Whoever records after reading an entry leaves nothing if the entry has gone meanwhile.
func TestRegisterEnds1884_ARecordForAGoneEntryIsReleased(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	for _, name := range []string{"obj", ""} { // an object, a list
		c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
		d.RecordOfStored(context.Background(), "k", gvr1884, "ns", name)
		if got := d.EdgesUnder("k"); len(got) != 1 || (name == "") != (got[0].Name == listWildcard) {
			t.Fatalf("PRECONDITION: the record of a stored entry: %v", got)
		}
		c.DeleteForTest("k")
		d.RecordOfStored(context.Background(), "k", gvr1884, "ns", name)
		if st := d.Stats(); st.TotalRecords != 0 || st.Coordinates != 0 {
			t.Fatalf("RED: %d records and %d coordinates are left for an entry that is not there", st.TotalRecords, st.Coordinates)
		}
	}
}

// The entry leaves while somebody who has read it records: its edge set is out of the
// index, and its edge is still in the bucket. The record of a list finds the edge there
// and puts it into a new set, which the eviction does not know.
func TestRegisterEnds1884_ARecordDuringTheEvictionIsReleased(t *testing.T) {
	for _, name := range []string{"obj", ""} { // an object, a list
		t.Run(map[bool]string{true: "list", false: "object"}[name == ""], func(t *testing.T) {
			d, c := setup1884(t, "", 1000, 1<<30)
			c.put("k", &ResolvedEntry{RawJSON: []byte(`{}`)})
			d.RecordOfStored(context.Background(), "k", gvr1884, "ns", name)

			newSet, done := make(chan struct{}), make(chan struct{})
			var removed, set atomic.Int64
			fn := func(stage, _ string) {
				switch {
				case stage == "removed" && removed.Add(1) == 1:
					go func() {
						defer close(done)
						d.RecordOfStored(context.Background(), "k", gvr1884, "ns", name)
					}()
					select { // the eviction holds the store's lock: a release waits for it
					case <-newSet:
					case <-done:
					}
				case stage == "set" && set.Add(1) == 1:
					close(newSet)
				}
			}
			depRecordHook.Store(&fn)
			t.Cleanup(func() { depRecordHook.Store(nil) })
			c.DeleteForTest("k")
			if removed.Load() == 0 {
				t.Fatal("HARNESS: the eviction took no edge set away")
			}
			<-done
			if (set.Load() != 0) != (name == "") {
				t.Fatalf("HARNESS: the record picked up %d edge sets", set.Load())
			}
			if d.hasEdges("k") {
				t.Errorf("RED: the entry is gone and left %v behind", d.EdgesUnder("k"))
			}
			if st := d.Stats(); st.TotalRecords != 0 || st.Coordinates != 0 {
				t.Errorf("RED: %d records and %d coordinates are left for an entry that is not there", st.TotalRecords, st.Coordinates)
			}
			books1884(t, d, c)
		})
	}
}

// A change of rights ends the marks of keys nobody derives any more, with their records.
func TestRegisterEnds1884_AMarkEndsWithTheRightsItsKeyIsMadeOf(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	set := EngineDeclinedExternalSet()
	set.Reset()
	t.Cleanup(set.Reset)
	t1724InstallPredicate(t)
	ResetPendingSubGenBumpsForTest()
	inputs := func(class, user string) *ResolvedKeyInputs {
		return &ResolvedKeyInputs{CacheEntryClass: class, RepresentativeUsername: user, RepresentativeGroups: []string{"g-" + user},
			RBACSubGen: RBACSubGenForSubject(user, WithAuthenticatedGroup(user, []string{"g-" + user}))}
	}
	for key, in := range map[string]*ResolvedKeyInputs{
		"moved": inputs("widgets", "alice"), "stays": inputs("widgets", "bob"),
		"no identity": inputs(CacheEntryClassWidgetContent, "alice"), "unknown": nil,
	} {
		ctx := WithL1KeyContext(context.Background(), key)
		record1884(d, key, 5)
		set.MarkWith(key, &DeclinedExternalMark{Inputs: in})
		d.ReleaseUnstored(ctx, key)
	}
	before := retired1884(DeclinedExternalRetiredRightsChanged)
	rotated := []subjectKey{{Kind: subjectKindUser, Name: "alice"}}
	c.DropRotatedOrphans(RotatedSubjectSet{set: map[subjectKey]struct{}{rotated[0]: {}}}, false)
	if set.Len() != 4 {
		t.Fatal("RED: a mark went before the rights moved")
	}
	BumpSubjectSubGens(rotated)
	c.DropRotatedOrphans(RotatedSubjectSet{set: map[subjectKey]struct{}{rotated[0]: {}}}, false)
	for key, want := range map[string]bool{"moved": false, "stays": true, "no identity": true, "unknown": true} {
		if set.Marked(key) != want || d.hasEdges(key) != want {
			t.Errorf("RED: %s: marked %v, has records %v, want both %v", key, set.Marked(key), d.hasEdges(key), want)
		}
	}
	if got := retired1884(DeclinedExternalRetiredRightsChanged) - before; got != 1 || set.Len() != 3 {
		t.Errorf("RED: %d marks counted as ended by rights, %d left, want 1 and 3", got, set.Len())
	}
}

func retired1884(reason string) uint64 {
	for _, r := range DeclinedExternalRetiredSnapshot() {
		if r.Reason == reason {
			return r.Count
		}
	}
	return 0
}

func obj1884(name string) DepKey { return DepKey{GVR: gvr1884, Namespace: "ns", Name: name} }

func objs1884(names ...string) (out []DepKey) {
	for _, n := range names {
		out = append(out, obj1884(n))
	}
	return out
}

// build1884 is a build of key that has made its records and not stored its answer yet.
func build1884(d *DepTracker, key string, records ...DepKey) context.Context {
	ctx := WithL1KeyContext(context.Background(), key)
	for _, dk := range records {
		d.recordInternal(ctx, key, dk)
	}
	return ctx
}

func refresh1884(t *testing.T, d *DepTracker, c *ResolvedCacheStore, key string, names ...string) {
	t.Helper()
	store1884(t, c, build1884(d, key, objs1884(names...)...), key, true)
}

// has1884 wants exactly these records under key, in both indexes, and counts that are
// those of the indexes.
func has1884(t *testing.T, d *DepTracker, c *ResolvedCacheStore, key string, records ...DepKey) {
	t.Helper()
	got := d.EdgesUnder(key)
	for _, dk := range records {
		if !d.hasExactEdge(key, dk) {
			t.Errorf("RED: the stored answer was built from %v, and has no record of it: %v", dk, got)
		}
	}
	if len(got) != len(records) {
		t.Errorf("RED: the stored answer was built from %v, the register has %v", records, got)
	}
	books1884(t, d, c)
	all, buckets, sets := int64(0), int64(0), int64(0)
	d.forward.Range(func(dk, v any) bool {
		buckets++
		n := int64(0)
		v.(*keySet).keys.Range(func(k, _ any) bool {
			n++
			if !d.hasExactEdge(k.(string), dk.(DepKey)) {
				t.Errorf("RED: the bucket of %v has %v, whose set does not name it", dk, k)
			}
			return true
		})
		if count := v.(*keySet).count.Load(); count != n || n == 0 {
			t.Errorf("RED: the bucket of %v holds %d keys and counts %d", dk, n, count)
		}
		all += n
		return true
	})
	d.reverse.Range(func(k, v any) bool {
		n := int64(0)
		v.(*depSet).deps.Range(func(_, _ any) bool { n++; return true })
		if count := v.(*depSet).edges(); count != n {
			t.Errorf("RED: the set of %v holds %d records and counts %d", k, n, count)
		}
		sets += n
		return true
	})
	if st := d.Stats(); st.TotalRecords != all || all != sets || st.Coordinates != buckets {
		t.Errorf("RED: %d records counted, %d in the buckets, %d in the sets; %d coordinates counted, %d there",
			st.TotalRecords, all, sets, st.Coordinates, buckets)
	}
}

// The write of one build is taking the records of the old answer out, and stops between
// two of them. Another build begins there and reads both: one is gone already, the other
// goes right after. When its own answer is stored, it has both.
func TestRegisterEnds1884_ABuildThatBeginsDuringARemoval(t *testing.T) {
	const key = "list"
	for name, old := range map[string][2]DepKey{
		"objects": {obj1884("a"), obj1884("b")},
		"lists":   {{GVR: gvr1884, Namespace: "ns-a", Name: listWildcard}, {GVR: gvr1884, Namespace: "ns-b", Name: listWildcard}},
	} {
		t.Run(name, func(t *testing.T) {
			d, c := setup1884(t, "", 1000, 1<<30)
			store1884(t, c, build1884(d, key, old[0], old[1], obj1884("y")), key, true)
			left := func() (n int) {
				for _, dk := range old {
					if _, ok := d.forward.Load(dk); ok {
						n++
					}
				}
				return n
			}

			// Whoever takes the last record of an object out tells the resolve memos, under
			// this lock: held here, it stops the removal after its first record.
			untrack := TrackDepMoves(NewSeedResolveMemo())
			t.Cleanup(func() { drainResolveMemoBucketGone(); untrack() })
			first, stored, done := build1884(d, key, obj1884("y")), false, make(chan struct{})
			bucketGoneMu.Lock()
			go func() {
				defer close(done)
				stored = c.putPlain(first, false, false, key, &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: true}).Stored()
			}()
			for ended := false; left() == 2 && !ended; runtime.Gosched() {
				select {
				case <-done:
					ended = true
				default:
				}
			}
			during := left()
			second := build1884(d, key, old[0], old[1], obj1884("y"))
			bucketGoneMu.Unlock()
			<-done
			if after := left(); !stored || during != 1 || after != 1 {
				t.Fatalf("HARNESS: stored %v; %d of the 2 old records there when the second build began, %d after the removal, want 1 and 1", stored, during, after)
			}

			before := d.reassertedEdgesTotal.Load()
			store1884(t, c, second, key, true)
			has1884(t, d, c, key, old[0], old[1], obj1884("y"))
			if got := d.reassertedEdgesTotal.Load() - before; got != 1 {
				t.Errorf("RED: %d records put back, want 1", got)
			}
		})
	}
}

// What a slow build has recorded is removed by the write of another one, and recorded again
// or not, before the slow one is stored. Nothing is missing then, nothing is counted twice,
// and only what is missing is put back. Whether the set lost records before the slow build
// began makes no difference.
func TestRegisterEnds1884_ARecordRemovedAndRecordedAgain(t *testing.T) {
	const key = "list"
	for name, s := range map[string]struct {
		between func(t *testing.T, d *DepTracker, c *ResolvedCacheStore)
		putBack uint64
	}{
		"removed": {func(t *testing.T, d *DepTracker, c *ResolvedCacheStore) {
			refresh1884(t, d, c, key, "y")
		}, 1},
		"recorded again by a build under way": {func(t *testing.T, d *DepTracker, c *ResolvedCacheStore) {
			refresh1884(t, d, c, key, "y")
			build1884(d, key, obj1884("x"))
		}, 0},
		"recorded again by a stored answer": {func(t *testing.T, d *DepTracker, c *ResolvedCacheStore) {
			refresh1884(t, d, c, key, "y")
			refresh1884(t, d, c, key, "x", "y")
		}, 0},
		"removed twice": {func(t *testing.T, d *DepTracker, c *ResolvedCacheStore) {
			refresh1884(t, d, c, key, "y")
			refresh1884(t, d, c, key, "x", "y")
			refresh1884(t, d, c, key, "y")
		}, 1},
	} {
		for _, earlier := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: ", and one removed earlier"}[earlier], func(t *testing.T) {
				d, c := setup1884(t, "", 1000, 1<<30)
				if earlier {
					refresh1884(t, d, c, key, "x", "y", "z")
				}
				refresh1884(t, d, c, key, "x", "y")
				slow := build1884(d, key, objs1884("x", "y")...)
				before := d.reassertedEdgesTotal.Load()
				s.between(t, d, c)
				store1884(t, c, slow, key, true)
				has1884(t, d, c, key, objs1884("x", "y")...)
				if got := d.reassertedEdgesTotal.Load() - before; got != s.putBack {
					t.Errorf("RED: %d records put back, want %d", got, s.putBack)
				}
			})
		}
	}
}

// The entry is evicted while a build of it is under way, once or twice, before the last
// record of the build or after it, and stored again by somebody else or not. The build's
// answer has all its records when it is stored, and none of the others'.
func TestRegisterEnds1884_AnEvictionDuringABuild(t *testing.T) {
	const key = "list"
	for _, evictions := range []int{1, 2} {
		for _, storedAgain := range []bool{true, false} {
			for _, before := range []bool{true, false} { // before the last record of the build
				name := map[int]string{1: "once", 2: "twice"}[evictions] +
					map[bool]string{true: ", before its last record", false: ", after its records"}[before] +
					map[bool]string{true: ", stored again", false: ", not stored again"}[storedAgain]
				t.Run(name, func(t *testing.T) {
					d, c := setup1884(t, "", 1000, 1<<30)
					refresh1884(t, d, c, key, "x", "z")
					slow := build1884(d, key, obj1884("x"))
					if !before {
						d.recordInternal(slow, key, obj1884("y"))
					}
					for i := 0; i < evictions; i++ {
						if i > 0 && !storedAgain {
							refresh1884(t, d, c, key, "z")
						}
						c.DeleteForTest(key)
						if c.Has(key) || d.hasEdges(key) {
							t.Fatal("HARNESS: the entry or a record of it is still there after the eviction")
						}
						if storedAgain {
							refresh1884(t, d, c, key, "z")
						}
					}
					if before {
						d.recordInternal(slow, key, obj1884("y"))
					}
					store1884(t, c, slow, key, true)
					has1884(t, d, c, key, objs1884("x", "y")...)
				})
			}
		}
	}
}

// However an entry leaves the store, its records and their weight leave with it, and those
// of the entry beside it stay.
func TestRegisterEnds1884_EveryWayOutGivesTheWeightBack(t *testing.T) {
	content := &ResolvedKeyInputs{CacheEntryClass: CacheEntryClassApistage, Group: gvr1884.Group, Version: gvr1884.Version, Resource: gvr1884.Resource}
	for name, s := range map[string]struct {
		inputs *ResolvedKeyInputs
		leave  func(c *ResolvedCacheStore, clk *t1724Clock, key string, e *ResolvedEntry)
	}{
		"its object was deleted": {nil, func(c *ResolvedCacheStore, _ *t1724Clock, key string, _ *ResolvedEntry) {
			c.DeleteForTest(key)
		}},
		"a read finds it too old": {nil, func(c *ResolvedCacheStore, clk *t1724Clock, key string, _ *ResolvedEntry) {
			markUntrackedForTest(key)
			clk.Advance(2 * time.Hour)
			c.Get(key)
		}},
		"the walk finds it too old": {nil, func(c *ResolvedCacheStore, clk *t1724Clock, key string, _ *ResolvedEntry) {
			markUntrackedForTest(key)
			clk.Advance(25 * time.Hour)
			c.ReapPastMaxEntryAgeForTest()
		}},
		"nobody derives its key any more": {nil, func(c *ResolvedCacheStore, _ *t1724Clock, key string, e *ResolvedEntry) {
			c.evictOrphan(key, e)
		}},
		"nobody can refresh it": {nil, func(c *ResolvedCacheStore, _ *t1724Clock, key string, e *ResolvedEntry) {
			c.EvictUnrefreshable(key, e)
		}},
		"its type is gone": {content, func(c *ResolvedCacheStore, _ *t1724Clock, key string, e *ResolvedEntry) {
			Deps().goneTypes.Store(gvr1884, struct{}{})
			c.dropContentOfGoneType(context.Background(), key, e)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c, clk := t1724Store(t, 100)
			resetRefresherForTest() // the walk may queue a refresh
			t.Cleanup(resetRefresherForTest)
			d := Deps()
			d.SetStore(c)
			answer1884(d, c, "stays", 3)
			record1884(d, "leaves", 5)
			if !c.put("leaves", &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: s.inputs}) {
				t.Fatal("PRECONDITION: not stored")
			}
			if l := c.Load(); l.Records != 8 || l.Entries != 2 {
				t.Fatalf("PRECONDITION: load %+v, want 2 entries with 8 records", l)
			}
			c.mu.Lock()
			e := c.index["leaves"].Value.(*lruItem).entry
			c.mu.Unlock()

			s.leave(c, clk, "leaves", e)
			if c.Has("leaves") || !c.Has("stays") {
				t.Fatalf("PRECONDITION: leaves there: %v, stays there: %v", c.Has("leaves"), c.Has("stays"))
			}
			if l := c.Load(); l.Records != 3 || l.Entries != 1 {
				t.Errorf("RED: load %+v, want 1 entry with 3 records", l)
			}
			if got := d.Stats().TotalRecords; got != 3 {
				t.Errorf("RED: %d records are left, want 3", got)
			}
			books1884(t, d, c)
		})
	}
}
