package cache

// register_weight_1884_test.go — #1884: the dependency records of the stored entries
// count in the store's budget, a full store evicts whole entries, and no record is ever
// dropped (register_weight.go).

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var gvr1884 = schema.GroupVersionResource{Group: "issue1884.example.io", Version: "v1", Resource: "gadgets"}

// setup1884 is a store wired to a tracker of its own; limit is DEPS_MAX_RECORDS, "" unset.
func setup1884(t *testing.T, limit string, entries int, bytes int64) (*DepTracker, *ResolvedCacheStore) {
	t.Helper()
	t.Setenv(envDepsMaxRecords, limit)
	ResetDepsForTest()
	t.Cleanup(ResetDepsForTest)
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(entries, bytes, time.Hour)
	Deps().SetStore(c)
	return Deps(), c
}

// answer1884 records n dependencies under key, as a resolve does, and stores its answer.
func answer1884(d *DepTracker, c *ResolvedCacheStore, key string, n int) bool {
	record1884(d, key, n)
	return c.put(key, &ResolvedEntry{RawJSON: []byte(`{}`)})
}

func record1884(d *DepTracker, key string, n int) {
	for i := 0; i < n; i++ {
		d.Record(context.Background(), key, gvr1884, "ns", fmt.Sprintf("%s-%d", key, i))
	}
}

// books1884 holds the count of weighed records against the index itself.
func books1884(t *testing.T, d *DepTracker, c *ResolvedCacheStore) {
	t.Helper()
	want := int64(0)
	c.mu.Lock()
	for key, el := range c.index {
		if !transientItem(el) {
			continue
		}
		dsI, ok := d.reverse.Load(key)
		if !ok {
			t.Errorf("RED: the stored entry %s has no record set", key)
			continue
		}
		dsI.(*depSet).deps.Range(func(_, _ any) bool { want++; return true })
	}
	c.mu.Unlock()
	if got := d.storedRecords.Load(); got != want {
		t.Errorf("RED: %d records are weighed, the stored entries have %d", got, want)
	}
}

// The store at its limit, by records and by bytes: whole entries go, the oldest first,
// and every entry that stays has all its records.
func TestRegister1884_AFullStoreEvictsWholeEntriesAndDropsNoRecord(t *testing.T) {
	const each = 4
	one := recordSetBytes + each*(recordBytes+coordinateBytes) + int64(len(`{}`))
	for name, s := range map[string]struct {
		limit string
		bytes int64
	}{
		"records": {fmt.Sprint(3*each + 1), 1 << 30},
		"bytes":   {"", 3*one + one/2},
	} {
		t.Run(name, func(t *testing.T) {
			d, c := setup1884(t, s.limit, 1000, s.bytes)
			for i := 0; i < 8; i++ {
				if !answer1884(d, c, fmt.Sprint("a", i), each) {
					t.Fatalf("RED: a%d was not stored although there is room for it", i)
				}
			}
			for i := 0; i < 8; i++ {
				key, n := fmt.Sprint("a", i), len(d.EdgesUnder(fmt.Sprint("a", i)))
				if there := c.Has(key); there != (i >= 5) {
					t.Errorf("RED: %s there: %v; the three newest have to be", key, there)
				} else if there && (n != each || !d.keyDepsComplete(key)) {
					t.Errorf("RED: %s is stored with %d of its %d records", key, n, each)
				} else if !there && n != 0 {
					t.Errorf("RED: %s is gone and left %d records", key, n)
				}
			}
			if _, marked := d.OnObjectEvent(gvr1884, "ns", "a7-3", objExists); marked != 1 {
				t.Errorf("RED: a change of the last dependency recorded reaches %d entries, want 1", marked)
			}
			if got := c.Stats().EvictLRUTotal; got != 5 {
				t.Errorf("%d evicted, want 5", got)
			}
			if got := DepsStatsByStat()["dropped_cap"]; got != 0 {
				t.Errorf("RED: dropped_cap=%d", got)
			}
			books1884(t, d, c)
		})
	}
}

// Without DEPS_MAX_RECORDS there is no limit on the number, and the stat says 0.
func TestRegister1884_NoLimitOnTheNumberByDefault(t *testing.T) {
	d, c := setup1884(t, "", 10, 1<<30)
	if got := DepsStatsByStat()["max_records"]; got != 0 {
		t.Fatalf("RED: max_records=%d, want 0", got)
	}
	answer1884(d, c, "a", 50)
	l := c.Load()
	if _, over := l.over(); over || l.Records != 50 || l.EntriesThatFit() != 10 {
		t.Fatalf("RED: load %+v", l)
	}
}

// Records made after the write weigh too. They evict nothing themselves, the next write does.
func TestRegister1884_RecordsMadeAfterTheWriteWeigh(t *testing.T) {
	d, c := setup1884(t, "10", 1000, 1<<30)
	c.put("old", &ResolvedEntry{RawJSON: []byte(`{}`)})
	record1884(d, "old", 12)
	if got := c.Load().Records; got != 12 {
		t.Fatalf("RED: %d records weighed, want 12", got)
	}
	if !c.Has("old") {
		t.Fatal("RED: a record evicted the entry")
	}
	answer1884(d, c, "new", 1)
	if c.Has("old") || !c.Has("new") {
		t.Fatalf("RED: old there: %v, new there: %v", c.Has("old"), c.Has("new"))
	}
	books1884(t, d, c)
}

// What an eviction cannot free does not weigh: records of a build under way, and those of
// pinned entries. Otherwise the store would empty itself.
func TestRegister1884_OnlyWhatAnEvictionFreesWeighs(t *testing.T) {
	d, c := setup1884(t, "10", 1000, 1<<30)
	record1884(d, "under way", 100)
	record1884(d, "pinned", 10)
	if !c.put("pinned", &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: true}) {
		t.Fatal("PRECONDITION: the pinned entry was not stored")
	}
	if !answer1884(d, c, "a", 3) || !answer1884(d, c, "b", 3) || !c.Has("a") {
		t.Fatal("RED: records nobody can evict pushed an entry out")
	}
	if l := c.Load(); l.Records != 6 || l.Entries != 2 {
		t.Fatalf("RED: load %+v, want 2 entries with 6 records", l)
	}
	books1884(t, d, c)

	// The pin is given up at a later write: from then on its records weigh, and the others go.
	c.put("pinned", &ResolvedEntry{RawJSON: []byte(`{}`)})
	if !c.Has("pinned") || c.Has("a") || c.Has("b") || c.Load().Records != 10 {
		t.Fatalf("RED: pinned there: %v, load %+v", c.Has("pinned"), c.Load())
	}
	books1884(t, d, c)

	// And the other way round.
	c.put("pinned", &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: true})
	if l := c.Load(); l.Records != 0 {
		t.Fatalf("RED: the records of a pinned entry weigh: %+v", l)
	}
	books1884(t, d, c)
}

// A refresh that finds the same dependencies weighs them once.
func TestRegister1884_ARefreshWeighsOnce(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	for i := 0; i < 3; i++ {
		answer1884(d, c, "a", 7)
	}
	if got := c.Load().Records; got != 7 {
		t.Fatalf("RED: %d records weighed, want 7", got)
	}
	c.DeleteForTest("a")
	if l := c.Load(); l.Records != 0 || l.Used() != 0 {
		t.Fatalf("RED: an empty store weighs %+v", l)
	}
}

// Under -race: records, writes, removals and ends of builds of the same keys at once. The
// count ends exact, and the limit holds after a last write.
func TestRegister1884_Race_TheCountIsExact(t *testing.T) {
	d, c := setup1884(t, "400", 1000, 1<<30)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			for i := 0; i < 3000; i++ {
				key := fmt.Sprintf("k%d", rng.Intn(40))
				switch rng.Intn(6) {
				case 0:
					c.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Pinned: rng.Intn(8) == 0})
				case 1:
					c.DeleteForTest(key)
				case 2:
					d.ReleaseUnstored(context.Background(), key)
				default:
					d.Record(context.Background(), key, gvr1884, "ns", fmt.Sprint(rng.Intn(60)))
				}
			}
		}()
	}
	wg.Wait()
	books1884(t, d, c)
	c.put("last", &ResolvedEntry{RawJSON: []byte(`{}`)})
	l := c.Load()
	if _, over := l.over(); over {
		t.Errorf("RED: the store is over its limit after a write: %+v", l)
	}
	books1884(t, d, c)
}

// The weights are computed from the structures. Here they are held against the heap, for
// small and for large record sets, with coordinates that many entries share and with
// coordinates that no two do. Everything the records need is made inside the measurement.
func TestRegisterWeight_MatchesTheHeap(t *testing.T) {
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for _, s := range []struct{ entries, each, coordinates int }{{8000, 6, 2000}, {2500, 33, 4000}, {500, 200, 4000}, {2500, 33, 2500 * 33}} {
		t.Run(fmt.Sprintf("%dx%d of %d", s.entries, s.each, s.coordinates), func(t *testing.T) {
			d := newDepTracker(0)
			names, keys := make([]string, s.coordinates), make([]string, s.entries)
			for i := range names {
				names[i] = fmt.Sprintf("object-%d", i)
			}
			for i := range keys {
				keys[i] = fmt.Sprintf("%064d", i)
			}
			before := heap()
			for i, key := range keys {
				d.noteStored(key, "", true)
				for j := 0; j < s.each; j++ {
					d.Record(context.Background(), key, gvr1884, "ns", names[(i*s.each+j)%len(names)])
				}
			}
			used := heap() - before
			records, _, coordinates := d.storedRegister()
			if coordinates != int64(s.coordinates) {
				t.Fatalf("HARNESS: %d coordinates, want %d", coordinates, s.coordinates)
			}
			if records != int64(s.entries*s.each) {
				t.Fatalf("HARNESS: %d records, want %d", records, s.entries*s.each)
			}
			weighed := records*recordBytes + int64(s.entries)*recordSetBytes + coordinates*coordinateBytes
			t.Logf("%d entries with %d records each: heap %d bytes, weighed %d (%.2f); a record weighs %d, a set %d, a coordinate %d",
				s.entries, s.each, used, weighed, float64(weighed)/float64(used), recordBytes, recordSetBytes, coordinateBytes)
			if r := float64(weighed) / float64(used); r < 0.8 || r > 1.25 {
				t.Errorf("RED: the store weighs %.2f of what the heap holds", r)
			}
			runtime.KeepAlive(d)
			runtime.KeepAlive(names)
			runtime.KeepAlive(keys)
		})
	}
}

// An entry that is over the limit on its own is not stored and evicts nobody. One that
// grows so heavy at a refresh leaves, alone.
func TestRegister1884_TooHeavyOnItsOwnEvictsNobody(t *testing.T) {
	for name, s := range map[string]struct {
		limit string
		bytes int64
		body  int // of the heavy one
		n     int // its records
	}{
		"records":          {"10", 1 << 30, 2, 11},
		"bytes of records": {"", 40 * recordBytes, 2, 40},
		"body":             {"", 40 * recordBytes, int(40 * recordBytes), 1},
	} {
		t.Run(name, func(t *testing.T) {
			d, c := setup1884(t, s.limit, 1000, s.bytes)
			answer1884(d, c, "a", 3)
			answer1884(d, c, "b", 3)
			for _, key := range []string{"new", "a"} {
				record1884(d, key, s.n)
				if stored := c.put(key, &ResolvedEntry{RawJSON: make([]byte, s.body)}); stored || c.Has(key) {
					t.Errorf("RED: %s is stored although it is over the limit alone", key)
				}
				if !c.Has("b") {
					t.Fatalf("RED: %s pushed another entry out before it went itself", key)
				}
			}
			if got := c.Stats().EvictLRUTotal; got != 2 {
				t.Errorf("RED: %d evicted, want the two heavy ones", got)
			}
			books1884(t, d, c)
		})
	}
}

// The walk's lines: one WARN per walk that finds evictions, one INFO when they are over.
func TestRegister1884_TheWalkSaysThatTheStoreIsFull(t *testing.T) {
	d, c := setup1884(t, "10", 1000, 1<<30)
	walk := func() string {
		var out bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil))) // INFO and up
		defer slog.SetDefault(prev)
		c.reportMemory(c.Stats())
		return out.String()
	}
	answer1884(d, c, "a", 4)
	if out := walk(); out != "" {
		t.Fatalf("RED: a store with room says %s", out)
	}
	for i := 0; i < 2; i++ {
		answer1884(d, c, fmt.Sprint("b", i), 4)
		answer1884(d, c, fmt.Sprint("c", i), 4)
		if out := walk(); strings.Count(out, "cache.memory.full") != 1 || !strings.Contains(out, "limits=DEPS_MAX_RECORDS ") {
			t.Fatalf("RED: walk %d over a full store says %q", i, out)
		}
	}
	if out := walk(); strings.Count(out, "cache.memory.room_again") != 1 || strings.Contains(out, "cache.memory.full") {
		t.Fatalf("RED: the first walk without evictions says %q", out)
	}
	if out := walk(); out != "" {
		t.Fatalf("RED: the walk after that says %q", out)
	}
}

// The WARN names the limit that is full, not always the same one.
func TestRegister1884_TheWarningNamesTheLimit(t *testing.T) {
	for want, s := range map[string]struct {
		limit   string
		entries int
		bytes   int64
	}{
		"RESOLVED_CACHE_MAX_ENTRIES": {"", 1, 1 << 30},
		"RESOLVED_CACHE_MAX_BYTES":   {"", 1000, recordSetBytes + 5*recordBytes},
		"DEPS_MAX_RECORDS":           {"3", 1000, 1 << 30},
	} {
		t.Run(want, func(t *testing.T) {
			d, c := setup1884(t, s.limit, s.entries, s.bytes)
			answer1884(d, c, "a", 2)
			answer1884(d, c, "b", 2)
			out := captureSlog(t, func() { c.reportMemory(c.Stats()) })
			if !strings.Contains(out, want) {
				t.Fatalf("RED: %s is full, the walk says %q", want, out)
			}
			for _, other := range memoryLimitNames {
				if other != want && strings.Contains(out, other) {
					t.Errorf("RED: %s is full, the walk names %s too: %q", want, other, out)
				}
			}
		})
	}
}

// An answer that read a version nobody watches keeps the TTL (#1921) and is counted.
func TestRegister1884_AnUnwatchedVersionStaysUntrackedAndIsCounted(t *testing.T) {
	d, c := setup1884(t, "", 1000, 1<<30)
	ctx := WithL1KeyContext(context.Background(), "a")
	depGenSinkFromContext(ctx).edgeDropped.Store(true)
	d.Record(ctx, "a", gvr1884, "ns", "x")
	if !c.putPlain(ctx, false, false, "a", &ResolvedEntry{RawJSON: []byte(`{}`)}).Stored() {
		t.Fatal("PRECONDITION: not stored")
	}
	answer1884(d, c, "b", 1)
	c.ReapPastMaxEntryAgeForTest()
	if s := c.Stats(); s.UntrackedIncompleteResident != 1 || s.TrackedResident != 1 {
		t.Fatalf("RED: untracked_incomplete_resident=%d tracked_resident=%d, want 1 and 1", s.UntrackedIncompleteResident, s.TrackedResident)
	}
}
