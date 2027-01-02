// register_weight.go — #1884: the dependency records count in the store's budget.
//
// Every entry the store holds comes with its records: which objects and lists its
// answer was read from (deps.go). They are as much a part of what the entry costs as
// its body, and with many people and small answers they are the larger part. So the
// store weighs both against one budget, RESOLVED_CACHE_MAX_BYTES, and when it is used
// up it evicts the entry it would evict for its body, whole, with all its records.
//
// WHAT FOLLOWS FROM IT
//
//   - A record is never dropped, so an entry in the store has all its records and a
//     change reaches it.
//   - Only records of stored entries weigh. Those of a build that has not stored its
//     answer yet, and those kept for a key without an entry (RegisterEdgeHolder), are
//     not something an eviction could free; they leave with the build or the holder.
//     Pinned entries have a budget of their own and are never evicted for memory, so
//     theirs do not weigh here either.
//   - WHAT DOES NOT WEIGH HAS AN END. A build releases its records when it ends
//     (ReleaseUnstored). A declined-external mark goes when what it was taken on
//     changes, and when no identity derives its key any more (rbac_orphan_drop.go). A
//     refresh of a pinned entry takes out the records its new answer no longer has
//     (dropForeignEdges). A record made for an entry that has gone meanwhile is
//     released at once (RecordOfStored).
//   - The weight follows records added after the write, because some answers record
//     theirs only then. Room is made at the store's next write, never inside Record:
//     Record also runs under the store lock (reassertOwnEdges).
//   - DEPS_MAX_RECORDS, unset by default, is a second limit with the same effect.
//
//   - What an entry keeps about the filters of its lists (keyRights, marks_by_rights.go)
//     weighs with its records, as it stands: it is taken from the capacity of what holds
//     it, and goes with the set. For whom the entry is stored, and the filters themselves,
//     are held once for all entries that share them, and do not weigh.
//   - The coordinates the records point at are shared. The stored entries weigh the
//     part of them that their part of all records is.
//   - An entry that is too heavy for the limit on its own is not stored, and evicts
//     nobody (tooLargeLocked).

package cache

import (
	"container/list"
	"context"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// depSetStored marks a depSet whose entry the store holds and weighs (depSet.count).
// Far above any number of edges, and not the sign bit.
const depSetStored int64 = 1 << 62

// edges is the number of edges in the set.
func (ds *depSet) edges() int64 { return ds.count.Load() &^ depSetStored }

// countEdge counts one new edge and returns how many of it the store has to weigh.
func (ds *depSet) countEdge() int64 {
	if ds.count.Add(1)&depSetStored != 0 {
		return 1
	}
	return 0
}

// uncountEdge is countEdge for an edge that leaves a set that stays.
func (ds *depSet) uncountEdge() int64 {
	if ds.count.Add(-1)&depSetStored != 0 {
		return 1
	}
	return 0
}

// markStored and unmarkStored say that the store weighs the set, or no longer does.
// Each returns the number of edges that changes sides: 0 if nothing changed.
func (ds *depSet) markStored() int64 {
	if old := ds.count.Or(depSetStored); old&depSetStored == 0 {
		return old
	}
	return 0
}

func (ds *depSet) unmarkStored() int64 {
	if old := ds.count.And(^depSetStored); old&depSetStored != 0 {
		return old &^ depSetStored
	}
	return 0
}

// noteStored is told by the store of every write it accepted: the key's class
// (#479 1b / #603 PR-0) and whether the entry weighs in its budget. It makes the set
// of a key that has none yet, so that records made after the write are weighed too.
// Runs under the store lock, as every strip of a stored key does; the only lock it takes
// is keyRights.mu, under which nothing is called, and it must not call back into the store.
func (d *DepTracker) noteStored(l1Key, class string, weighed bool) {
	for {
		dsI, ok := d.reverse.Load(l1Key)
		if !ok {
			dsI, _ = d.reverse.LoadOrStore(l1Key, &depSet{})
		}
		ds := dsI.(*depSet)
		ds.setEntryClass(class)
		if weighed {
			d.storedRecords.Add(ds.markStored())
		} else {
			d.storedRecords.Add(-ds.unmarkStored())
		}
		d.weighRights(ds, weighed)
		if !ds.gone.Load() {
			return
		}
		d.storedRecords.Add(-ds.unmarkStored()) // the set was being taken away: mark the next one
		d.weighRights(ds, false)
	}
}

// weighRights says that the store weighs the set, or no longer does, for what it keeps
// about its lists.
func (d *DepTracker) weighRights(ds *depSet, weighed bool) {
	kr := &ds.rights
	kr.mu.Lock()
	defer kr.mu.Unlock()
	switch {
	case weighed && !kr.weighed:
		d.storedRights.Add(kr.bytes)
	case !weighed && kr.weighed:
		d.storedRights.Add(-kr.bytes)
	}
	kr.weighed = weighed
}

// rightsGrewLocked weighs what was added to kr. kr.mu is held.
func (d *DepTracker) rightsGrewLocked(kr *keyRights) {
	now := kr.bytesLocked()
	if kr.weighed {
		d.storedRights.Add(now - kr.bytes)
	}
	kr.bytes = now
}

// bytesLocked is what kr holds beside itself. Neither the slice nor the map gives room
// back when an edge is forgotten, so it never falls. A map has eight slots or twice, four
// times … as many, and grows when seven of eight are taken. kr.mu is held.
func (kr *keyRights) bytesLocked() int64 {
	bytes := int64(cap(kr.edges)) * edgeRightsBytes
	if kr.at != nil {
		slots := 8
		for slots*7/8 < len(kr.at) {
			slots *= 2
		}
		bytes += int64(slots) * edgeIndexBytes
	}
	return max(bytes, kr.bytes)
}

// rightsOf is what l1Key's set keeps about its lists, in bytes.
func (d *DepTracker) rightsOf(l1Key string) int64 {
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return 0
	}
	kr := &dsI.(*depSet).rights
	kr.mu.Lock()
	defer kr.mu.Unlock()
	return kr.bytes
}

// storedRegister is what the store asks at a write: the records of the entries it
// weighs, the optional limit on them (0: none), and their share of the coordinates.
func (d *DepTracker) storedRegister() (records, limit, coordinates int64) {
	// max: a record and its counts are several steps (recordInternalMode, addEdge).
	records = max(d.storedRecords.Load(), 0)
	all := max(d.totalRecords.Load(), records, 1)
	return records, d.maxRecords, int64(float64(max(d.coordinates.Load(), 0)) * float64(records) / float64(all))
}

// recordsOf is the number of l1Key's records.
func (d *DepTracker) recordsOf(l1Key string) int64 {
	if dsI, ok := d.reverse.Load(l1Key); ok {
		return dsI.(*depSet).edges()
	}
	return 0
}

// RecordOfStored records that l1Key's answer was read from the object (gvr, namespace,
// name), or from the list if name is "". It is for whoever has just read or stored that
// answer and records only then. Another write may have evicted the entry in between:
// a record that is new, or went into a new edge set while the eviction took the old one,
// is then released again, because no eviction would take it.
func (d *DepTracker) RecordOfStored(ctx context.Context, l1Key string, gvr schema.GroupVersionResource, namespace, name string) {
	if d == nil || Inert(ctx) {
		return
	}
	if l1Key == "" {
		loudFailEmptyL1Key(ctx, "RecordOfStored")
		return
	}
	if name == "" {
		name = listWildcard
	}
	dk := DepKey{GVR: gvr, Namespace: namespace, Name: name}
	added := d.recordInternalMode(ctx, l1Key, dk, recordPlain)
	d.rightsPlainRecord(ctx, l1Key, dk)
	if added {
		d.ReleaseUnstored(ctx, l1Key)
	}
}

// dropForeignEdges takes out the edges of key that the resolve on ctx, whose answer was
// just stored, did not record: they are of an earlier answer. Runs under the store lock,
// after reassertOwnEdges, so every edge of the resolve is there. Another build of key
// that recorded one of them before finds it missing at its own write (dropped) and
// records it again. No sink for key on ctx: nothing is known, and nothing goes.
func (d *DepTracker) dropForeignEdges(ctx context.Context, key string) {
	s := depGenSinkFromContext(ctx)
	for ; s != nil && s.key != key; s = s.parent {
	}
	dsI, ok := d.reverse.Load(key)
	if s == nil || !ok {
		return
	}
	ds := dsI.(*depSet)
	var foreign []DepKey
	s.mu.Lock()
	if s.ownN > 0 && int64(s.ownN) != ds.edges() { // equal: exactly its own
		ds.deps.Range(func(k, _ any) bool {
			if dk := k.(DepKey); !s.seen[dk] {
				foreign = append(foreign, dk)
			}
			return true
		})
	}
	s.mu.Unlock()
	if len(foreign) == 0 {
		return
	}
	ds.dropped.Store(true) // before the first one goes: see reassertOwnEdges
	for _, dk := range foreign {
		if _, had := ds.deps.LoadAndDelete(dk); !had {
			continue
		}
		d.storedRecords.Add(-ds.uncountEdge())
		if dk.Name == listWildcard {
			ds.rights.forget(dk)
		}
		if ksI, ok := d.forward.Load(dk); ok {
			ks := ksI.(*keySet)
			if _, in := ks.keys.LoadAndDelete(key); in {
				d.leaveBucket(dk, ks)
				d.totalRecords.Add(-1)
			}
		}
	}
}

// THE WEIGHTS are the sizes of what one record and one entry's set are made of, and
// TestRegisterWeight_MatchesTheHeap holds them against the heap. trieLeaf and
// trieBranch have the layout of the nodes of sync.Map (internal/sync.HashTrieMap), with
// *byte for every pointer: only their sizes are used.
type (
	trieLeaf struct {
		isEntry  bool
		overflow *byte
		key, val any
	}
	trieBranch struct {
		isEntry  bool
		dead     uint32
		mu       [2]uint32
		parent   *byte
		children [trieFanout]*byte
	}
)

const trieFanout = 16

// heapBytes is what the allocator hands out for one T, for the sizes used here: above 32
// and up to 256 bytes its classes are multiples of 16.
func heapBytes[T any]() float64 { return float64((reflect.TypeFor[T]().Size() + 15) &^ 15) }

var (
	// trieEntryBytes is one entry of a sync.Map without what key and value point to: its
	// leaf, and its share of the branches. A trie of n random hashes with a fanout of f
	// has about n / ln f branches.
	trieEntryBytes = heapBytes[trieLeaf]() + heapBytes[trieBranch]()/math.Log(trieFanout)

	// recordBytes is one record: the coordinate in the key's set, and the key in the
	// coordinate's bucket.
	recordBytes = int64(trieEntryBytes + heapBytes[DepKey]() +
		trieEntryBytes + heapBytes[string]())

	// recordSetBytes is one entry's set without its records: its place in the index, the
	// set, and the first branch of its map.
	recordSetBytes = int64(trieEntryBytes + heapBytes[string]() +
		heapBytes[depSet]() + heapBytes[trieBranch]())

	// coordinateBytes is one coordinate: its place in the index, its bucket, and the
	// first branch of the bucket's map.
	coordinateBytes = int64(trieEntryBytes + heapBytes[DepKey]() +
		heapBytes[keySet]() + heapBytes[trieBranch]())

	// edgeRightsBytes is what is kept about one list of an entry, and edgeIndexBytes one
	// slot of the map that finds it among many: key, value and a control byte.
	edgeRightsBytes = int64(reflect.TypeFor[edgeRights]().Size())
	edgeIndexBytes  = int64(reflect.TypeFor[DepKey]().Size()+reflect.TypeFor[int]().Size()) + 1
)

// StoreLoad is what the store holds against its limits. Pinned entries are not in it.
type StoreLoad struct {
	Entries, MaxEntries int64
	// BodyBytes and RegisterBytes share MaxBytes.
	BodyBytes, RegisterBytes, MaxBytes int64
	// Records of the entries; MaxRecords 0: no limit.
	Records, MaxRecords int64
}

// Used is the part of MaxBytes in use.
func (l StoreLoad) Used() int64 { return l.BodyBytes + l.RegisterBytes }

// The limits of the store, as the settings that carry them (memoryLimitNames).
const (
	limitEntries = iota
	limitBytes
	limitRecords
	memoryLimits
)

var memoryLimitNames = [memoryLimits]string{envResolvedCacheMaxEntries, envResolvedCacheMaxBytes, envDepsMaxRecords}

// over reports whether something has to go, and for which limit.
func (l StoreLoad) over() (limit int, over bool) {
	switch {
	case l.Used() > l.MaxBytes:
		return limitBytes, true
	case l.MaxRecords > 0 && l.Records > l.MaxRecords:
		return limitRecords, true
	case l.Entries > l.MaxEntries:
		return limitEntries, true
	}
	return 0, false
}

// EntriesThatFit is how many entries of the mean size the store holds when it is full,
// by the number of entries and of records. MeanEntryBytes covers the bytes.
func (l StoreLoad) EntriesThatFit() int64 {
	if l.MaxRecords > 0 && l.Entries > 0 && l.Records > 0 {
		return min(l.MaxEntries, int64(float64(l.MaxRecords)*float64(l.Entries)/float64(l.Records)))
	}
	return l.MaxEntries
}

// MeanEntryBytes is the mean of what an entry uses of MaxBytes, 0 for an empty store.
func (l StoreLoad) MeanEntryBytes() int64 {
	if l.Entries <= 0 {
		return 0
	}
	return l.Used() / l.Entries
}

// registerHooks connect the store with the tracker whose records it weighs. Hooks and
// no back-pointer, like the strip (setDepStripHook).
type registerHooks struct {
	noteStored func(l1Key, class string, weighed bool)
	// noteStoredFor comes after noteStored: for whom the key was stored.
	noteStoredFor func(l1Key string, in *ResolvedKeyInputs)
	stored        func() (records, limit, coordinates int64)
	recordsOf     func(l1Key string) int64
	// storedRights and rightsOf are the bytes of what is kept about lists: of all entries
	// that weigh, and of one.
	storedRights func() int64
	rightsOf     func(l1Key string) int64
}

// setRegisterHooks is called by DepTracker.SetStore. A store without a tracker has no
// records to weigh.
func (c *ResolvedCacheStore) setRegisterHooks(h registerHooks) {
	if c != nil {
		c.register.Store(&h)
	}
}

// noteStoredLocked tells the tracker of an accepted write. c.mu is held.
func (c *ResolvedCacheStore) noteStoredLocked(key string, entry *ResolvedEntry) {
	h := c.register.Load()
	if h == nil {
		return
	}
	class := ""
	if entry.Inputs != nil {
		class = entry.Inputs.CacheEntryClass
	}
	h.noteStored(key, class, !entry.Pinned)
	if h.noteStoredFor != nil {
		h.noteStoredFor(key, entry.Inputs)
	}
}

// loadLocked reads the store's load. O(1); c.mu is held.
func (c *ResolvedCacheStore) loadLocked() StoreLoad {
	l := StoreLoad{
		Entries:    int64(c.order.Len() - c.residentEntries),
		MaxEntries: int64(c.maxEntries),
		BodyBytes:  c.curBytes,
		MaxBytes:   c.maxBytes,
	}
	if h := c.register.Load(); h != nil {
		var coordinates int64
		l.Records, l.MaxRecords, coordinates = h.stored()
		l.RegisterBytes = l.Records*recordBytes + l.Entries*recordSetBytes + coordinates*coordinateBytes + h.storedRights()
	}
	return l
}

// Load returns what the store holds against its limits. Nil-safe.
func (c *ResolvedCacheStore) Load() StoreLoad {
	if c == nil {
		return StoreLoad{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loadLocked()
}

// tooLargeLocked returns written if it is over a limit on its own: every other entry
// would go first, and it after them. nil otherwise. c.mu is held.
func (c *ResolvedCacheStore) tooLargeLocked(written *list.Element) (victim *list.Element, watched bool) {
	if written == nil || !transientItem(written) {
		return nil, false
	}
	item := written.Value.(*lruItem)
	bytes, records, limit := item.bytes, int64(0), int64(0)
	if h := c.register.Load(); h != nil {
		_, limit, _ = h.stored()
		records = h.recordsOf(item.key)
		bytes += recordSetBytes + records*recordBytes + h.rightsOf(item.key)
	}
	if bytes <= c.maxBytes && (limit <= 0 || records <= limit) {
		return nil, false
	}
	if h := refreshHubCurrent.Load(); h != nil {
		_, watched = h.watched.Load(item.key)
	}
	return written, watched
}

// memoryReport is what the walk reported last. Only the walk's goroutine uses it.
type memoryReport struct {
	full                      bool
	evicted, watched, refused uint64
	byLimit                   [memoryLimits]uint64
}

// evictedFor counts evictions by the limit that asked for them.
type evictedFor [memoryLimits]atomic.Uint64

// reportMemory says, on the walk that runs anyway, that the store was full since the
// last one: one WARN a walk while that lasts, and one INFO when a walk finds it over. s
// is the walk's own reading of the store.
func (c *ResolvedCacheStore) reportMemory(s ResolvedCacheStats) {
	last := c.memoryFull
	now := memoryReport{evicted: s.EvictLRUTotal, watched: s.EvictSubscribedTotal, refused: s.RoomRefusedTotal}
	var limits []string
	for i := range now.byLimit {
		if now.byLimit[i] = c.evictedFor[i].Load(); now.byLimit[i] > last.byLimit[i] {
			limits = append(limits, memoryLimitNames[i])
		}
	}
	evicted, refused := now.evicted-last.evicted, now.refused-last.refused
	now.full = evicted+refused > 0
	c.memoryFull = now
	if !now.full && !last.full {
		return
	}
	use := []slog.Attr{
		slog.String("subsystem", "cache"),
		slog.Int("entries", s.Entries),
		slog.Int("max_entries", s.MaxEntries),
		slog.Int64("body_bytes", s.Bytes),
		slog.Int64("register_bytes", s.RegisterBytes),
		slog.Int64("max_bytes", s.MaxBytes),
		slog.Int64("register_records", s.RegisterRecords),
	}
	if !now.full {
		slog.LogAttrs(context.Background(), slog.LevelInfo, "cache.memory.room_again", use...)
		return
	}
	// log-ctx-waiver: worker: the store's periodic walk; the line is about the store since the last walk
	slog.LogAttrs(context.Background(), slog.LevelWarn, "cache.memory.full", append(use,
		slog.String("limits", strings.Join(limits, ",")),
		slog.Uint64("evicted", evicted),
		slog.Uint64("evicted_watched", now.watched-last.watched),
		slog.Uint64("not_stored", refused),
		slog.String("effect", "answers stay correct; those evicted are built again when somebody asks for them"),
		slog.String("hint", "raise the settings named in limits, and the memory limit of the pod with them"),
	)...)
}
