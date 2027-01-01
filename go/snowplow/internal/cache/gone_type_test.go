package cache

// gone_type_test.go: the stored copies of a type that is known to be gone leave the store,
// and nothing brings them back (gone_type.go).
//
// The CRD events, the store, its pass (#316) and the refresher are the real ones. Only what
// a refresh reads is made up: a copy can be refreshed while its type has an informer, unless
// the test says that the informer can't answer. The api package has the real fill.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const nsGoneType = "ns"

type fixGoneType struct {
	t      *testing.T
	rw     *ResourceWatcher
	store  *ResolvedCacheStore
	add    func(interface{})
	update func(_, _ interface{})
	clk    *c930Clock

	mu      sync.Mutex
	silent  map[schema.GroupVersionResource]bool // the informer is there and can't answer
	failed  map[schema.GroupVersionResource]int  // refreshes of a copy that failed
	copies  map[schema.GroupVersionResource]int  // refreshes of a copy that worked
	pages   map[schema.GroupVersionResource]int  // refreshes of the page built from it
	attempt func()                               // runs in every refresh of a copy
}

func gvrGoneType(i int, version string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: g1921, Version: version, Resource: fmt.Sprintf("parts%02d", i)}
}

const (
	oldGoneType = "v1-0-0"
	newGoneType = "v2-0-0"
)

// setupGoneType has n CRDs that serve both versions, an informer for each old version, and a
// running refresher.
func setupGoneType(t *testing.T, n int) *fixGoneType {
	t.Helper()
	t.Setenv(envResolvedCacheTTLSeconds, "3600")
	f := &fixGoneType{t: t, store: p3CacheEnv(t), clk: newC930Clock(), silent: map[schema.GroupVersionResource]bool{},
		failed: map[schema.GroupVersionResource]int{}, copies: map[schema.GroupVersionResource]int{}, pages: map[schema.GroupVersionResource]int{}}
	var types []schema.GroupVersionResource
	for i := range n {
		types = append(types, gvrGoneType(i, oldGoneType), gvrGoneType(i, newGoneType))
	}
	f.rw, f.add, f.update = setup807(t, types...)
	CompleteRBACSnapshotForTest(t)
	Deps().SetStore(f.store)
	f.store.SetClockForTest(f.clk.now)
	for i := range n {
		f.add(f.crd(i, oldGoneType, newGoneType))
		f.rw.EnsureResourceType(gvrGoneType(i, oldGoneType))
	}
	f.processed(n)

	RegisterRefreshFunc(CacheEntryClassApistage, func(ctx context.Context, key string, in ResolvedKeyInputs) error {
		gvr := schema.GroupVersionResource{Group: in.Group, Version: in.Version, Resource: in.Resource}
		f.mu.Lock()
		hook, silent := f.attempt, f.silent[gvr]
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		if silent || !f.rw.IsRegistered(gvr) {
			f.count(f.failed, gvr)
			return fmt.Errorf("content: %w", ErrContentNotServable)
		}
		f.count(f.copies, gvr)
		return f.replace(ctx, key, gvr, in)
	})
	RegisterRefreshFunc("restactions", func(ctx context.Context, key string, in ResolvedKeyInputs) error {
		gvr := schema.GroupVersionResource{Group: in.Group, Version: in.Version, Resource: in.Resource}
		f.count(f.pages, gvr)
		return f.replace(ctx, key, gvr, in)
	})
	ctx, cancel := context.WithCancel(context.Background())
	StartRefresher(ctx)
	// Last registered, first run: the refresher ends while what it reads is still there.
	t.Cleanup(func() { cancel(); resetRefresherForTest() })
	return f
}

func (f *fixGoneType) crd(i int, versions ...string) *bytesObject {
	served := map[string]bool{}
	for _, v := range versions {
		served[v] = true
	}
	return crdBytesObjServing(f.t, g1921, gvrGoneType(i, "").Resource, versions, served)
}

// processed waits until n CRD events have been worked on since the start.
func (f *fixGoneType) processed(n int) {
	f.t.Helper()
	if !WaitCRDDiscoveryProcessedForTest(uint64(n), 30000) {
		f.t.Fatalf("HARNESS: %d CRD events were not worked on: %s", n, crdDiscoveryStatsString())
	}
}

func (f *fixGoneType) count(m map[schema.GroupVersionResource]int, gvr schema.GroupVersionResource) {
	f.mu.Lock()
	m[gvr]++
	f.mu.Unlock()
}

// total returns the sum of m and sets it to zero.
func (f *fixGoneType) total(m map[schema.GroupVersionResource]int) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for gvr, v := range m {
		n += v
		delete(m, gvr)
	}
	return n
}

func (f *fixGoneType) setSilent(gvr schema.GroupVersionResource, silent bool) {
	f.mu.Lock()
	f.silent[gvr] = silent
	f.mu.Unlock()
}

func (f *fixGoneType) replace(ctx context.Context, key string, gvr schema.GroupVersionResource, in ResolvedKeyInputs) error {
	ctx = WithContentDepGenSink(ctx, gvr, nsGoneType, "")
	ok := f.store.replaceIfGenRefresh(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"again":1}`), Inputs: &in}, f.store.CaptureGen(key)).Stored()
	NoteRefreshWrite(ctx, key, ok)
	return nil
}

func inputsGoneType(class string, gvr schema.GroupVersionResource) ResolvedKeyInputs {
	return ResolvedKeyInputs{CacheEntryClass: class, Group: gvr.Group, Version: gvr.Version, Resource: gvr.Resource, Namespace: nsGoneType}
}

func copyKeyGoneType(gvr schema.GroupVersionResource) string {
	return ComputeKey(inputsGoneType(CacheEntryClassApistage, gvr))
}

// fillGoneType is a fill of gvr's list, in the steps of the real one (apistageContentServe):
// begin notes the beginning, store writes the copy, record notes what it depends on.
type fillGoneType struct {
	f   *fixGoneType
	gvr schema.GroupVersionResource
	key string
	ctx context.Context
	gen uint64

	atStart bool // stored by snowplow's own start, and read by nobody
}

func (f *fixGoneType) begin(gvr schema.GroupVersionResource) *fillGoneType {
	key := copyKeyGoneType(gvr)
	return &fillGoneType{f: f, gvr: gvr, key: key, gen: f.store.CaptureGen(key), ctx: WithContentDepGenSink(context.Background(), gvr, nsGoneType, "")}
}

func (p *fillGoneType) store() bool {
	in := inputsGoneType(CacheEntryClassApistage, p.gvr)
	return p.f.store.PutContentIfGen(p.ctx, p.key, &ResolvedEntry{RawJSON: []byte(`{"items":[]}`), Inputs: &in, SeededAtBoot: p.atStart}, p.gen)
}

func (p *fillGoneType) record() { Deps().RecordOfStored(p.ctx, p.key, p.gvr, nsGoneType, "") }

// fill stores gvr's list and returns its key.
func (f *fixGoneType) fill(gvr schema.GroupVersionResource) string {
	f.t.Helper()
	p := f.begin(gvr)
	if !p.store() {
		f.t.Fatalf("RED: the list of %s was not stored", gvr)
	}
	p.record()
	return p.key
}

// page stores an answer that was built from gvr's list and returns its key.
func (f *fixGoneType) page(gvr schema.GroupVersionResource) string {
	f.t.Helper()
	in := inputsGoneType("restactions", gvr)
	key, ctx := ComputeKey(in), WithContentDepGenSink(context.Background(), gvr, nsGoneType, "")
	Deps().RecordList(ctx, key, gvr, nsGoneType)
	if !f.store.putIfGen(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"page":1}`), Inputs: &in}, f.store.CaptureGen(key)) {
		f.t.Fatal("HARNESS: the page was not stored")
	}
	return key
}

// settle waits until the refresher has nothing to do, retries included (their delays are 1
// and 2 ms here): 40 looks in a row, 5 ms apart, see no work and no new retry.
func (f *fixGoneType) settle() {
	f.t.Helper()
	last, quiet := RefresherWorkSnapshot(), 0
	for end := time.Now().Add(60 * time.Second); quiet < 40; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			f.t.Fatal("HARNESS: the refresher does not come to rest")
		}
		now := RefresherWorkSnapshot()
		if quiet++; now.Outstanding != 0 || now != last {
			quiet = 0
		}
		last = now
	}
}

// pass is one of the store's passes, five minutes after the one before.
func (f *fixGoneType) pass() {
	f.clk.advance(5 * time.Minute)
	f.store.reapPastMaxEntryAge()
	f.settle()
}

// nothingLeft checks that key is not stored and that no record of it is left.
func (f *fixGoneType) nothingLeft(key, what string) {
	f.t.Helper()
	if f.store.Has(key) {
		f.t.Errorf("RED: %s is still stored", what)
	}
	if Deps().hasEdges(key) {
		f.t.Errorf("RED: %s left its dependency records behind", what)
	}
	if _, open := dirtyStampFor(key); open {
		f.t.Errorf("RED: %s left its mark behind", what)
	}
	if _, waits := refresherPeek().triggerGVRByKey.Load(key); waits {
		f.t.Errorf("RED: %s left the reason of its refresh behind", what)
	}
}

// An update of the platform: 34 types change their version, one right after the other.
func TestGoneType_ManyTypesDropTheirVersionAtOnce(t *testing.T) {
	const n = 34
	f := setupGoneType(t, n)
	var lists, kept []string
	for i := range n {
		gvr := gvrGoneType(i, oldGoneType)
		lists = append(lists, f.fill(gvr))
		f.page(gvr)
	}
	for i := range 2 { // the new version of two of them is in use already
		gvr := gvrGoneType(i, newGoneType)
		f.rw.EnsureResourceType(gvr)
		kept = append(kept, f.fill(gvr), f.page(gvr))
	}
	f.settle()
	if a, b, c := f.total(f.failed), f.total(f.copies), f.total(f.pages); a+b+c != 0 {
		t.Fatalf("HARNESS: %d, %d and %d refreshes before anything happened", a, b, c)
	}
	marks := Deps().dirtyMarkTotal.Load()

	for i := range n {
		f.update(f.crd(i, oldGoneType, newGoneType), f.crd(i, newGoneType))
	}
	f.processed(2 * n)
	f.settle()

	if got := f.total(f.failed); got != 0 {
		t.Errorf("RED: the update: %d failed tries for %d lists, want none", got, n)
	}
	if got := Deps().dirtyMarkTotal.Load() - marks; got != 2*n {
		t.Errorf("RED: %d marks, want %d: one for each list and one for each page", got, 2*n)
	}
	f.mu.Lock()
	for i := range n {
		if got := f.pages[gvrGoneType(i, oldGoneType)]; got != 1 {
			t.Errorf("RED: page %d was refreshed %d times, want once", i, got)
		}
	}
	f.mu.Unlock()
	if got := f.total(f.pages); got != n {
		t.Errorf("RED: %d refreshes of pages, want %d", got, n)
	}

	f.clk.advance(41 * time.Minute) // the first pass comes at minute 46
	for p := range 3 {
		f.pass()
		if got := f.total(f.failed); got != 0 {
			t.Errorf("RED: pass %d: %d failed tries for %d lists, want none", p+1, got, n)
		}
	}
	if got := f.total(f.pages) + f.total(f.copies); got != 0 {
		t.Errorf("RED: the passes refreshed %d answers that nothing changed", got)
	}
	left := 0
	for i, key := range lists {
		if f.store.Has(key) {
			left++
			continue
		}
		f.nothingLeft(key, fmt.Sprintf("list %d", i))
	}
	if left != 0 {
		t.Errorf("RED: %d of %d lists are still stored", left, n)
	}
	for _, key := range kept {
		if !f.store.Has(key) {
			t.Error("RED: an answer of the version that is served left the store")
		}
	}
}

// loseMarks lets every mark get lost until give is called.
func loseMarks() (give func()) {
	d := Deps()
	d.enqueueMu.Lock()
	one, many := d.enqueueFn, d.enqueueMultiFn
	d.enqueueFn, d.enqueueMultiFn = nil, nil
	d.enqueueMu.Unlock()
	return func() {
		d.enqueueMu.Lock()
		d.enqueueFn, d.enqueueMultiFn = one, many
		d.enqueueMu.Unlock()
	}
}

// Copies that count as in use although nobody has read them (SeededAtBoot): the pass never
// takes them for unused. They leave by their mark, or in the next pass if it was lost.
// The fill of a copy does not set SeededAtBoot today; the rule must not depend on that.
func TestGoneType_CopiesStoredAtTheStartThatNobodyRead(t *testing.T) {
	const n = 33
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("the marks were lost %v", lost), func(t *testing.T) {
			f := setupGoneType(t, n)
			var keys []string
			for i := range n {
				p := f.begin(gvrGoneType(i, oldGoneType))
				p.atStart = true
				if !p.store() {
					t.Fatal("HARNESS: not stored")
				}
				p.record()
				keys = append(keys, p.key)
			}
			f.settle()
			give := func() {}
			if lost {
				give = loseMarks()
			}
			for i := range n {
				f.update(f.crd(i, oldGoneType, newGoneType), f.crd(i, newGoneType))
			}
			f.processed(2 * n)
			give()
			f.settle()
			if got := f.total(f.failed); got != 0 {
				t.Errorf("RED: the update: %d failed tries for %d unread copies, want none", got, n)
			}
			if lost && !f.store.Has(keys[0]) {
				t.Fatal("HARNESS: the marks were not lost")
			}
			f.clk.advance(41 * time.Minute) // the first pass comes at minute 46
			for p := range 3 {
				f.pass()
				if got := f.total(f.failed); got != 0 {
					t.Errorf("RED: pass %d: %d failed tries for %d unread copies, want none", p+1, got, n)
				}
			}
			for i, key := range keys {
				f.nothingLeft(key, fmt.Sprintf("copy %d", i))
			}
		})
	}
}

// The CRD itself is deleted, and one that stays has its list kept.
func TestGoneType_TheCRDIsDeleted(t *testing.T) {
	f := setupGoneType(t, 2)
	gone, stays := gvrGoneType(0, oldGoneType), gvrGoneType(1, oldGoneType)
	key, other := f.fill(gone), f.fill(stays)
	f.settle()
	crdDiscoverySingleton().submitCRDLifecycleEvent(f.crd(0, oldGoneType, newGoneType), crdLifecycleDelete)
	f.processed(3)
	f.settle()
	if got := f.total(f.failed); got != 0 {
		t.Errorf("RED: %d failed tries, want none", got)
	}
	f.nothingLeft(key, "the list of a deleted type")
	if !f.store.Has(other) {
		t.Error("RED: the list of another type left the store")
	}
}

// A type that is only missing for a moment keeps its copy and its tries, all of them, in
// every pass, and the copy is refreshed once the type answers again.
func TestGoneType_ATypeThatIsOnlyMissingKeepsItsCopy(t *testing.T) {
	gvr := gvrGoneType(0, oldGoneType)
	for name, do := range map[string]func(*fixGoneType) int{ // returns the CRD events so far
		"the informer can't answer": func(*fixGoneType) int { return 1 },
		"discovery failed": func(f *fixGoneType) int {
			f.rw.SetDiscoveryClient(disco1921{err: errors.New("connection refused")})
			f.rw.RefreshDiscovery(context.Background())
			return 1
		},
		"discovery is cut": func(f *fixGoneType) int {
			f.rw.SetDiscoveryClient(disco1921{})
			f.rw.RefreshDiscovery(context.Background())
			return 1
		},
		"its LIST is refused": func(f *fixGoneType) int {
			f.rw.watchErrorHandlerFor(gvr)(nil, refusedListErr(gvr))
			return 2
		},
		"the CRD's versions can't be read": func(f *fixGoneType) int {
			f.update(f.crd(0, oldGoneType, newGoneType), f.crd(0))
			return 2
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := setupGoneType(t, 1)
			key := f.fill(gvr)
			f.settle()
			f.setSilent(gvr, true)
			f.processed(do(f))
			Deps().OnObjectEvent(gvr, nsGoneType, "x", objExists) // the list has changed
			f.settle()
			if got := f.total(f.failed); got != maxRefreshRequeues+1 {
				t.Fatalf("RED: %d tries, want %d as always", got, maxRefreshRequeues+1)
			}
			f.clk.advance(41 * time.Minute)
			f.pass()
			if got := f.total(f.failed); got != maxRefreshRequeues+1 {
				t.Errorf("RED: %d tries in the next pass, want %d as always", got, maxRefreshRequeues+1)
			}
			if !f.store.Has(key) {
				t.Fatal("RED: the list of a type that is only missing left the store")
			}
			f.setSilent(gvr, false)
			f.pass()
			if e, ok := f.store.GetNoTouch(key); !ok || string(e.RawJSON) != `{"again":1}` {
				t.Error("RED: the type answers again and its list was not refreshed")
			}
		})
	}
}

// holdRefresher keeps the refresher's only worker busy until release is called.
func (f *fixGoneType) holdRefresher() (release func()) {
	f.t.Helper()
	began, end := make(chan struct{}), make(chan struct{})
	var once sync.Once // a later pass refreshes it again
	RegisterRefreshFunc("widgets", func(context.Context, string, ResolvedKeyInputs) error {
		once.Do(func() { close(began) })
		<-end
		return nil
	})
	in := ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "holds the refresher"}
	key := ComputeKey(in)
	f.store.put(key, &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in})
	EnqueueRefresh(key)
	select {
	case <-began:
	case <-time.After(20 * time.Second):
		f.t.Fatal("HARNESS: the refresher did not begin")
	}
	return func() { close(end) }
}

// The CRD is registered anew, or the version comes back, before the refresher gets to the
// copy: it stays, with all its tries.
func TestGoneType_ATypeThatIsBackAtOnceKeepsItsCopy(t *testing.T) {
	gvr := gvrGoneType(0, oldGoneType)
	for name, away := range map[string]func(*fixGoneType){
		"the CRD is registered anew": func(f *fixGoneType) {
			crdDiscoverySingleton().submitCRDLifecycleEvent(f.crd(0, oldGoneType, newGoneType), crdLifecycleDelete)
		},
		"the version comes back": func(f *fixGoneType) {
			f.update(f.crd(0, oldGoneType, newGoneType), f.crd(0, newGoneType))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := setupGoneType(t, 1)
			key := f.fill(gvr)
			f.settle()
			release := f.holdRefresher()
			away(f)
			f.add(f.crd(0, oldGoneType, newGoneType))
			f.processed(3)
			release()
			f.settle() // its informer is not there yet
			if got := f.total(f.failed); got != maxRefreshRequeues+1 {
				t.Errorf("RED: %d tries, want %d as always", got, maxRefreshRequeues+1)
			}
			if !f.store.Has(key) {
				t.Fatal("RED: the type is back and its list left the store")
			}
			f.rw.EnsureResourceType(gvr)
			f.clk.advance(41 * time.Minute)
			f.pass()
			if f.total(f.copies) == 0 {
				t.Error("RED: the type is back and its list was not refreshed")
			}
		})
	}
}

// Served again after its copy has left: everything is as for a new type, also when the
// version goes a second time.
func TestGoneType_AVersionServedAgainIsLikeANewOne(t *testing.T) {
	f := setupGoneType(t, 1)
	gvr := gvrGoneType(0, oldGoneType)
	f.fill(gvr)
	for round := range 2 {
		f.update(f.crd(0, oldGoneType, newGoneType), f.crd(0, newGoneType))
		f.processed(2 + 2*round)
		f.settle()
		f.nothingLeft(copyKeyGoneType(gvr), "the list of a dropped version")
		if f.begin(gvr).store() {
			t.Error("RED: a list of a dropped version was stored")
		}

		f.update(f.crd(0, newGoneType), f.crd(0, oldGoneType, newGoneType))
		f.processed(3 + 2*round)
		f.rw.EnsureResourceType(gvr)
		key := f.fill(gvr)
		if e, ok := f.store.GetNoTouch(key); !ok || !EntryTracked(key, e) {
			t.Fatal("RED: the list of a version that is served again must be stored, and followed")
		}
		f.settle()
		f.total(f.failed)
		f.total(f.copies)
		Deps().OnObjectEvent(gvr, nsGoneType, "x", objExists)
		f.settle()
		if a, b := f.total(f.failed), f.total(f.copies); a != 0 || b != 1 {
			t.Errorf("RED: a change of the list: %d failed tries and %d refreshes, want 0 and 1", a, b)
		}
	}
}

// A fill that read the informer before the version went and ends after it.
func TestGoneType_AFillThatEndsAfterTheRemoval(t *testing.T) {
	gvr := gvrGoneType(0, oldGoneType)
	drop := func(f *fixGoneType) {
		f.update(f.crd(0, oldGoneType, newGoneType), f.crd(0, newGoneType))
		f.processed(2)
	}
	for _, stored := range []bool{false, true} {
		t.Run(fmt.Sprintf("a copy was stored %v", stored), func(t *testing.T) {
			f := setupGoneType(t, 1)
			if stored {
				f.fill(gvr)
			}
			p := f.begin(gvr)
			drop(f)
			f.settle()
			if p.store() {
				p.record()
				t.Error("RED: the fill stored a list of a version that is gone")
			}
			f.settle()
			f.nothingLeft(p.key, "the list")
		})
	}
	t.Run("the version goes while the list is being stored", func(t *testing.T) {
		f := setupGoneType(t, 1)
		p := f.begin(gvr)
		if !p.store() {
			t.Fatal("HARNESS: not stored")
		}
		drop(f) // before the fill has recorded what the list depends on: nobody finds it
		p.record()
		f.settle()
		if got := f.total(f.failed); got != 0 {
			t.Errorf("RED: %d failed tries, want none", got)
		}
		f.nothingLeft(p.key, "the list")
	})
	t.Run("the list has left before the fill records", func(t *testing.T) {
		f := setupGoneType(t, 1)
		f.fill(gvr) // the removal finds the list by this fill's record
		p := f.begin(gvr)
		if !p.store() {
			t.Fatal("HARNESS: not stored")
		}
		drop(f)
		f.settle()
		if f.store.Has(p.key) {
			t.Fatal("HARNESS: the list has not left")
		}
		p.record()
		f.settle()
		f.nothingLeft(p.key, "the list")
	})
	t.Run("the version is back when the fill ends", func(t *testing.T) {
		f := setupGoneType(t, 1)
		p := f.begin(gvr)
		drop(f)
		f.update(f.crd(0, newGoneType), f.crd(0, oldGoneType, newGoneType))
		f.processed(3)
		f.rw.EnsureResourceType(gvr)
		if !p.store() {
			t.Fatal("RED: the version is served, and its list was not stored")
		}
		p.record()
		f.settle()
		if f.total(f.copies) == 0 {
			t.Error("RED: the list was read before the version went, and it was not refreshed")
		}
	})
}

// The version is noted as gone before anybody is told: at the moment its sequence has moved
// and nothing is marked yet, a fill already can't store its list.
func TestGoneType_ItIsNotedBeforeAnybodyIsTold(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	f := &fixGoneType{t: t, store: p3CacheEnv(t)} // no watcher: nothing else moves a sequence
	gvr := gvrGoneType(0, oldGoneType)
	asked, stored := 0, false
	hook := func(stage string) {
		if stage == "after_add" {
			asked++
			stored = f.begin(gvr).store() || stored
		}
	}
	depBumpHook.Store(&hook)
	t.Cleanup(func() { depBumpHook.Store(nil) })
	Deps().OnResourceTypeRemoved(gvr)
	if asked != 1 {
		t.Fatalf("HARNESS: the sequence moved %d times, want once", asked)
	}
	if stored {
		t.Error("RED: a list was stored after its version was taken away")
	}
}

// A refresh of the copy runs while the version goes: it fails, and that was the last try.
func TestGoneType_ARefreshUnderWayIsNotRepeated(t *testing.T) {
	f := setupGoneType(t, 1)
	gvr := gvrGoneType(0, oldGoneType)
	key := f.fill(gvr)
	f.settle()
	began, end := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.mu.Lock()
	f.attempt = func() { once.Do(func() { close(began); <-end }) }
	f.silent[gvr] = true
	f.mu.Unlock()
	Deps().OnObjectEvent(gvr, nsGoneType, "x", objExists)
	select {
	case <-began:
	case <-time.After(20 * time.Second):
		t.Fatal("HARNESS: no refresh began")
	}
	f.update(f.crd(0, oldGoneType, newGoneType), f.crd(0, newGoneType))
	f.processed(2)
	close(end)
	f.settle()
	if got := f.total(f.failed); got != 1 {
		t.Errorf("RED: %d failed tries, want only the one that was under way", got)
	}
	f.nothingLeft(key, "the list")
}

// Versions go and come back while their lists are filled, all at the same time. What counts
// is the end: no list of a version that is gone, and one that is served can be stored.
func TestGoneType_FillsBesideRemovals(t *testing.T) {
	const types, rounds = 6, 15
	f := setupGoneType(t, types)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := range types {
		gvr := gvrGoneType(i, oldGoneType)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					f.rw.EnsureResourceType(gvr)
					if p := f.begin(gvr); f.rw.IsRegistered(gvr) && p.store() {
						p.record()
					}
					time.Sleep(100 * time.Microsecond)
				}
			}()
		}
	}
	both, only := make([]*bytesObject, types), make([]*bytesObject, types)
	for i := range types {
		both[i], only[i] = f.crd(i, oldGoneType, newGoneType), f.crd(i, newGoneType)
	}
	for range rounds {
		for i := range types {
			f.update(both[i], only[i])
		}
		for i := range types {
			f.update(only[i], both[i])
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.processed(types + 2*types*rounds)
	for i := range types - 1 { // the last one stays
		f.rw.EnsureResourceType(gvrGoneType(i, oldGoneType)) // it is watched when its version goes
		f.update(both[i], only[i])
	}
	f.processed(types + 2*types*rounds + types - 1)
	close(stop)
	wg.Wait()
	f.settle()
	for i := range types - 1 {
		f.nothingLeft(copyKeyGoneType(gvrGoneType(i, oldGoneType)), fmt.Sprintf("list %d", i))
	}
	f.fill(gvrGoneType(types-1, oldGoneType))
}
