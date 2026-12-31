// watch_signs_test.go: a type whose watch has gone quiet is told apart from a type on
// which nothing changes.
//
// The arms run a real ResourceWatcher over the swap fixture (store_swap_fixture_test.go):
// the test pushes the events of the type's watch itself, and the clock of the watch signs
// moves only when the test moves it. Each arm names the faults that turn it red.
package cache

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	clientcache "k8s.io/client-go/tools/cache"
)

const (
	signOwnKey   = "watch-signs-own"   // an answer made from the arm's type
	signOtherKey = "watch-signs-other" // an answer made from another type
)

var signOtherGVR = schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "others"}

type signFix struct {
	*swapFix
	offset  atomic.Int64
	heard   sync.Map // the objects of the events that were heard
	onHeard atomic.Pointer[func(gvr schema.GroupVersionResource, ev watch.Event)]
	beside  *watchSigns // a watch of another type, on which something always comes
}

func newSignFix(t *testing.T, opts ...swapFixOpt) *signFix {
	t.Helper()
	t.Cleanup(withCleanDepWatch(t))
	f := &signFix{}
	base := time.Now()
	t.Cleanup(SetWatchSignsClockForTest(func() time.Time { return base.Add(time.Duration(f.offset.Load())) }))
	hook := func(gvr schema.GroupVersionResource, ev watch.Event) {
		f.heard.Store(ev.Object, true)
		if h := f.onHeard.Load(); h != nil {
			(*h)(gvr, ev)
		}
	}
	watchSignHeardHookForTest.Store(&hook)
	t.Cleanup(func() { watchSignHeardHookForTest.Store(nil) })
	gvr := swapGVR(t)
	f.swapFix = newSwapFix(t, gvr, []*unstructured.Unstructured{swapObj(gvr, "a", "1", "one")}, opts...)
	// The first watch of every type has to be open before the clock moves. Without that, the
	// watch of a rights type could be opened after the 76 s of an arm, and count from there.
	f.firstWatches(append([]schema.GroupVersionResource{gvr}, RBACResourceTypes...)...)
	f.beside = &watchSigns{gvr: schema.GroupVersionResource{Resource: "beside"}, book: f.rw.signs}
	Deps().Record(context.Background(), signOwnKey, gvr, swapNS, "a")
	Deps().Record(context.Background(), signOtherKey, signOtherGVR, swapNS, "a")
	if !Deps().keyDepsComplete(signOwnKey) || !Deps().keyDepsComplete(signOtherKey) {
		t.Fatal("setup: the two answers have no whole record of what they were made from")
	}
	return f
}

// firstWatches returns once the first watch of each of types is open.
func (f *signFix) firstWatches(types ...schema.GroupVersionResource) {
	f.t.Helper()
	for _, typ := range types {
		f.waitFor("the first watch of "+typ.Resource, func() bool {
			if in := f.rw.liveInstance(typ); in == nil || !in.gi.Informer().HasSynced() {
				return false // its list may still be streamed
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			_, ok := f.taken.Load(f.newest[typ])
			return ok
		})
	}
}

// advance lets d pass while something comes on another type's watch at least once a minute,
// which has to be nothing to the types of the arm.
func (f *signFix) advance(d time.Duration) {
	for d > 0 {
		step := min(d, time.Minute)
		f.silent(step)
		f.besideHeard()
		d -= step
	}
}

func (f *signFix) besideHeard() {
	f.beside.heard(watch.Event{Type: watch.Modified, Object: swapObj(f.beside.gvr, "b", "1", "v")})
}

// silent lets d pass in which nothing comes on any watch. A try of a type that is cut off
// (answer) is over at once; the clock moves between two of them, never within one: else a
// watch that nobody has answered would have been open for d.
func (f *signFix) silent(d time.Duration) {
	f.t.Helper()
	b := f.rw.signs
	f.waitFor("the tries that come to nothing to be over", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		for gvr, s := range b.live {
			if _, cut := f.answer.Load(gvr); cut && s.watch != nil {
				return false
			}
		}
		f.offset.Add(int64(d))
		return true
	})
}

func (f *signFix) signs() *watchSigns { return f.rw.signs.signsOf(f.gvr) }

// push sends one event on the newest watch of the type and waits until it was heard.
func (f *signFix) push(typ watch.EventType, o *unstructured.Unstructured) {
	f.t.Helper()
	f.pushOn(f.gvr, typ, o)
}

func (f *signFix) pushOn(gvr schema.GroupVersionResource, typ watch.EventType, o *unstructured.Unstructured) {
	f.t.Helper()
	f.advance(1)
	var w *watch.FakeWatcher
	f.waitFor("a watch of the type", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		w = f.newest[gvr]
		return w != nil
	})
	w.Action(typ, o)
	f.waitFor("the event to be heard", func() bool { _, ok := f.heard.Load(o); return ok })
}

func signBookmark(gvr schema.GroupVersionResource, rv string, endsFirstList bool) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.GroupVersion().String(), "kind": "Panel",
		"metadata": map[string]any{"resourceVersion": rv},
	}}
	if endsFirstList {
		o.SetAnnotations(map[string]string{metav1.InitialEventsAnnotationKey: "true"})
	}
	return o
}

func (f *signFix) sign(rv string) {
	f.t.Helper()
	f.push(watch.Bookmark, signBookmark(f.gvr, rv, false))
}

func (f *signFix) change(rv, v string) {
	f.t.Helper()
	f.push(watch.Modified, swapObj(f.gvr, "a", rv, v))
}

func (f *signFix) storeHas(rv string) {
	f.t.Helper()
	f.waitFor("the store to hold version "+rv, func() bool {
		o, ok := f.storeObj(swapKey("a"))
		return ok && rvOf(o) == rv
	})
}

func (f *signFix) storeAt(rv string) {
	f.t.Helper()
	f.waitFor("the store to reach position "+rv, func() bool {
		return f.live().gi.Informer().GetIndexer().LastStoreSyncResourceVersion() == rv
	})
}

// signOld is what a request that begins now is told.
func signOld(key string) bool { return MayBeOld(key, WatchSignTurn()) }

func (f *signFix) want(what string, own, other bool) {
	f.t.Helper()
	if got := signOld(signOwnKey); got != own {
		f.t.Fatalf("%s: the answer made from the type may be old = %v, want %v", what, got, own)
	}
	if got := signOld(signOtherKey); got != other {
		f.t.Fatalf("%s: the answer made from another type may be old = %v, want %v", what, got, other)
	}
}

// stays asks often.
func (f *signFix) stays(what string) {
	f.t.Helper()
	for i := 0; i < 100; i++ {
		if !signOld(signOwnKey) {
			f.t.Fatalf("%s: the answer is said to be current", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (f *signFix) ends(what string) {
	f.t.Helper()
	f.waitFor(what, func() bool { return !signOld(signOwnKey) })
}

// goQuiet hears one periodic sign and then nothing for too long.
func (f *signFix) goQuiet() {
	f.t.Helper()
	f.sign("5000")
	f.storeAt("5000")
	f.advance(76 * time.Second)
	f.want("after 76 s without a sign", true, false)
}

// 1. Faults: another limit; the time of the last event not kept.
func TestWatchSigns_1_SeventyFourSecondsAreNotEnough(t *testing.T) {
	f := newSignFix(t)
	f.sign("5000")
	f.want("right after a sign", false, false)
	f.advance(74 * time.Second)
	f.want("after 74 s", false, false)
	f.advance(2 * time.Second)
	f.want("after 76 s", true, false)
}

// 1b. Any event is a sign that the watch is alive. Fault: only bookmarks count.
func TestWatchSigns_1b_AnEventKeepsItAwake(t *testing.T) {
	f := newSignFix(t)
	f.sign("5000")
	for i := 0; i < 5; i++ {
		f.advance(60 * time.Second)
		f.change(strconv.Itoa(5001+i), "v")
		f.want("a change every 60 s", false, false)
	}
}

// 2. Faults: every type counts for every answer; the rights types count for nobody
// more than another type; an answer without a whole record counts as not affected.
func TestWatchSigns_2_OnlyAnswersThatUseTheType(t *testing.T) {
	t.Run("the type", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		if !signOld("watch-signs-no-record") {
			t.Fatal("an answer without a record of what it was made from is said to be current")
		}
		MarkKeyUntrackedForTest(signOtherKey)
		if !signOld(signOtherKey) {
			t.Fatal("an answer with an incomplete record is said to be current")
		}
	})
	for _, gvr := range RBACResourceTypes {
		t.Run(gvr.Resource, func(t *testing.T) {
			f := newSignFix(t)
			s := f.rw.signs.signsOf(gvr)
			if s == nil {
				t.Fatalf("setup: %s is not listened to", gvr.Resource)
			}
			s.heard(watch.Event{Type: watch.Bookmark, Object: signBookmark(gvr, "5000", false)})
			f.want("while the rights are heard", false, false)
			f.advance(76 * time.Second)
			f.want("when the rights are quiet", true, true)
		})
	}
}

// 2b. The same for an answer made for one request: what it read is in its context.
// Faults: the resolve's own reads are not asked; an answer without a record is current.
func TestWatchSigns_2b_AComputedAnswer(t *testing.T) {
	f := newSignFix(t)
	of := func(key string, gvr schema.GroupVersionResource) context.Context {
		return WithL1KeyContextFromEpoch(context.Background(), key, DepGenEpochNow(), DepKey{GVR: gvr, Namespace: swapNS, Name: "a"})
	}
	own, other := of("watch-signs-c1", f.gvr), of("watch-signs-c2", signOtherGVR)
	if ResolvedMayBeOld(own, WatchSignTurn()) || ResolvedMayBeOld(context.Background(), WatchSignTurn()) {
		t.Fatal("nothing is quiet and a computed answer may be old")
	}
	f.goQuiet()
	if !ResolvedMayBeOld(own, WatchSignTurn()) {
		t.Error("a resolve that read the quiet type is said to be current")
	}
	if ResolvedMayBeOld(other, WatchSignTurn()) {
		t.Error("a resolve that did not read the quiet type may be old")
	}
	if !ResolvedMayBeOld(context.Background(), WatchSignTurn()) {
		t.Error("an answer without a record of its reads is said to be current")
	}
}

// 3. Fault: any event ends it.
func TestWatchSigns_3_AMissedChangeDoesNotEndIt(t *testing.T) {
	t.Run("read during the silence", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		f.change("5001", "two")
		f.storeHas("5001")
		f.stays("the first missed change is in, the others may not be")
		f.sign("5002")
		f.ends("the first periodic sign to end it")
	})
	// Fault: a silence nobody read about is forgotten.
	t.Run("not read about before", func(t *testing.T) {
		f := newSignFix(t)
		f.sign("5000")
		f.advance(76 * time.Second)
		f.change("5001", "two")
		f.storeHas("5001")
		f.stays("the first missed change is in, the others may not be")
		f.sign("5002")
		f.ends("the first periodic sign to end it")
	})
}

// 3b. Quiet again before the first silence has ended: the sign of the first one is no
// longer the one to wait for.
func TestWatchSigns_3b_QuietAgainBeforeTheEnd(t *testing.T) {
	t.Run("nothing comes", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		f.sign("5001")
		f.storeAt("5001")
		f.advance(76 * time.Second) // nobody has read since that sign
		f.stays("quiet again")
		f.sign("5002")
		f.ends("the sign after the second silence to end it")
	})
	// Fault: the old sign still counts. Its mark is held by the worker until the second
	// silence has begun.
	t.Run("a missed change comes", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		taken, release := make(chan struct{}), make(chan struct{})
		var once, first sync.Once
		let := func() { once.Do(func() { close(release) }) }
		restore := SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, name string) {
			if gvr == f.gvr && name == "a" {
				first.Do(func() { close(taken) })
				<-release
			}
		})
		t.Cleanup(func() { let(); restore() })
		f.change("5001", "two")
		<-taken
		f.sign("5002")
		f.waitFor("the mark to be queued", func() bool { return DepWatchStatsSnapshot().DeleteQueueDepth == 1 })
		f.advance(76 * time.Second) // nobody has read since that sign
		f.change("5003", "three")
		f.storeHas("5003")
		let()
		w := depWatchSingleton()
		f.waitFor("the worker to be through with all of it", func() bool {
			w.maskMu.Lock()
			defer w.maskMu.Unlock()
			return DepWatchStatsSnapshot().DeleteQueueDepth == 0 && len(w.queued[f.gvr])+len(w.processing)+len(w.waiting) == 0
		})
		f.stays("the first change of the second silence is in, the others may not be")
		f.sign("5004")
		f.ends("the sign after the second silence to end it")
	})
}

// 4. It ends when the sign is in the store and everything before it has been acted on.
// Faults: ends when the sign is received; ends when the store has it.
func TestWatchSigns_4_EndsWhenWhatWasMissedIsIn(t *testing.T) {
	t.Run("the store is held", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		release := make(chan struct{})
		var once sync.Once
		let := func() { once.Do(func() { close(release) }) }
		hook := func(gvr schema.GroupVersionResource, ev watch.Event) {
			if gvr == f.gvr && ev.Type == watch.Bookmark {
				<-release
			}
		}
		f.onHeard.Store(&hook)
		t.Cleanup(let)
		f.sign("5002")
		f.stays("the sign is received and not in the store")
		let()
		f.ends("the sign to be in the store")
	})
	t.Run("the worker is held", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		release, taken := make(chan struct{}), make(chan struct{})
		var once, first sync.Once
		let := func() { once.Do(func() { close(release) }) }
		restore := SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, name string) {
			if gvr == f.gvr && name == "a" {
				first.Do(func() { close(taken) })
				<-release
			}
		})
		t.Cleanup(func() { let(); restore() })
		before := DepGenEpochNow()
		f.change("5001", "two")
		select {
		case <-taken:
		case <-time.After(30 * time.Second):
			t.Fatal("the worker never took the change")
		}
		f.sign("5002")
		f.storeAt("5002")
		f.stays("the store has the sign, the marks of the change are not set")
		if Deps().keyDepsMovedSince(signOwnKey, before) {
			t.Fatal("setup: the marks of the change are set while the worker is held")
		}
		let()
		f.ends("the worker to be through")
		if !Deps().keyDepsMovedSince(signOwnKey, before) {
			t.Fatal("it ended before the marks of the missed change were set")
		}
	})
	// Fault: only the dep handler counts.
	t.Run("another listener is held", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		release := make(chan struct{})
		var once sync.Once
		let := func() { once.Do(func() { close(release) }) }
		f.rec.setBlock(func(e swapEvent) {
			if e.rv == "5001" {
				<-release
			}
		})
		t.Cleanup(let)
		f.change("5001", "two")
		f.sign("5002")
		f.storeAt("5002")
		f.stays("one listener has not been told of the change")
		let()
		f.ends("every listener to be told")
	})
	// Fault: an answer read before the end and written after it is said to be current.
	t.Run("a request that began before the end", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		turn := WatchSignTurn()
		f.sign("5002")
		f.ends("the sign to end it")
		if !MayBeOld(signOwnKey, turn) {
			t.Error("an answer read during the silence and written after it is said to be current")
		}
		if MayBeOld(signOtherKey, turn) {
			t.Error("an answer that does not use the type may be old")
		}
	})
}

// 4b. An event the worker had to put back is still an event from before the sign.
// Faults: a retry counts as a new event; the mark does not wait.
func TestWatchSigns_4b_AChangePutBackForAnotherTry(t *testing.T) {
	t.Setenv(envRefresherBaseDelayMS, "2000")
	f := newSignFix(t)
	f.goQuiet()
	broken := func(on bool) {
		f.rw.mu.Lock()
		setMember(&f.rw.watchBroken, f.gvr, on)
		f.rw.mu.Unlock()
	}
	broken(true) // the worker cannot ask the store: it puts the event back
	before := DepGenEpochNow()
	w := depWatchSingleton()
	unknown := w.counters.probeUnknown.Load()
	f.change("5001", "two")
	f.waitFor("the event to be put back", func() bool { return w.counters.probeUnknown.Load() > unknown })
	f.sign("5002")
	f.storeAt("5002")
	f.waitFor("the mark to reach the worker", func() bool {
		if !signOld(signOwnKey) {
			t.Fatal("it ended while a change from before the sign waits for another try")
		}
		w.maskMu.Lock()
		defer w.maskMu.Unlock()
		return len(w.waiting[f.gvr]) == 1
	})
	f.stays("a change from before the sign waits for another try")
	unknown = w.counters.probeUnknown.Load()
	f.waitFor("the event to be put back once more", func() bool { return w.counters.probeUnknown.Load() > unknown })
	f.stays("the change was put back a second time, after the sign")
	broken(false)
	f.ends("the retried change to be done")
	if !Deps().keyDepsMovedSince(signOwnKey, before) {
		t.Fatal("it ended before the marks of the retried change were set")
	}
}

// 4c. A rights type ends when the published rights hold what came in, and by itself: no
// read has to come at the right moment. Faults: the snapshot is not waited for; nobody
// says that it is published.
func TestWatchSigns_4c_TheRightsSnapshotIsWaitedFor(t *testing.T) {
	f := newSignFix(t)
	if err := f.rw.WaitRBACQuiescentForTest(30 * time.Second); err != nil {
		t.Fatal(err)
	}
	SetWatchQuietForTest(clusterRoleBindingsTypedGVR, true)
	f.want("the rights are quiet", true, true)

	built, release := make(chan struct{}), make(chan struct{})
	var once, first sync.Once
	let := func() { once.Do(func() { close(release) }) }
	SetRBACRebuildExitHookForTest(func() {
		first.Do(func() { close(built) })
		<-release
	})
	t.Cleanup(func() { let(); SetRBACRebuildExitHookForTest(nil) })
	scheduleRBACRebuild(f.rw)
	<-built

	f.pushOn(clusterRoleBindingsTypedGVR, watch.Bookmark, signBookmark(clusterRoleBindingsTypedGVR, "5002", false))
	b := f.rw.signs
	f.waitFor("the marker to come out of every listener", func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.live[clusterRoleBindingsTypedGVR].allTold
	})
	f.stays("the rights snapshot is being built")
	let()
	f.ends("the rights snapshot to be published")
}

// toldSpy counts what a consumer is told.
type toldSpy struct {
	clientcache.ResourceEventHandler
	told *atomic.Int64
}

func (s toldSpy) OnAdd(o any, first bool) {
	s.told.Add(1)
	s.ResourceEventHandler.OnAdd(o, first)
}

func (s toldSpy) OnUpdate(old, o any) {
	s.told.Add(1)
	s.ResourceEventHandler.OnUpdate(old, o)
}

func (s toldSpy) OnDelete(o any) {
	s.told.Add(1)
	s.ResourceEventHandler.OnDelete(o)
}

// 4e. The marker is seen by nobody but the adapters: no consumer, no store, no record of
// what was delivered, no event counted; the store verification finds nothing. For the
// arm's type and for the rights types, whose objects are typed by then.
// Fault: the adapter hands it on.
func TestWatchSigns_4e_TheMarkerReachesNobody(t *testing.T) {
	for _, gvr := range append([]schema.GroupVersionResource{{Resource: "own"}}, RBACResourceTypes...) {
		t.Run(gvr.Resource, func(t *testing.T) {
			f := newSignFix(t)
			if gvr.Group == "" {
				gvr = f.gvr
			}
			if err := f.rw.WaitRBACQuiescentForTest(30 * time.Second); err != nil {
				t.Fatal(err)
			}
			in := f.rw.liveInstance(gvr)
			if gvr == f.gvr {
				f.waitFor("every listener to have the first object", func() bool {
					return !slices.ContainsFunc(in.adaptersSnapshot(), func(a *handlerAdapter) bool {
						_, seen, _ := a.seenObject(swapKey("a"))
						return !seen
					})
				})
			}
			var told atomic.Int64
			for _, a := range in.adaptersSnapshot() {
				a.inner = toldSpy{a.inner, &told} // nothing is on its way to them
			}
			submitted := DepWatchStatsSnapshot().EventsSubmitted
			sign := func(rv string) { f.pushOn(gvr, watch.Bookmark, signBookmark(gvr, rv, false)) }
			sign("5000")
			for _, rv := range []string{"5001", "5002"} {
				f.advance(76 * time.Second)
				if !signOld(signOwnKey) {
					t.Fatal("setup: the type is not quiet")
				}
				sign(rv)
				f.ends("the sign to end it")
			}

			if n := told.Load(); n != 0 {
				t.Errorf("the consumers were told %d times, want never", n)
			}
			if n := DepWatchStatsSnapshot().EventsSubmitted - submitted; n != 0 {
				t.Errorf("%d events submitted, want none", n)
			}
			idx := in.gi.Informer().GetIndexer()
			if slices.Contains(idx.ListKeys(), watchMarkerName) {
				t.Error("it is in the store")
			}
			if pos := idx.LastStoreSyncResourceVersion(); pos != "5002" {
				t.Errorf("the store's position is %s, want that of the sign, 5002", pos)
			}
			for _, a := range in.adaptersSnapshot() {
				if _, seen, _ := a.seenObject(watchMarkerName); seen {
					t.Errorf("listener %s has a record of it", a.name)
				}
				if a.acted != nil {
					if _, acted := a.acted.get(watchMarkerName); acted {
						t.Errorf("listener %s is recorded as having acted on it", a.name)
					}
				}
			}
			// The delivery record keeps one line for all of them, under a key that no
			// comparison asks for.
			f.waitFor("the delivery record to see the last one", func() bool {
				_, waiting := in.dl.receivedFor(watchMarkerName)
				d, ok := in.dl.deleteFor(watchMarkerName)
				return !waiting && ok && d.rv == "5002"
			})
			upstream := map[string]objIdentity{}
			for _, o := range idx.List() {
				if k, id, ok := identityOf(o); ok {
					upstream[k] = id
				}
			}
			if n := compareStore(idx, in.dl, upstream, "5002", in.dl.mark()).total(); n != 0 {
				t.Errorf("the store verification reports %d differences, want none", n)
			}
		})
	}
}

// 4f. A change that comes while its object is being processed is queued again behind the
// mark that comes after it. Fault: only changes put back for another try are waited for.
func TestWatchSigns_4f_AChangeDuringTheOneBefore(t *testing.T) {
	f := newSignFix(t)
	f.goQuiet()
	taken, next, over := make(chan struct{}, 8), make(chan struct{}), make(chan struct{})
	restore := SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, name string) {
		if gvr == f.gvr && name == "a" {
			taken <- struct{}{}
			select {
			case <-next:
			case <-over:
			}
		}
	})
	t.Cleanup(func() { close(over); restore() })
	w := depWatchSingleton()
	locked := func(ok func() bool) func() bool {
		return func() bool {
			w.maskMu.Lock()
			defer w.maskMu.Unlock()
			return ok()
		}
	}
	f.change("5001", "two")
	<-taken
	f.change("5002", "three")
	f.waitFor("the second change to be queued", locked(func() bool { return len(w.queued[f.gvr]) == 1 }))
	f.sign("5003")
	f.waitFor("the mark to be queued", func() bool { return DepWatchStatsSnapshot().DeleteQueueDepth == 1 })
	next <- struct{}{}
	<-taken // the second change, so the mark has come out before it
	f.stays("the worker is at a change from before the sign")
	next <- struct{}{}
	f.ends("the second change to be done")
}

// 5. A type that never sent a periodic sign is not quiet while its watch is open.
// Faults: the bookmark that ends the first list counts as periodic; every type counts as
// sending signs.
func TestWatchSigns_5_ATypeWithoutPeriodicSigns(t *testing.T) {
	f := newSignFix(t)
	f.advance(10 * time.Minute)
	f.want("nothing was ever heard", false, false)
	f.push(watch.Bookmark, signBookmark(f.gvr, "5000", true))
	f.advance(10 * time.Minute)
	f.want("only the end of the first list was heard", false, false)
	f.change("5001", "two")
	f.advance(10 * time.Minute)
	f.want("only changes were heard", false, false)
}

// 6. Faults: nothing at the end; one per pulse; a short silence is not told.
func TestWatchSigns_6_AnOpenPageIsToldOnceAtEachSide(t *testing.T) {
	keys := map[string]struct{}{signOwnKey: {}, signOtherKey: {}}
	due := func(t *testing.T, n *WatchSignNotes, what string, want ...string) {
		t.Helper()
		if got := n.Due(); !slices.Equal(got, want) {
			t.Fatalf("%s: the page is told to read %v, want %v", what, got, want)
		}
	}
	t.Run("start and end", func(t *testing.T) {
		f := newSignFix(t)
		n := NewWatchSignNotes(keys, map[string]struct{}{})
		f.sign("5000")
		due(t, n, "all is well")
		f.advance(76 * time.Second)
		due(t, n, "the first pulse of the silence", signOwnKey)
		due(t, n, "the second pulse")
		due(t, n, "the third pulse")
		f.sign("5002")
		f.ends("the sign to end it")
		due(t, n, "the first pulse after it", signOwnKey)
		due(t, n, "the second pulse after it")
	})
	t.Run("between two pulses", func(t *testing.T) {
		f := newSignFix(t)
		n := NewWatchSignNotes(keys, map[string]struct{}{})
		f.goQuiet()
		f.sign("5002")
		f.ends("the sign to end it")
		due(t, n, "the pulse after a short silence", signOwnKey)
		due(t, n, "the next pulse")
	})
	t.Run("connected during it", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		n := NewWatchSignNotes(keys, map[string]struct{}{})
		f.sign("5002")
		f.ends("the sign to end it")
		due(t, n, "the first pulse of the page", signOwnKey)
		due(t, n, "the next pulse")
	})
	// Fault: what the page has read is not asked.
	t.Run("connected during it, the page has read that the answer may be old", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		n := NewWatchSignNotes(keys, map[string]struct{}{signOwnKey: {}})
		due(t, n, "the page knows it")
		f.sign("5002")
		f.ends("the sign to end it")
		due(t, n, "the first pulse after it", signOwnKey)
		due(t, n, "the next pulse")
	})
	t.Run("connected after it, the page has read that the answer may be old", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		f.sign("5002")
		f.ends("the sign to end it")
		n := NewWatchSignNotes(keys, map[string]struct{}{signOwnKey: {}})
		due(t, n, "the start of the stream", signOwnKey)
		due(t, n, "the next pulse")
	})
}

// 6b. The stream knows the moment at which one of its answers turns old, and a sign moves
// it. Faults: the moment is not kept; the moment is that of the last pulse.
func TestWatchSigns_6b_TheMomentIsKnown(t *testing.T) {
	const turns = watchQuietLimit + 1 // the first moment that is later than the limit
	f := newSignFix(t)
	n := NewWatchSignNotes(map[string]struct{}{signOwnKey: {}}, map[string]struct{}{})
	look := func(what string, wait time.Duration, want ...string) {
		t.Helper()
		if got := n.Due(); !slices.Equal(got, want) {
			t.Fatalf("%s: the page is told to read %v, want %v", what, got, want)
		}
		if got := n.Wait(); wait > 0 && got != wait {
			t.Fatalf("%s: the next moment is %v away, want %v", what, got, wait)
		}
	}
	look("no type has sent a periodic sign, and their watches could be over by then", turns)
	f.advance(76 * time.Second) // their watches are open: no such moment is left
	f.sign("5000")
	look("right after a sign", turns)
	f.advance(60 * time.Second)
	f.sign("5001")
	f.advance(turns - 60*time.Second - 1) // the moment that was known before that sign
	look("a sign came before the moment", 60*time.Second+1)
	f.advance(60 * time.Second)
	look("just before the moment", 1)
	f.advance(1)
	look("the moment", 0, signOwnKey)

	// The sign that comes at that moment is the first one after the silence.
	f.sign("5002")
	f.ends("the sign to end it")
	look("it is over", 0, signOwnKey)
	f.sign("5003")
	f.advance(turns - 1)
	f.sign("5004") // one more than the limit: too late by the least there is
	f.ends("the sign to end it")
	look("a sign as late as can be", 0, signOwnKey)
	f.sign("5005")
	f.advance(turns - 2)
	f.sign("5006") // just in time
	f.want("a sign just in time", false, false)
	look("a sign just in time", 0)
}

// 8. Faults: the type is marked as one that cannot be served; the end asks the API
// server for a list.
func TestWatchSigns_8_NothingIsRefusedAndNothingIsAsked(t *testing.T) {
	f := newSignFix(t)
	// The requests for the arm's own type: those for the others may still be on their way.
	asked := func() (reqs []string) {
		for _, a := range f.fake.Actions() {
			if a.GetResource() == f.gvr {
				reqs = append(reqs, a.GetVerb())
			}
		}
		return reqs
	}
	f.sign("5000") // its watch is open, which is its last request
	before := asked()
	f.advance(76 * time.Second)
	f.want("quiet", true, false)
	if !f.rw.IsServable(f.gvr) {
		t.Error("the type is no longer served from the store")
	}
	f.rw.mu.RLock()
	_, broken := f.rw.watchBroken[f.gvr]
	f.rw.mu.RUnlock()
	if broken || DepEventsDegraded() {
		t.Errorf("watch marked broken = %v, events marked degraded = %v; want neither", broken, DepEventsDegraded())
	}
	f.change("5001", "two")
	f.sign("5002")
	f.ends("the sign to end it")
	if got := asked(); !slices.Equal(got, before) {
		t.Errorf("the requests for the type are %v, want no more than before the silence, %v", got, before)
	}
}

// 9. Fault: the state outlives the type.
func TestWatchSigns_9_ATypeRemovedAndAddedAgain(t *testing.T) {
	f := newSignFix(t)
	f.goQuiet()
	was := f.signs()
	f.mu.Lock()
	delete(f.newest, f.gvr)
	f.mu.Unlock()
	f.rw.RemoveResourceType(f.gvr)
	if s := f.signs(); s != nil {
		t.Fatal("the signs of a removed type are still there")
	}
	if v := f.rw.signs.watchSignsAt(); len(v.quiet.gvrs) != 0 {
		t.Fatalf("a removed type is still quiet: %v", v.quiet.gvrs)
	}
	f.rw.EnsureResourceType(f.gvr)
	f.waitFor("the type to be served again", func() bool { return f.rw.IsServable(f.gvr) })
	f.firstWatches(f.gvr)
	if s := f.signs(); s == nil || s == was || s.periodic.Load() || s.quiet.Load() {
		t.Fatal("the type starts again with the old signs")
	}
	f.advance(10 * time.Minute)
	if v := f.rw.signs.watchSignsAt(); len(v.quiet.gvrs) != 0 {
		t.Fatalf("a type added again is quiet before its first periodic sign: %v", v.quiet.gvrs)
	}
}

// 9b. A second copy takes over that the type is quiet, and ends it by its own sign.
// Fault: the new copy starts as heard.
func TestWatchSigns_9b_ASecondCopy(t *testing.T) {
	f := newSignFix(t)
	f.goQuiet()
	release := f.holdList(f.listCount() + 1)
	f.request(reasonSchema)
	f.stays("a second copy is being built")
	release()
	f.awaitSwaps(1)
	f.waitFor("the new copy's watch", func() bool { return f.watcherCount() >= 2 })
	f.stays("the new copy has not sent a sign")
	f.sign("6000")
	f.ends("the new copy's sign to end it")
	f.advance(76 * time.Second)
	f.want("the new copy went quiet", true, false)
}

// 9c. A second copy that is already the live one is still being told what the first one
// missed when its sign comes: that sign ends nothing, its next one does.
// Fault: its sign counts from the moment it is live.
func TestWatchSigns_9c_ASecondCopyIsToldWhatWasMissed(t *testing.T) {
	f := newSignFix(t)
	f.goQuiet()
	f.clusterSet(swapObj(f.gvr, "a", "5001", "two")) // missed by the first copy
	reached, release := make(chan struct{}), make(chan struct{})
	var once, first sync.Once
	let := func() { once.Do(func() { close(release) }) }
	setSwapStepHook(t, func(c *storeInstance, step string) {
		if c.gvr == f.gvr && step == "after_m" {
			first.Do(func() { close(reached) })
			<-release
		}
	})
	t.Cleanup(let)
	before := DepGenEpochNow()
	f.request(reasonSchema)
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("setup: the second copy never became the live one")
	}
	f.waitFor("the new copy's watch", func() bool { return f.watcherCount() >= 2 })
	f.sign("6000")
	f.storeAt("6000")
	f.stays("the new copy has its sign and has not told what was missed")
	let()
	f.awaitSwaps(1)
	f.stays("that sign came too early")
	f.sign("6001")
	f.ends("the new copy's next sign to end it")
	if !Deps().keyDepsMovedSince(signOwnKey, before) {
		t.Fatal("it ended before the marks of the missed change were set")
	}
}

// reopen has the API server end the type's watch, and waits until the informer has a new one.
func (f *signFix) reopen(end func(w *watch.FakeWatcher)) {
	f.t.Helper()
	f.advance(1)
	now, had := watchSignsNow(), f.watcherCount()
	end(f.watcher(had - 1))
	f.waitFor("a new watch", func() bool { return f.watcherCount() > had })
	f.waitFor("the new watch to be open", func() bool {
		s := f.signs()
		s.book.mu.Lock()
		defer s.book.mu.Unlock()
		return s.watch != nil && s.watch.openedAt == now
	})
}

// 11. A watch the API server has opened counts while it is open: its first bookmark comes only
// a minute later. It ends no silence: what was missed is still to come.
// Fault: an opened watch does not count.
func TestWatchSigns_11_AnOpenedWatchCountsWhileItIsOpen(t *testing.T) {
	for what, end := range map[string]func(w *watch.FakeWatcher){
		"the connection was cut": (*watch.FakeWatcher).Stop,
		"the list is fetched anew": func(w *watch.FakeWatcher) {
			w.Action(watch.Error, &metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired})
		},
	} {
		t.Run(what, func(t *testing.T) {
			f := newSignFix(t)
			f.sign("5000")
			f.advance(55 * time.Second)
			f.reopen(end)
			f.advance(60 * time.Second)
			f.want("60 s after the new watch", false, false)
			f.advance(16 * time.Second)
			f.want("76 s after the new watch", true, false)
		})
	}
	t.Run("during a silence", func(t *testing.T) {
		f := newSignFix(t)
		f.goQuiet()
		f.reopen((*watch.FakeWatcher).Stop)
		f.stays("a new watch, and what was missed is still to come")
		f.change("5001", "two")
		f.storeHas("5001")
		f.stays("the first missed change is in, the others may not be")
		f.sign("5002")
		f.ends("the first periodic sign of the new watch to end it")
	})
	t.Run("during a silence nobody has read about", func(t *testing.T) {
		f := newSignFix(t)
		f.sign("5000")
		f.advance(76 * time.Second)
		f.reopen((*watch.FakeWatcher).Stop)
		f.stays("a new watch, and what was missed is still to come")
		f.sign("5002")
		f.ends("the first periodic sign of the new watch to end it")
	})
}

// 13. What an operator sees: a log line at each side, few when many types go at once, and
// the types that are quiet now. Faults: a line for every type; no line at the end; the types
// are not there.
func TestWatchSigns_13_SeenFromOutside(t *testing.T) {
	lines := func(out, msg string) (found []string) {
		for _, l := range strings.Split(out, "\n") {
			if strings.Contains(l, "msg="+msg+" ") {
				found = append(found, l)
			}
		}
		return found
	}
	want := func(t *testing.T, out, msg string, parts ...string) {
		t.Helper()
		got := lines(out, msg)
		if len(got) != len(parts) {
			t.Fatalf("%d lines %s, want %d:\n%s", len(got), msg, len(parts), strings.Join(got, "\n"))
		}
		for i, p := range parts {
			if !strings.Contains(got[i], p) {
				t.Errorf("line %d is %q, want %q in it", i, got[i], p)
			}
		}
	}
	newBook := func(t *testing.T, n int) (b *watchSignBook, types []*watchSigns, advance func(time.Duration)) {
		base, offset := time.Now(), new(atomic.Int64)
		t.Cleanup(SetWatchSignsClockForTest(func() time.Time { return base.Add(time.Duration(offset.Load())) }))
		b = newWatchSignBook()
		prev := liveWatchSigns.Swap(b)
		t.Cleanup(func() { liveWatchSigns.Store(prev) })
		for i := range n {
			gvr := schema.GroupVersionResource{Group: "seen.krateo.io", Version: "v1", Resource: "r" + strconv.Itoa(i)}
			s := &watchSigns{gvr: gvr, book: b}
			b.live[gvr] = s
			types = append(types, s)
		}
		return b, types, func(d time.Duration) { offset.Add(int64(d)) }
	}
	sign := func(s *watchSigns) {
		s.heard(watch.Event{Type: watch.Bookmark, Object: signBookmark(s.gvr, "1", false)})
	}

	t.Run("one type", func(t *testing.T) {
		_, types, advance := newBook(t, 2)
		name := types[0].gvr.String()
		if q := QuietWatches(); len(q) != 0 {
			t.Fatalf("quiet before anything was heard: %v", q)
		}
		out := captureSlog(t, func() {
			sign(types[0])
			advance(80 * time.Second)
			if q := QuietWatches(); len(q) != 1 || q[name] != 80 {
				t.Errorf("quiet: %v, want %s since 80 s", q, name)
			}
			advance(time.Second)
			if q := QuietWatches(); q[name] != 81 {
				t.Errorf("quiet: %v, want %s since 81 s", q, name)
			}
			sign(types[0])
			SetWatchQuietForTest(types[0].gvr, false)
			if q := QuietWatches(); len(q) != 0 {
				t.Errorf("quiet after the end: %v", q)
			}
		})
		want(t, out, "cache.watch.quiet", "types=1 quiet_now=1 gvr=\""+name+"\"")
		want(t, out, "cache.watch.heard_again", "types=1 quiet_now=0 gvr=\""+name+"\"")
	})
	t.Run("400 types, their last signs spread over a minute", func(t *testing.T) {
		b, types, advance := newBook(t, 400)
		out := captureSlog(t, func() {
			for _, s := range types {
				sign(s)
				advance(150 * time.Millisecond)
			}
			for range 700 {
				b.watchSignsAt()
				advance(150 * time.Millisecond)
			}
			if q := QuietWatches(); len(q) != 400 {
				t.Errorf("%d types are quiet, want 400", len(q))
			}
			for _, s := range types {
				sign(s)
				SetWatchQuietForTest(s.gvr, false)
				advance(100 * time.Millisecond)
			}
			for range 36 { // up to 75 s after the first of them, so none turns quiet again
				b.watchSignsAt()
				advance(time.Second)
			}
		})
		want(t, out, "cache.watch.quiet", "types=1 quiet_now=1 ", "types=399 quiet_now=400")
		want(t, out, "cache.watch.heard_again", "types=1 quiet_now=399 ", "types=399 quiet_now=0")
	})
}

// 12. A listener the informer refuses is not waited for.
func TestWatchSigns_12_ARefusedListener(t *testing.T) {
	f := newSignFix(t)
	gi := f.live().gi
	f.rw.RemoveResourceType(f.gvr)
	f.waitFor("the informer to stop", gi.Informer().IsStopped)
	in := newStoreInstance(f.gvr, gi, shapeStandaloneDynamic, make(chan struct{}))
	a := &adaptingAttacher{in: in, inf: gi.Informer(), record: func(string) *actedRecord { return nil }}
	if _, err := a.AddEventHandler(f.rec.handler()); err == nil {
		t.Fatal("setup: a stopped informer took a listener")
	}
	if n := len(in.adaptersSnapshot()); n != 0 {
		t.Fatalf("%d listeners to wait for, want none", n)
	}
}

// 10. The cost of one question.
func BenchmarkMayBeOld(b *testing.B) {
	for _, c := range []struct {
		name  string
		quiet bool
	}{{"well", false}, {"one_type_quiet", true}} {
		b.Run(c.name, func(b *testing.B) {
			book := newWatchSignBook()
			prev := liveWatchSigns.Swap(book)
			defer liveWatchSigns.Store(prev)
			Deps().Record(context.Background(), signOtherKey, signOtherGVR, swapNS, "a")
			defer resetDepsForTest()
			for i := 0; i < 200; i++ {
				gvr := schema.GroupVersionResource{Group: "bench.krateo.io", Version: "v1", Resource: "r" + strconv.Itoa(i)}
				s := &watchSigns{gvr: gvr, book: book}
				book.live[gvr] = s
				s.heard(watch.Event{Type: watch.Bookmark, Object: signBookmark(gvr, "1", false)})
			}
			if c.quiet {
				SetWatchQuietForTest(schema.GroupVersionResource{Group: "bench.krateo.io", Version: "v1", Resource: "r0"}, true)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if MayBeOld(signOtherKey, WatchSignTurn()) {
						b.Error("the answer does not use the quiet type")
						return
					}
				}
			})
		})
	}
}

// 10b. After an outage every quiet type sends its mark through one queue: 200 marks, one of
// each type, with 50,000 changes waiting.
func BenchmarkWatchMarks(b *testing.B) {
	w := &depWatch{}
	types := make([]schema.GroupVersionResource, 200)
	for i := range types {
		types[i] = schema.GroupVersionResource{Group: "bench.krateo.io", Version: "v1", Resource: "r" + strconv.Itoa(i)}
		for n := 0; n < 250; n++ {
			w.markQueued(depEventKey{gvr: types[i], namespace: swapNS, name: strconv.Itoa(n)})
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, gvr := range types {
			w.handleWatchMark(depEventKey{gvr: gvr, mark: &watchMark{}})
		}
		clear(w.waiting)
	}
}
