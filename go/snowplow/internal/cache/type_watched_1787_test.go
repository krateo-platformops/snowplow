package cache

// type_watched_1787_test.go — #1787: the event "snowplow now watches this type"
// (type_watched.go). A real watcher and tracker; the refresh hook counts the marks, and
// asks the watcher something under its lock each time: an event raised under rw.mu
// would never get an answer.
//
//	E1  once per registration: every dependency on the type, exact ones too, is
//	    marked once at the end of the first LIST, and none on another type; a
//	    broken watch, a retracted confirmation and their recovery raise nothing; a
//	    teardown and a new registration raise a new event
//	E2  the first LIST ends while the registration's question to discovery is still
//	    open: the event comes with the answer, and nobody asks again
//	E3  the confirmation pass is what makes the type servable
//	E4  a store swap raises no second event; and it raises the first one when its
//	    copy is what makes the type servable
//	E5  no edge yet: a resolve that read the type before the event and is stored
//	    after it is refreshed
//	E6  a panic during the event costs this one event: the process lives, it is
//	    counted with the others, and the next event marks as usual
//	E7  the event ends with its watcher: Stop waits for it
//	E8  a page the panicking event did not reach is found by the reaper's check, also
//	    when it only lists the type and its interest in the list can be narrowed; an
//	    object event still says nothing about such a page there
//	E9  who waits for the registration or for WaitForCacheSync goes on after the event
//	E10 the start (WaitAllInformersSynced) goes on after the event too, but not later than
//	    after a first LIST that never ends
//	E11 the question at the end of the first LIST, asked before the type was there and
//	    answered after a pass had confirmed it, does not undo that (S5); it is counted
//	E12 the same with what the registration itself had read from discovery
//
// Mutations: listed in the package that ran them (#1787).

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type marks1787 struct {
	mu sync.Mutex
	n  map[string]int
}

func countMarks1787(t *testing.T, rw *ResourceWatcher, gvr schema.GroupVersionResource) *marks1787 {
	m := &marks1787{n: map[string]int{}}
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		_ = rw.IsServable(gvr)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.n[k]++
	})
	t.Cleanup(func() { Deps().SetRefreshHook(nil) })
	return m
}

func (m *marks1787) of(k string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.n[k]
}

func (m *marks1787) want(t *testing.T, k string, n int, red string) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); m.of(k) < n; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("RED #1787: %s: %s was marked %d times, want %d", red, k, m.of(k), n)
		}
	}
	time.Sleep(100 * time.Millisecond) // one event too many would have arrived
	if got := m.of(k); got != n {
		t.Fatalf("RED #1787: %s: %s was marked %d times, want %d", red, k, got, n)
	}
}

// typeWatchedMarks1787 is how many dependents type events of this cause have marked.
func typeWatchedMarks1787() (n uint64) {
	for b, c := range Deps().dmAttr.byBucket {
		if b.Cause == dmCauseTypeWatched {
			n += c.Load()
		}
	}
	return n
}

func TestIssue1787_E1_OncePerRegistration(t *testing.T) {
	f := newFix1787(t)
	var gone, unknown bool
	f.disco.serves = func(int) (bool, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if unknown {
			return false, errors.New("discovery is down for the test")
		}
		return !gone, nil
	}
	set := func(g, u bool) { f.mu.Lock(); gone, unknown = g, u; f.mu.Unlock() }
	m := countMarks1787(t, f.rw, f.gvr)
	list, exact, other := t.Name()+"-list", t.Name()+"-exact", t.Name()+"-other"
	Deps().RecordList(context.Background(), list, f.gvr, "ns")
	Deps().Record(context.Background(), exact, f.gvr, "ns", "obj")
	Deps().Record(context.Background(), other, schema.GroupVersionResource{Group: f.gvr.Group, Version: "v1", Resource: "others"}, "ns", "obj")
	t.Cleanup(func() {
		for _, k := range []string{list, exact, other} {
			Deps().RemoveL1Key(k)
		}
	})

	release := f.hold(t, 1)
	f.register(t)
	time.Sleep(100 * time.Millisecond)
	if n := m.of(list) + m.of(exact); n != 0 {
		t.Fatalf("RED #1787: %d mark(s) before the first LIST: the refresh would read the apiserver again", n)
	}
	release()
	m.want(t, list, 1, "the first LIST has arrived")
	m.want(t, exact, 1, "the first LIST has arrived")

	f.rw.FireWatchError(f.gvr)
	if f.rw.IsServable(f.gvr) {
		t.Fatal("PRECONDITION: the watch is broken")
	}
	f.rw.MarkWatchRecovered(f.gvr)
	for _, g := range []bool{true, false} { // discovery omits the type, then lists it again
		set(g, false)
		f.rw.RefreshDiscovery(context.Background())
		if f.rw.IsServable(f.gvr) == g {
			t.Fatalf("PRECONDITION: servable=%v while discovery omits=%v", !g, g)
		}
	}
	set(false, true) // and an unanswered question changes nothing
	f.rw.RefreshDiscovery(context.Background())
	set(false, false)
	m.want(t, list, 1, "a type that recovered was watched all along")

	f.rw.RemoveResourceType(f.gvr)
	f.register(t)
	m.want(t, list, 2, "a new registration is a new event")
	m.want(t, exact, 2, "a new registration is a new event")
	if n := m.of(other); n != 0 {
		t.Errorf("RED #1787: a dependency on another type was marked %d times", n)
	}
}

func TestIssue1787_E2_TheRegistrationsQuestionIsStillOpen(t *testing.T) {
	f := newFix1787(t)
	answer := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(answer) }) }
	t.Cleanup(open)
	f.disco.serves = func(n int) (bool, error) {
		if n == 1 {
			return false, errors.New("the gate in front of the registration gets no answer: it registers")
		}
		<-answer
		return true, nil
	}
	m := countMarks1787(t, f.rw, f.gvr)
	key := t.Name()
	Deps().RecordList(context.Background(), key, f.gvr, "ns")
	t.Cleanup(func() { Deps().RemoveL1Key(key) })
	f.register(t)
	waitFor(t, 10*time.Second, "the first LIST", func() bool { return f.rw.IsSynced(f.gvr) })
	time.Sleep(200 * time.Millisecond) // an event that came too early would have arrived
	if n := m.of(key); n != 0 {
		t.Fatalf("RED #1787: %d event(s) before the type is servable", n)
	}
	open()
	m.want(t, key, 1, "discovery has answered")
	if n := f.disco.asked(); n != 2 {
		t.Errorf("RED #1787: discovery was asked %d times, want 2: the registration's own question was still open", n)
	}
}

func TestIssue1787_E3_AConfirmationPassMakesItServable(t *testing.T) {
	f := newFix1787(t)
	f.disco.serves = func(n int) (bool, error) { return n > 2, nil } // absent at the registration and after the first LIST
	m := countMarks1787(t, f.rw, f.gvr)
	key := t.Name()
	Deps().RecordList(context.Background(), key, f.gvr, "ns")
	t.Cleanup(func() { Deps().RemoveL1Key(key) })
	f.register(t)
	waitFor(t, 10*time.Second, "both questions", func() bool { return f.disco.asked() == 2 })
	time.Sleep(100 * time.Millisecond)
	if n := m.of(key); n != 0 {
		t.Fatalf("RED #1787: %d event(s) before the type is servable", n)
	}
	f.rw.RefreshDiscovery(context.Background())
	m.want(t, key, 1, "the pass confirmed the type")
}

func TestIssue1787_E4_AStoreSwap(t *testing.T) {
	defer withCleanDepWatch(t)() // its object events start the worker, which reads Deps()
	gvr := swapGVR(t)
	f := newSwapFix(t, gvr, objs(gvr, 2))
	m := countMarks1787(t, f.rw, gvr) // the registration's own event is over (newSwapFix)
	key := t.Name()
	Deps().RecordList(context.Background(), key, gvr, "elsewhere") // no object event of the swap reaches it
	t.Cleanup(func() { Deps().RemoveL1Key(key) })
	f.clusterSet(swapObj(gvr, "o01", "2", "v2"))
	f.request(reasonDivergence, swapKey("o01"))
	f.awaitSwaps(1)
	m.want(t, key, 0, "a swap is no new registration")

	// The type was never servable: its watch is broken since before the first event.
	f.rw.mu.Lock()
	delete(f.rw.typeWatched, gvr)
	f.rw.mu.Unlock()
	f.rw.FireWatchError(gvr)
	f.clusterSet(swapObj(gvr, "o01", "3", "v3"))
	f.request(reasonDivergence, swapKey("o01"))
	f.awaitSwaps(2)
	if !f.rw.IsServable(gvr) {
		t.Fatal("PRECONDITION: the new copy's healthy watch makes the type servable")
	}
	m.want(t, key, 1, "the swap made the type servable for the first time")
}

func TestIssue1787_E5_AResolveInFlightWithNoEdgeYet(t *testing.T) {
	defer withCleanDepWatch(t)() // setup375 replaces the tracker: no earlier test's worker may still read it
	CompleteRBACSnapshotForTest(t)
	c, _, _ := setup375(t)
	f := newFix1787(t)
	m := countMarks1787(t, f.rw, f.gvr)
	release := f.hold(t, 1)
	f.register(t)

	key := t.Name()
	ctx := WithL1KeyContext(context.Background(), key) // the resolve begins and reads the type
	gen := c.CaptureGen(key)
	release()
	waitFor(t, 15*time.Second, "RED #1787: an event with no edge yet moves the type's sequence", func() bool {
		return Deps().gvrLastBumpSeq(f.gvr) > 0
	})
	Deps().Record(ctx, key, f.gvr, "ns", "obj") // the read is recorded after it (#1883)
	if !c.putIfGen(ctx, key, body375(`{}`), gen) {
		t.Fatal("PRECONDITION: the store refused the answer")
	}
	m.want(t, key, 1, "the answer was read before the event and stored after it")
}

// Mutation: no recover → the test binary dies. A recover that does not count → RED.
func TestIssue1787_E6_APanicCostsOneEvent(t *testing.T) {
	defer withCleanDepWatch(t)()
	f := newFix1787(t)
	var calls atomic.Int64
	marked := map[string]int{}
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		if calls.Add(1) == 1 {
			panic("simulated fault inside the watched event")
		}
		marked[k]++ // the events of this test run one after the other
	})
	list, exact := t.Name()+"-list", t.Name()+"-exact"
	Deps().RecordList(context.Background(), list, f.gvr, "ns")
	Deps().Record(context.Background(), exact, f.gvr, "ns", "obj")

	before := DepWatchStatsSnapshot().DeleteWorkerPanics
	f.register(t)
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	if n := calls.Load(); n != 1 {
		t.Fatalf("PRECONDITION: the hook was called %d times, want once: the first call panics", n)
	}
	if got := DepWatchStatsSnapshot().DeleteWorkerPanics - before; got != 1 {
		t.Errorf("RED #1787: the panic was counted %d times in delete_worker_panics_total, want once", got)
	}

	f.rw.RemoveResourceType(f.gvr)
	f.register(t)
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	if marked[list] != 1 || marked[exact] != 1 {
		t.Errorf("RED #1787: the event after the panic marked %v, want each of the two once", marked)
	}
	if got := DepWatchStatsSnapshot().DeleteWorkerPanics - before; got != 1 {
		t.Errorf("RED #1787: %d panics are counted, want still one", got)
	}
}

// Both ways an event is run: on the registration's own goroutine at the end of the first
// LIST, and on one of its own when a confirmation makes the type servable.
// Mutation: do not count that second goroutine in goroutineWG → RED.
func TestIssue1787_E7_TheEventEndsWithItsWatcher(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		name := "the first LIST"
		if confirmed {
			name = "a confirmation"
		}
		t.Run(name, func(t *testing.T) {
			defer withCleanDepWatch(t)()
			f := newFix1787(t)
			running, goOn, answer := make(chan struct{}), make(chan struct{}), make(chan struct{})
			release, answered := sync.OnceFunc(func() { close(goOn) }), sync.OnceFunc(func() { close(answer) })
			defer release() // before the watcher is stopped, whatever happens
			defer answered()
			if confirmed {
				// The gate in front of the registration gets no answer, so it registers; the
				// registration's own question gets none either. The third is asked at the end
				// of the first LIST: the goroutine that asks it hands the event to one of its
				// own and ends, so only that one can hold Stop.
				f.disco.serves = func(n int) (bool, error) {
					if n <= 2 {
						return false, errors.New("discovery is down for the test")
					}
					<-answer
					return true, nil
				}
			}
			var ended atomic.Bool
			Deps().SetRefreshHook(func(string, schema.GroupVersionResource) {
				close(running) // one key, one call
				<-goOn
				ended.Store(true)
			})
			Deps().RecordList(context.Background(), t.Name(), f.gvr, "ns")
			f.register(t)
			if confirmed {
				waitFor(t, 10*time.Second, "the first LIST", func() bool { return f.rw.IsSynced(f.gvr) })
				answered()
			}
			select {
			case <-running:
			case <-time.After(15 * time.Second):
				t.Fatal("PRECONDITION: no event")
			}
			stopped := make(chan bool, 1)
			go func() { f.rw.Stop(); stopped <- ended.Load() }()
			select {
			case <-stopped:
				t.Fatal("RED #1787: Stop returned while the event was still running")
			case <-time.After(200 * time.Millisecond):
			}
			release()
			select {
			case after := <-stopped:
				if !after {
					t.Error("RED #1787: Stop returned before the event was over")
				}
			case <-time.After(15 * time.Second):
				t.Fatal("Stop never returned")
			}
		})
	}
}

// eventUnderWay1787 registers a type whose event does not end before release. The caller
// defers release after withCleanDepWatch, whose stop waits for the event.
func eventUnderWay1787(t *testing.T) (f *fix1787, listed <-chan struct{}, release func()) {
	t.Helper()
	f = newFix1787(t)
	running, goOn := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(release) // if this function ends the test itself
	Deps().SetRefreshHook(func(string, schema.GroupVersionResource) {
		close(running) // one key, one call
		<-goOn
	})
	Deps().RecordList(context.Background(), t.Name(), f.gvr, "ns")
	letItList := f.hold(t, 1)
	_, listed = f.rw.EnsureResourceType(f.gvr)
	waitFor(t, 10*time.Second, "discovery to confirm the type", func() bool { return f.rw.ServabilitySnapshotFor(f.gvr).TypeConfirmed })
	letItList()
	select {
	case <-running:
	case <-time.After(15 * time.Second):
		t.Fatal("PRECONDITION: no event")
	}
	return f, listed, release
}

// The pages are filled after the barrier of the start: an event that came then would have
// them computed twice. Mutation: the barrier asks only for the first LIST → RED.
func TestIssue1787_E10_TheStartWaitsForTheEventButNotForever(t *testing.T) {
	barrier := func(f *fix1787) <-chan error {
		done := make(chan error, 1)
		go func() { done <- f.rw.WaitAllInformersSynced(context.Background()) }()
		return done
	}
	t.Run("it waits", func(t *testing.T) {
		defer withCleanDepWatch(t)()
		f, _, release := eventUnderWay1787(t)
		defer release()
		done := barrier(f)
		select {
		case <-done:
			t.Error("RED #1787: the start went on while the event was still running")
		case <-time.After(time.Second):
		}
		release()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("the barrier: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the event is over and the start does not go on")
		}
	})
	t.Run("not forever", func(t *testing.T) {
		defer withCleanDepWatch(t)()
		t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "1")
		t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
		f, _, release := eventUnderWay1787(t)
		defer release()
		log := &lockedLog765{}
		old := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(log, nil)))
		t.Cleanup(func() { slog.SetDefault(old) })
		select {
		case err := <-barrier(f):
			if err != nil {
				t.Errorf("RED #1787: the start failed because of an event that does not end: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("RED #1787: the start waits for an event that does not end")
		}
		named := false
		for l := range strings.Lines(log.String()) {
			named = named || strings.Contains(l, "cache.phase1.sync_wait_good_enough") && strings.Contains(l, f.gvr.String())
		}
		if !named {
			t.Errorf("the start went on without the type and did not name it: %s", log.String())
		}
	})
}

// Whoever waits for a type that discovery knows, by its registration's channel or with
// WaitForCacheSync, goes on after its event, so nothing they do or count falls into it.
// Mutation: run the event of the first LIST on a goroutine of its own → RED.
func TestIssue1787_E9_WhoWaitsForTheTypeGoesOnAfterTheEvent(t *testing.T) {
	defer withCleanDepWatch(t)()
	f, listed, release := eventUnderWay1787(t)
	defer release()
	synced := make(chan error, 1)
	go func() { synced <- f.rw.WaitForCacheSync(context.Background(), 30*time.Second) }()
	select {
	case <-listed:
		t.Error("RED #1787: the registration's channel is closed and the event is still running")
	case <-synced:
		t.Error("RED #1787: WaitForCacheSync returned while the event was still running")
	case <-time.After(500 * time.Millisecond):
	}
	release()
	select {
	case <-listed:
	case <-time.After(15 * time.Second):
		t.Fatal("the registration's channel never closed")
	}
	if err := <-synced; err != nil {
		t.Errorf("WaitForCacheSync: %v", err)
	}
}

// The normal page that lists a type depends on it by a narrowable list edge (#603), which
// the reaper's check for missed marks does not judge by object events.
// Mutation: do not judge it by type events either → RED.
func TestIssue1787_E8_APageThePanickingEventDidNotReachIsFound(t *testing.T) {
	defer withCleanDepWatch(t)()
	c, _ := t1724Store(t, 10)
	page := t.Name()
	t1724Put(t, c, page, nil, false) // while the snapshot of the rights is complete
	f := newFix1787(t)
	var queued []string
	oldEnqueue, oldOpen := missedMarkEnqueue, missedMarkWindowOpen
	missedMarkEnqueue = func(k string) { queued = append(queued, k) }
	missedMarkWindowOpen = func(string) bool { return false } // no mark arrived
	t.Cleanup(func() { missedMarkEnqueue, missedMarkWindowOpen = oldEnqueue, oldOpen })

	Deps().RecordListNarrowable(context.Background(), page, f.gvr, "ns")
	if Deps().edgeInterestOf(page, DepKey{GVR: f.gvr, Namespace: "ns", Name: listWildcard}) == nil {
		t.Fatal("PRECONDITION: the page's list dependency is not a narrowable one")
	}
	t1724StampResolveStart(c, page, DepGenEpochNow())
	c.ReapPastMaxEntryAgeForTest()
	if len(queued) != 0 {
		t.Fatalf("CONTROL: nothing happened and the check queued %v", queued)
	}

	before := DepWatchStatsSnapshot().DeleteWorkerPanics
	Deps().SetRefreshHook(func(string, schema.GroupVersionResource) { panic("simulated fault inside the watched event") })
	f.register(t)
	f.rw.WaitTypesWatchedForTest(t, f.gvr)
	Deps().SetRefreshHook(nil)
	if got := DepWatchStatsSnapshot().DeleteWorkerPanics - before; got != 1 {
		t.Fatalf("PRECONDITION: the event panicked %d times, want once", got)
	}
	c.ReapPastMaxEntryAgeForTest()
	if len(queued) != 1 || queued[0] != page {
		t.Errorf("RED #1787: the event ended in a panic before it reached the page, and one walk of the check queued %v, want the page", queued)
	}

	// Resolved again: the type event is behind it, and an object event is not judged.
	queued = nil
	t1724StampResolveStart(c, page, DepGenEpochNow())
	Deps().bumpCoordinateGen(f.gvr, "ns", "obj")
	c.ReapPastMaxEntryAgeForTest()
	if len(queued) != 0 {
		t.Errorf("CONTROL: an object event on a list whose marks are filtered on purpose queued %v", queued)
	}
}

func TestIssue1787_E11_TheFirstListsQuestionIsAnsweredLate(t *testing.T) {
	f := newFix1787(t)
	// The registration asks once, and "not there" registers; the end of the first LIST asks
	// the second time.
	before := InformerWatchStatsSnapshot()
	f.overlap1787(t, 2, func() { f.rw.EnsureResourceType(f.gvr) }, func() {
		// The answer comes on the registration's own goroutine: it is counted, whichever way.
		waitFor(t, 15*time.Second, "the late answer to be dealt with", func() bool {
			now := InformerWatchStatsSnapshot()
			return now.ConfirmLateAbsentTotal+now.ConfirmRetractedTotal > before.ConfirmLateAbsentTotal+before.ConfirmRetractedTotal
		})
	})
	if n := InformerWatchStatsSnapshot().ConfirmLateAbsentTotal - before.ConfirmLateAbsentTotal; n != 1 {
		t.Errorf("RED #1787: confirm_late_absent_total moved by %d, want 1", n)
	}
}

// The registration reads the type's group and version before it registers and hands the
// list to a goroutine (primeConfirmAsyncLocked). A pass may confirm the type before that
// one runs. Here the hand-over itself is called, after the pass.
func TestIssue1787_E12_WhatTheRegistrationReadIsOlderThanAnyConfirmation(t *testing.T) {
	f := newFix1787(t)
	f.register(t)
	f.wantServable(t, 5*time.Second, "a type discovery serves")
	f.rw.RefreshDiscovery(context.Background())
	before := InformerWatchStatsSnapshot().ConfirmLateAbsentTotal
	f.rw.confirmResourceTypeWithVerbs(context.Background(), f.gvr, map[string]metav1.Verbs{}) // it was not in the list
	if !f.rw.IsServable(f.gvr) {
		t.Fatalf("RED #1787: a list from before the registration undid a confirmation: %+v", f.rw.ServabilitySnapshotFor(f.gvr))
	}
	if n := InformerWatchStatsSnapshot().ConfirmLateAbsentTotal - before; n != 1 {
		t.Errorf("RED #1787: confirm_late_absent_total moved by %d, want 1", n)
	}
}
