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
//
// Mutations: listed in the package that ran them (#1787).

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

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
	time.Sleep(200 * time.Millisecond) // the end of the first LIST is noticed by a 50 ms poll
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
	gvr := swapGVR(t)
	f := newSwapFix(t, gvr, objs(gvr, 2))
	time.Sleep(100 * time.Millisecond) // the registration's own event has walked the index
	m := countMarks1787(t, f.rw, gvr)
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
