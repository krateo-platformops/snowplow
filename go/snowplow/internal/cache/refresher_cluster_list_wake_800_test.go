// refresher_cluster_list_wake_800_test.go — #800: a cluster_list key that becomes due
// while every refresher worker is idle is refreshed at once, however it reaches its
// tier. Before, it waited until a key of another tier happened to arrive (three
// minutes in the #1883 comparison run), because workers sleep on the normal tier and
// an add to the cluster_list tier woke nobody.
//
//	W1 an idle pool starts it: a mark, an AddAfter, an AddRateLimited
//	W2 two keys at once: two cluster_list keys, or one and a key of an open page
//	W3 (white-box) who wakes the next idle worker: only while more waits than the
//	   woken worker takes itself. Two adds can leave a single wake key.
//	W4 no busy loop: with the tiers empty, and with cluster_list work that has to
//	   wait for a slot, no worker keeps coming back with the wake key
//	W5 the order of the tiers is what it was: open pages, cluster_list, normal
//
// Mutations (logic-only): drop the wake (wakingQueue.Add's, or wakeClusterList's) →
// W1 and W2 RED; drop the cluster_list half of wakeNextIdle, or its "or one beside a
// viewed key" → W3 RED; wake the next worker whatever waits → W3 and W4 RED.
package cache

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// pool800 is a started refresher whose p workers are all idle.
type pool800 struct {
	r       *refresher
	normal  *wakeCountingQueue // counts the wake keys workers come back with
	keys    []string
	started chan string // every refresh that starts, by key
	gate    atomic.Pointer[chan struct{}]
}

// idlePool800 starts p workers with nothing to do.
func idlePool800(t *testing.T, p, nKeys int) *pool800 {
	t.Helper()
	CompleteRBACSnapshotForTest(t) // the fixture writes the store (#1233)
	terminalEnv(t)
	t.Cleanup(withCleanRefresher(t, p, 0))
	_, keys := terminalFixtureNoReset(t, nKeys)
	o := &pool800{keys: keys, started: make(chan string, 4*nKeys), r: refresherSingleton()}
	RegisterRefreshFunc("widgets", func(_ context.Context, k string, _ ResolvedKeyInputs) error {
		o.started <- k
		if g := o.gate.Load(); g != nil {
			<-*g
		}
		return nil
	})
	o.normal = &wakeCountingQueue{TypedRateLimitingInterface: o.r.queue}
	o.r.queue = o.normal // before the workers start: every normal-tier Get is counted
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	StartRefresher(ctx)
	o.waitIdle(t, p)
	return o
}

// waitIdle waits until every worker sleeps: in the normal tier's Get, or as the
// worker reserved for open pages.
func (o *pool800) waitIdle(t *testing.T, p int) {
	t.Helper()
	waitFor(t, 10*time.Second, "every worker is idle", func() bool {
		o.r.priorityGetMu.Lock()
		defer o.r.priorityGetMu.Unlock()
		return o.r.normalGetBlocked+o.r.reserveWaiting == p && o.r.queue.Len() == 0
	})
}

// hold keeps refreshes in flight until the returned release (also at cleanup).
func (o *pool800) hold(t *testing.T) (release func()) {
	t.Helper()
	g := make(chan struct{})
	o.gate.Store(&g)
	release = sync.OnceFunc(func() { o.gate.Store(nil); close(g) })
	t.Cleanup(release)
	return release
}

func (o *pool800) wantStart(t *testing.T, what string) string {
	t.Helper()
	select {
	case k := <-o.started:
		return k
	case <-time.After(5 * time.Second):
		t.Fatalf("#800 RED: %s: no refresh started in 5 s with idle workers", what)
		return ""
	}
}

func TestClusterListWake800_W1_AnIdlePoolStartsTheKey(t *testing.T) {
	for how, add := range map[string]func(o *pool800, k string){
		"a mark":            func(_ *pool800, k string) { terminalMark([]string{k}) },
		"an AddAfter":       func(o *pool800, k string) { o.r.clusterListQueue.AddAfter(k, 20*time.Millisecond) },
		"an AddRateLimited": func(o *pool800, k string) { o.r.clusterListQueue.AddRateLimited(k) },
	} {
		for _, p := range []int{1, 2, 4} {
			t.Run(fmt.Sprintf("%s, %d workers", how, p), func(t *testing.T) {
				o := idlePool800(t, p, 1)
				RegisterClusterListKey(o.keys[0])
				for round := range 3 { // from idle each time, not only on a fresh pool
					add(o, o.keys[0])
					o.wantStart(t, fmt.Sprintf("round %d", round))
					o.waitIdle(t, p)
				}
				if n := o.r.clusterListCompletedTotal.Load(); n != 3 {
					t.Fatalf("PRECONDITION: %d refreshes ran on the cluster_list tier, want 3", n)
				}
			})
		}
	}
}

func TestClusterListWake800_W2_TwoKeysAtOnceStartTogether(t *testing.T) {
	for _, page := range []bool{false, true} {
		t.Run(fmt.Sprintf("one is of an open page=%v", page), func(t *testing.T) {
			o := idlePool800(t, 4, 2)
			RegisterClusterListKey(o.keys[0])
			if page {
				viewed765Arm(t, o.keys[1])
			} else {
				RegisterClusterListKey(o.keys[1])
			}
			for round := range 20 {
				release := o.hold(t)
				terminalMark(o.keys)
				a := o.wantStart(t, fmt.Sprintf("round %d, first", round))
				// The first is still in flight: the second needs a worker of its own.
				if b := o.wantStart(t, fmt.Sprintf("round %d, second beside the first", round)); a == b {
					t.Fatalf("PRECONDITION: one key started twice (%s)", a)
				}
				release()
				o.waitIdle(t, 4)
			}
		})
	}
}

func TestClusterListWake800_W3_WhoWakesTheNextWorker(t *testing.T) {
	for _, c := range []struct {
		viewed, clusterList, idle int
		want                      bool
	}{
		{0, 0, 2, false},
		{0, 1, 2, false}, // the woken worker takes it
		{1, 0, 2, false},
		{0, 2, 2, true},
		{2, 0, 2, true},
		{1, 1, 2, true},  // it takes the open page's key; the other needs a worker
		{0, 2, 0, false}, // nobody is idle: a wake key would only lie in the normal tier
		{1, 1, 0, false},
	} {
		t.Run(fmt.Sprintf("viewed=%d cluster_list=%d idle=%d", c.viewed, c.clusterList, c.idle), func(t *testing.T) {
			t.Cleanup(withCleanRefresher(t, 4, 0))
			r := refresherSingleton() // no StartRefresher: no worker but this test
			for i := range c.viewed {
				r.viewedQueue.Add(fmt.Sprintf("v-%d", i))
			}
			for i := range c.clusterList {
				r.clusterListQueue.Add(fmt.Sprintf("c-%d", i))
			}
			if n := r.queue.Len(); n != 0 {
				t.Fatalf("PRECONDITION: %d wake keys queued with no worker idle, want 0", n)
			}
			r.priorityGetMu.Lock()
			r.normalGetBlocked = c.idle
			r.priorityGetMu.Unlock()
			r.wakeNextIdle()
			if got := r.queue.Len() == 1; got != c.want {
				t.Fatalf("#800 RED: the next idle worker is woken = %v, want %v", got, c.want)
			}
		})
	}
}

func TestClusterListWake800_W4_NoBusyLoop(t *testing.T) {
	quiet := func(t *testing.T, o *pool800, when string) {
		t.Helper()
		time.Sleep(200 * time.Millisecond) // what is under way settles
		n := o.normal.wakes.Load()
		time.Sleep(time.Second)
		if d := o.normal.wakes.Load() - n; d != 0 {
			t.Fatalf("#800 RED: %s: workers came back with the wake key %d times in 1 s in which nothing arrived", when, d)
		}
	}
	for _, p := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("%d workers", p), func(t *testing.T) {
			o := idlePool800(t, p, 8)
			o.r.queue.Add(viewedWakeKey) // a wake for work that is already gone
			waitFor(t, 5*time.Second, "the wake key is taken", func() bool { return o.normal.wakes.Load() == 1 })
			quiet(t, o, "the wake key came and the tiers were empty")

			for _, k := range o.keys {
				RegisterClusterListKey(k)
			}
			release := o.hold(t)
			terminalMark(o.keys)
			places := max(p-1, 1) // the slots cluster_list work may hold
			for range places {
				o.wantStart(t, "a cluster_list key with a free slot")
			}
			if n := o.r.clusterListQueue.Len(); n != len(o.keys)-places {
				t.Fatalf("PRECONDITION: %d cluster_list keys wait, want %d", n, len(o.keys)-places)
			}
			quiet(t, o, "cluster_list keys wait and every slot is taken")
			release()
			waitFor(t, 10*time.Second, "every key is refreshed", func() bool {
				return o.r.clusterListCompletedTotal.Load() == uint64(len(o.keys))
			})
			o.waitIdle(t, p)
			quiet(t, o, "all work is done")
		})
	}
}

func TestClusterListWake800_W5_TheOrderOfTheTiersStays(t *testing.T) {
	o := idlePool800(t, 1, 4)
	inHand, page, clusterList, normal := o.keys[0], o.keys[1], o.keys[2], o.keys[3]
	RegisterClusterListKey(clusterList)
	viewed765Arm(t, page)
	release := o.hold(t)
	terminalMark([]string{inHand})
	o.wantStart(t, "the job in hand")
	terminalMark([]string{normal, clusterList, page}) // queued in the opposite order
	release()
	got := []string{o.wantStart(t, "first"), o.wantStart(t, "second"), o.wantStart(t, "third")}
	if want := []string{page, clusterList, normal}; !reflect.DeepEqual(got, want) {
		t.Fatalf("#800 RED: the order of the tiers changed: got %v, want open page, cluster_list, normal %v", got, want)
	}
}
