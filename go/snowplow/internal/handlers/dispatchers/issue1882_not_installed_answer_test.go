package dispatchers

// issue1882_not_installed_answer_test.go — #1882: a page that says "not installed" is
// refreshed when that answer changes, not at every write of the CRD and the APIService.
//
// The arms COUNT the marks a page gets, one write after the other, with no refresher. Next
// to the page, two keys depend on the objects themselves: they stand for a page that reads
// the CRD or the APIService and for one that lists them, and get a mark at every write.
//
// Mutations: every write counts; only the first change counts; "unknown" is no answer; the
// key that reads the object is left out → each RED here.

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	answer1882Only    = "arm-answer"  // depends on the answer alone
	answer1882Reads   = "arm-reads"   // depends on the objects, by name
	answer1882Lists   = "arm-lists"   // depends on every object of both types
	answer1882Both    = "arm-both"    // depends on the answer and on the objects
	answer1882Barrier = "arm-barrier" // depends on an object no arm is about
)

var (
	answer1882CRD = n1882Agents.Resource + "." + n1882Agents.Group
	answer1882API = n1882Agents.Version + "." + n1882Agents.Group
)

// answer1882 counts marks.
type answer1882 struct {
	*n1882Env
	page string // the key of the stored page

	mu    sync.Mutex
	marks map[string]int
	turns int
}

// answer1882Setup stores Alice's page, which says that the type is not installed, and then
// counts what is marked.
func answer1882Setup(t *testing.T) *answer1882 {
	t.Helper()
	e := n1882Setup(t)
	cache.AddNavigationDiscoveredGroup(n1882CRDs.Group) // its informer can be taken down (K4)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs)
	n1882Want(e.visit(n1882Alice), "agents")
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	c := &answer1882{n1882Env: e, page: e.key(n1882Alice), marks: map[string]int{}}
	ctx, d := context.Background(), cache.Deps()
	for _, key := range []string{answer1882Only, answer1882Both} {
		d.RecordInstall(ctx, key, n1882Agents)
	}
	for _, key := range []string{answer1882Reads, answer1882Both} {
		d.Record(ctx, key, n1882CRDs, "", answer1882CRD)
		d.Record(ctx, key, n1882APIs, "", answer1882API)
	}
	d.RecordList(ctx, answer1882Lists, n1882CRDs, "")
	d.RecordList(ctx, answer1882Lists, n1882APIs, "")
	d.Record(ctx, answer1882Barrier, c681CMs, "team", "barrier")
	d.SetRefreshHook(func(key string, _ schema.GroupVersionResource) {
		c.mu.Lock()
		c.marks[key]++
		c.mu.Unlock()
	})
	return c
}

func (c *answer1882) marked(key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.marks[key]
}

// settle waits until every event submitted so far has made its marks: one worker takes
// them in turn, so the mark of an event submitted now is later than all of theirs.
func (c *answer1882) settle() {
	c.t.Helper()
	before := c.marked(answer1882Barrier)
	c.turns++
	c.apply(c681CMs, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": "team", "name": "barrier"}, "data": map[string]any{"turn": fmt.Sprint(c.turns)}}})
	i1126WaitFor(c.t, 20*time.Second, "SETUP: the events before the barrier", func() bool { return c.marked(answer1882Barrier) > before })
}

// after makes one write of a CRD or an APIService, and returns how often each key was
// marked for it.
func (c *answer1882) after(write func()) map[string]int {
	c.t.Helper()
	c.mu.Lock()
	before := map[string]int{}
	for k, n := range c.marks {
		before[k] = n
	}
	c.mu.Unlock()
	write()
	i1126WaitFor(c.t, 20*time.Second, "RED #1882: a key that reads the object to be marked at this write",
		func() bool { return c.marked(answer1882Reads) > before[answer1882Reads] })
	c.settle()
	got := map[string]int{}
	for _, k := range []string{c.page, answer1882Only, answer1882Reads, answer1882Lists, answer1882Both} {
		got[k] = c.marked(k) - before[k]
	}
	return got
}

// change writes the object name again with what edit does to it.
func (c *answer1882) change(gvr schema.GroupVersionResource, name string, edit func(o map[string]any)) {
	c.t.Helper()
	o, err := c.dyn.Tracker().Get(gvr, "", name)
	if err != nil {
		c.t.Fatalf("get %s: %v", gvr.Resource, err)
	}
	u := o.(*unstructured.Unstructured).DeepCopy()
	edit(u.Object)
	c.apply(gvr, u)
}

func (c *answer1882) available() {
	c.change(n1882APIs, answer1882API, func(o map[string]any) {
		o["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "True"}}}
	})
}

// K1 — one install, write by write, as the API server makes it. Before: a refresh of the
// page at every one of them. Now: when the type is installed, when snowplow watches it, and
// when it has an object.
func TestIssue1882N_K1_WhatOneInstallRefreshes(t *testing.T) {
	c := answer1882Setup(t)
	v := []string{n1882Agents.Version}
	total, writes := 0, 0
	step := func(what string, want int, got int) {
		t.Helper()
		total += got
		t.Logf("%-34s %d", what, got)
		if got != want {
			t.Errorf("RED #1882: %s: the page was marked %d times, want %d", what, got, want)
		}
	}
	write := func(what string, want int, do func()) {
		t.Helper()
		got := c.after(do)
		writes++
		step(what, want, got[c.page])
	}
	write("the CRD is created", 0, func() { c.crd(n1882Agents, v) })
	write("its names are accepted", 1, func() {
		c.set(c.served, n1882Agents, true)
		c.set(c.listed, n1882Agents, true)
		c.crd(n1882Agents, v, "NamesAccepted")
	})
	write("it is established", 0, func() { c.crd(n1882Agents, v, "NamesAccepted", "Established") })
	write("the APIService is created", 0, func() { c.apiService(n1882Agents, "true", false) })
	write("the APIService is available", 0, c.available)
	n := c.marked(c.page)
	c.watch(n1882Agents)
	c.settle()
	step("the type is watched", 1, c.marked(c.page)-n)
	n = c.marked(c.page)
	c.object(n1882Agents, "first")
	i1126WaitFor(t, 20*time.Second, "RED #1882: the first object to mark the page", func() bool { return c.marked(c.page) > n })
	c.settle()
	step("the first object", 1, c.marked(c.page)-n)
	t.Logf("%d refreshes of the page for one install with one object; at every write it would be %d", total, writes+2)
}

// K2 — no change of the answer is missed, whatever came before it, and nothing else is a
// change. A page that reads the object, or lists its type, is refreshed at every write; one
// that also depends on the answer gets one refresh, not two.
func TestIssue1882N_K2_EveryChangeOfTheAnswerAndNothingElse(t *testing.T) {
	c := answer1882Setup(t)
	accepted := []string{"NamesAccepted", "Established"}
	service := func(managed string, backend bool) func() {
		return func() { c.apiService(n1882Agents, managed, backend) }
	}
	crd := func(versions []string, conds ...string) func() {
		return func() { c.crd(n1882Agents, versions, conds...) }
	}
	for _, s := range []struct {
		what string
		want int
		do   func()
	}{
		{"a CRD whose names are not accepted", 0, crd([]string{"v1alpha2"})},
		{"its names are accepted: installed", 1, crd([]string{"v1alpha2"}, accepted...)},
		{"the CRD gets a label", 0, func() {
			c.change(n1882CRDs, answer1882CRD, func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} })
		}},
		{"a version is added", 1, crd([]string{"v1alpha2", "v1"}, accepted...)},
		{"our version is dropped: not installed", 1, crd([]string{"v1"}, accepted...)},
		{"our version is back", 1, crd([]string{"v1", "v1alpha2"}, accepted...)},
		{"our version is switched off", 1, crd([]string{"v1", "-v1alpha2"}, accepted...)},
		{"and on", 1, crd([]string{"v1", "v1alpha2"}, accepted...)},
		{"its names are refused", 1, crd([]string{"v1", "v1alpha2"})},
		{"and accepted again", 1, crd([]string{"v1", "v1alpha2"}, accepted...)},
		{"the CRD is deleted", 1, func() { c.remove(n1882CRDs, answer1882CRD) }},
		{"it is created again", 0, crd([]string{"v1alpha2"})},
		{"and accepted", 1, crd([]string{"v1alpha2"}, accepted...)},
		{"deleted once more", 1, func() { c.remove(n1882CRDs, answer1882CRD) }},
		{"created again, accepted at once", 1, crd([]string{"v1alpha2"}, accepted...)},
		{"deleted for good", 1, func() { c.remove(n1882CRDs, answer1882CRD) }},

		{"the API server's own APIService", 0, service("true", false)},
		{"it is available", 0, c.available},
		{"it is somebody else's now: unknown", 1, service("", true)},
		{"it is available", 0, c.available},
		{"it is the API server's own again", 1, service("true", false)},
		{"nobody labels it: unknown", 1, service("", false)},
		{"it is a group of the API server itself: still unknown", 0, service("onstart", false)},
		{"it is deleted", 1, func() { c.remove(n1882APIs, answer1882API) }},
		{"an extension API server arrives: unknown", 1, service("", true)},
		{"it leaves", 1, func() { c.remove(n1882APIs, answer1882API) }},
		{"and comes back", 1, service("", true)},
	} {
		got := c.after(s.do)
		page := got[c.page]
		delete(got, c.page)
		want := map[string]int{answer1882Only: s.want, answer1882Reads: 1, answer1882Lists: 1, answer1882Both: 1}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("RED #1882: %s: marks %v, want %v", s.what, got, want)
		}
		// The page depends on the type too, and a CRD that goes marks that as well (#1921).
		if page < s.want {
			t.Errorf("RED #1882: %s: the page was not marked", s.what)
		}
	}
}

// K3 — a watch that was broken: what changed meanwhile arrives with the list that follows
// it, and is compared like any write. If the informer still cannot be asked when the write
// is worked on, what is installed is unknown, and that is another answer.
func TestIssue1882N_K3_ABrokenWatchAndItsRecovery(t *testing.T) {
	accepted := []string{"NamesAccepted", "Established"}
	v := []string{n1882Agents.Version}
	for _, tc := range []struct {
		name          string
		gvr           schema.GroupVersionResource
		before, broke func(c *answer1882)
		still         bool // broken when the write is worked on
		want          int
	}{
		{"the type was installed", n1882CRDs, func(*answer1882) {},
			func(c *answer1882) { c.crd(n1882Agents, v, accepted...) }, false, 1},
		{"the names were accepted", n1882CRDs, func(c *answer1882) { c.crd(n1882Agents, v) },
			func(c *answer1882) { c.crd(n1882Agents, v, accepted...) }, false, 1},
		{"the CRD was deleted", n1882CRDs, func(c *answer1882) { c.crd(n1882Agents, v, accepted...) },
			func(c *answer1882) { c.remove(n1882CRDs, answer1882CRD) }, false, 1},
		{"it was deleted and created again without our version", n1882CRDs, func(c *answer1882) { c.crd(n1882Agents, v, accepted...) },
			func(c *answer1882) {
				c.remove(n1882CRDs, answer1882CRD)
				c.crd(n1882Agents, []string{"v1"}, accepted...)
			}, false, 1},
		{"the CRD changed and says the same", n1882CRDs, func(c *answer1882) { c.crd(n1882Agents, v, "NamesAccepted") },
			func(c *answer1882) { c.crd(n1882Agents, v, accepted...) }, false, 0},
		{"the same, and it is still broken: unknown", n1882CRDs, func(c *answer1882) { c.crd(n1882Agents, v, "NamesAccepted") },
			func(c *answer1882) { c.crd(n1882Agents, v, accepted...) }, true, 1},
		{"an extension API server arrived", n1882APIs, func(*answer1882) {},
			func(c *answer1882) { c.apiService(n1882Agents, "", true) }, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := answer1882Setup(t)
			seq := cache.DepGenEpochNow()
			tc.before(c)
			if _, err := c.dyn.Tracker().Get(tc.gvr, "", answer1882CRD); err == nil {
				i1126WaitFor(t, 20*time.Second, "SETUP: the CRD to be seen", func() bool {
					return cache.ContentCoordinateMovedSince(n1882CRDs, "", answer1882CRD, seq)
				})
			}
			c.settle()
			c.set(c.refused, tc.gvr, true)
			c.endWatch(tc.gvr)
			i1126WaitFor(t, 20*time.Second, "SETUP: the broken watch to be noticed", func() bool { return !c.rw.IsServable(tc.gvr) })
			if !tc.still {
				// The write came with the list that ends the breakage.
				t.Cleanup(cache.SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, _ string) {
					if gvr == tc.gvr {
						c.rw.MarkWatchRecovered(gvr)
					}
				}))
			}
			got := c.after(func() {
				tc.broke(c)
				c.set(c.refused, tc.gvr, false)
			})
			if got[answer1882Only] != tc.want || got[c.page] < tc.want {
				t.Errorf("RED #1882: after the recovery the answer was marked %d times and the page %d, want %d", got[answer1882Only], got[c.page], tc.want)
			}
		})
	}
}

// K4 — an informer that is started anew says nothing about the objects of its first list.
// Its "watched" event (#1787) refreshes the pages that depend on what they say.
func TestIssue1882N_K4_AFirstListWithTheTypeInIt(t *testing.T) {
	c := answer1882Setup(t)
	c.rw.RemoveResourceType(n1882CRDs)
	c.crd(n1882Agents, []string{n1882Agents.Version}, "NamesAccepted", "Established")
	c.settle()
	n, p := c.marked(answer1882Only), c.marked(c.page)
	c.watch(n1882CRDs)
	c.settle()
	if c.marked(answer1882Only) == n || c.marked(c.page) == p {
		t.Errorf("RED #1882: the first list says that the type is installed, and the answer was marked %d times, the page %d",
			c.marked(answer1882Only)-n, c.marked(c.page)-p)
	}
}

// K8 — the worker panics while it works on the write that installs the type. The next
// write of the CRD changes nothing and refreshes the page all the same.
func TestIssue1882N_K8_APanicLosesNoChange(t *testing.T) {
	c := answer1882Setup(t)
	v := []string{n1882Agents.Version}
	c.after(func() { c.crd(n1882Agents, v) })
	var once sync.Once
	panicked := make(chan struct{})
	t.Cleanup(cache.SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, _ string) {
		if gvr == n1882CRDs {
			once.Do(func() {
				close(panicked)
				panic("K8")
			})
		}
	}))
	n := c.marked(answer1882Only)
	c.crd(n1882Agents, v, "NamesAccepted")
	select {
	case <-panicked:
	case <-time.After(20 * time.Second):
		t.Fatal("SETUP: the worker did not get the write")
	}
	c.settle()
	if got := c.marked(answer1882Only) - n; got != 0 {
		t.Fatalf("SETUP: the panic must come before the marks: %d", got)
	}
	if got := c.after(func() { c.crd(n1882Agents, v, "NamesAccepted", "Established") }); got[answer1882Only] != 1 || got[c.page] != 1 {
		t.Errorf("RED #1882: the change was lost in a panic, and the next write does not bring it: the answer was marked %d times, the page %d",
			got[answer1882Only], got[c.page])
	}
}

// K9 — the refresh at "names accepted" comes too early and gets a 404, and snowplow may
// not list the type, so no "watched" event follows. The page stays as it is until somebody
// reads it: that visit gets the old page and starts the check that takes it away.
func TestIssue1882N_K9_AVisitRepairsWhatNoEventDoes(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	n1882Want(e.visit(n1882Alice), "agents")
	key := e.key(n1882Alice)
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	frames := e.refresh(n1882Alice)
	// quiet waits until the write was worked on and nothing it caused is left.
	quiet := func(what string, gvr schema.GroupVersionResource, name string, write func()) {
		t.Helper()
		seq := cache.DepGenEpochNow()
		write()
		var since time.Time
		i1126WaitFor(t, 20*time.Second, "SETUP: "+what, func() bool {
			_, _, stale := cache.KnownStale(key)
			if !stale || cache.RefresherWorkSnapshot().Outstanding != 0 || !cache.ContentCoordinateMovedSince(gvr, "", name, seq) {
				since = time.Time{}
				return false
			}
			if since.IsZero() {
				since = time.Now()
			}
			return time.Since(since) > 300*time.Millisecond
		})
	}
	v := []string{n1882Agents.Version}
	e.set(e.refused, n1882Agents, true)
	e.object(n1882Agents, "first")
	quiet("the early refresh to get its 404", n1882CRDs, answer1882CRD, func() { e.crd(n1882Agents, v, "NamesAccepted") })
	e.set(e.listed, n1882Agents, true)
	e.set(e.served, n1882Agents, true)
	quiet("the CRD to be established", n1882CRDs, answer1882CRD, func() { e.crd(n1882Agents, v, "NamesAccepted", "Established") })
	quiet("the APIService", n1882APIs, answer1882API, func() { e.apiService(n1882Agents, "true", false) })
	if got, ok := e.stored(n1882Alice); !ok || !got["agents"].Missing {
		t.Fatalf("SETUP: no event is left that repairs the page, so it must still be the old one (%v): %+v", ok, got["agents"])
	}
	for len(frames) > 0 {
		<-frames
	}

	n1882Want(e.visit(n1882Alice), "agents") // the old page, at once
	i1126WaitFor(t, 20*time.Second, "RED #1882: the visit to take the old page away", func() bool {
		got, ok := e.stored(n1882Alice)
		return !ok || !got["agents"].Missing
	})
	n1882Told(t, frames, "the check a visit started")
	if a := e.visit(n1882Alice); a.parts["agents"].Missing || !reflect.DeepEqual(a.parts["agents"].Names, []string{"first"}) {
		t.Errorf("RED #1882: the type is installed, and the visit after the repair does not show it: %+v", a.parts["agents"])
	}
}
