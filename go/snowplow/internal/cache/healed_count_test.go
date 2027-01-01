package cache

// healed_count_test.go: the periodic check for missed marks (healMissedMarks) runs while the
// pod works. It counts an answer only if the change is over, its mark is missing and the
// stored answer is still from before the change. The refresher, the marks and the store are
// the real ones; only the moment at which something happens is chosen.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// healCells are stored answers that read the objects obj and other of t1724GVR.
type healCells struct {
	t      *testing.T
	c      *ResolvedCacheStore
	keys   []string
	queued []string // what the check had refreshed
	// inputs changes what is stored beside an answer.
	inputs func(key string, in *ResolvedKeyInputs)
}

func newHealCells(t *testing.T, n int) *healCells {
	t.Helper()
	CompleteRBACSnapshotForTest(t) // without one the store takes nothing
	c, keys := terminalFixture(t, n)
	h := &healCells{t: t, c: c, keys: keys}
	enqueue, open := missedMarkEnqueue, missedMarkWindowOpen
	missedMarkEnqueue = func(key string) { h.queued = append(h.queued, key) }
	t.Cleanup(func() { missedMarkEnqueue, missedMarkWindowOpen = enqueue, open })
	h.marksArrive()
	h.refreshAll()
	if got := h.look(); got != 0 {
		t.Fatalf("CONTROL: nothing happened and %d answers were counted", got)
	}
	return h
}

// marksArrive sends the marks of events to the refresher, as StartRefresher does.
func (h *healCells) marksArrive() {
	Deps().SetRefreshHook(func(key string, gvr schema.GroupVersionResource) { refresherSingleton().onDirtyMark(key, gvr, nil) })
}

// marksGetLost drops them.
func (h *healCells) marksGetLost() {
	Deps().SetRefreshHook(func(string, schema.GroupVersionResource) {})
}

func (h *healCells) change(object string) { Deps().OnUpdate(t1724GVR, "ns", object) }

// store computes the answer again and stores it.
func (h *healCells) store(ctx context.Context, key string) error {
	ctx = WithL1KeyContext(ctx, key)
	Deps().Record(ctx, key, t1724GVR, "ns", "obj")
	Deps().Record(ctx, key, t1724GVR, "ns", "other")
	old, ok := h.c.GetNoTouch(key)
	if !ok {
		return errors.New("the answer is not stored any more")
	}
	in := *old.Inputs
	if h.inputs != nil {
		h.inputs(key, &in)
	}
	if !h.c.putIfGen(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"body":"the-body"}`), Inputs: &in}, h.c.CaptureGen(key)) {
		return errors.New("the store refused the answer")
	}
	return nil
}

// refresh is a refresh from its beginning to its end, in the refresher's order: the answer is
// stored first, then its mark is closed.
func (h *healCells) refresh(key string) {
	h.t.Helper()
	r := refresherSingleton()
	t0, open := r.beginWindow(key)
	if err := h.store(context.Background(), key); err != nil {
		h.t.Fatalf("SETUP: %v", err)
	}
	if open {
		r.windowFresh(key, t0)
	}
}

func (h *healCells) refreshAll() {
	h.t.Helper()
	for _, key := range h.keys {
		h.refresh(key)
	}
}

// look runs the check once and returns how many answers it counted.
func (h *healCells) look() uint64 {
	before := h.c.missedMarkHealedTotal.Load()
	h.c.ReapPastMaxEntryAgeForTest()
	return h.c.missedMarkHealedTotal.Load() - before
}

func (h *healCells) wantMarked(key string, want bool) {
	h.t.Helper()
	if _, open := dirtyStampFor(key); open != want {
		h.t.Fatalf("SETUP: the answer is marked: %t, want %t", open, want)
	}
}

// The answer is refreshed after the check has read its age, and before it looks at the mark.
func TestHealedCount_RenewedWhileTheCheckRuns(t *testing.T) {
	h := newHealCells(t, 1)
	key := h.keys[0]
	h.change("obj")
	h.wantMarked(key, true)
	open, renewed := missedMarkWindowOpen, false
	missedMarkWindowOpen = func(k string) bool {
		if !renewed {
			renewed = true
			h.refresh(k)
		}
		return open(k)
	}
	if got := h.look(); got != 0 || len(h.queued) != 0 {
		t.Errorf("RED: an answer that was renewed while the check ran was counted %d times and refreshed again %d times", got, len(h.queued))
	}
	if !renewed {
		t.Fatal("SETUP: the check never looked at the mark")
	}
	h.wantMarked(key, false)
	h.marksGetLost()
	h.change("obj")
	if got := h.look(); got != 1 {
		t.Errorf("RED: a change after the renewal lost its mark and was counted %d times, want once", got)
	}
}

// As above, and the next change comes, with its mark, right after the look at the mark.
func TestHealedCount_ChangedAgainAfterTheLookAtTheMark(t *testing.T) {
	h := newHealCells(t, 1)
	key := h.keys[0]
	h.change("obj")
	open, changed := missedMarkWindowOpen, false
	missedMarkWindowOpen = func(k string) bool {
		if changed {
			return open(k)
		}
		changed = true
		h.refresh(k)
		marked := open(k)
		h.change("obj")
		return marked
	}
	if got := h.look(); got != 0 {
		t.Errorf("RED: a change that has its mark was counted %d times", got)
	}
	if !changed {
		t.Fatal("SETUP: the check never looked at the mark")
	}
	h.wantMarked(key, true)
}

// An event has its number, and its marks are not made yet.
func TestHealedCount_AnEventInWork(t *testing.T) {
	for _, e := range []struct {
		name  string
		event func(h *healCells)
	}{
		{"an object", func(h *healCells) { h.change("obj") }},
		{"a type is watched", func(*healCells) { Deps().OnResourceTypeWatched(t1724GVR) }},
		{"a type is removed", func(*healCells) { Deps().OnResourceTypeRemoved(t1724GVR) }},
	} {
		t.Run(e.name, func(t *testing.T) {
			h := newHealCells(t, 1)
			looks, got := 0, uint64(0)
			restore := SetDepBumpHookForTest(func(stage string) {
				if stage == "after_store" {
					looks++
					got += h.look()
				}
			})
			defer restore()
			e.event(h)
			restore()
			if looks != 1 {
				t.Fatalf("SETUP: the check ran %d times during the event, want once", looks)
			}
			if got != 0 {
				t.Errorf("RED: an event in work was counted %d times", got)
			}
			h.wantMarked(h.keys[0], true)
			if got := h.look(); got != 0 {
				t.Errorf("RED: an answer with its mark was counted %d times", got)
			}
		})
	}
}

// A mark that is really lost is counted once, and the refresh brings the answer up to date.
func TestHealedCount_ALostMarkIsCountedAndHealed(t *testing.T) {
	h := newHealCells(t, 2)
	h.marksGetLost()
	h.change("obj")
	h.marksArrive()
	h.refresh(h.keys[1]) // this one was computed again for another reason
	if got := h.look(); got != 1 {
		t.Errorf("RED: a lost mark was counted %d times, want once", got)
	}
	if len(h.queued) != 1 || h.queued[0] != h.keys[0] {
		t.Fatalf("RED: the check refreshed %d answers, want the one that lost its mark", len(h.queued))
	}
	h.refresh(h.queued[0])
	if got := h.look(); got != 0 {
		t.Errorf("RED: a healed answer was counted %d times", got)
	}
}

// Events in work hide no loss for good: one of another object does not hide it at all, and one
// of the same object only until it is over.
func TestHealedCount_ALostMarkBesideAnEventInWork(t *testing.T) {
	during := func(t *testing.T, object string) (h *healCells, got uint64) {
		t.Helper()
		h = newHealCells(t, 1)
		h.marksGetLost()
		h.change("obj")
		restore := SetDepBumpHookForTest(func(stage string) {
			if stage == "after_store" {
				got += h.look()
			}
		})
		defer restore()
		h.change(object)
		return h, got
	}
	t.Run("another object", func(t *testing.T) {
		if _, got := during(t, "other"); got != 1 {
			t.Errorf("RED: beside an event in work a lost mark was counted %d times, want once", got)
		}
	})
	t.Run("the same object", func(t *testing.T) {
		h, _ := during(t, "obj")
		if got := h.look(); got != 1 {
			t.Errorf("RED: after the event a lost mark was counted %d times, want once", got)
		}
	})
}

// The worker panics between an event's number and its marks. The event is over, its marks are
// missing, and the next check says so.
func TestHealedCount_AnEventThatPanicked(t *testing.T) {
	defer withCleanDepWatch(t)()
	h := newHealCells(t, 1)
	key := h.keys[0]
	rw := syncedWatcher(t, t1724GVR)
	WaitCompleteRBACSnapshotForTest(t, 30*time.Second)
	handlers := rw.depEventHandlers(t1724GVR)
	h.refresh(key) // the type's own event has marked it
	h.wantMarked(key, false)
	if got := h.look(); got != 0 {
		t.Fatalf("CONTROL: nothing was lost and %d answers were counted", got)
	}
	before := DepWatchStatsSnapshot().DeleteWorkerPanics
	Deps().SetRefreshHook(func(string, schema.GroupVersionResource) { panic("simulated fault at the mark") })
	handlers.AddFunc(unstructuredObj(t1724GVR, "ns", "obj"))
	waitFor(t, 15*time.Second, "the worker to panic", func() bool { return DepWatchStatsSnapshot().DeleteWorkerPanics == before+1 })
	h.marksArrive()
	h.wantMarked(key, false)
	if got := h.look(); got != 1 {
		t.Errorf("RED: the mark that a panic took was counted %d times, want once", got)
	}
	h.refresh(key)
	handlers.AddFunc(unstructuredObj(t1724GVR, "ns", "obj"))
	waitFor(t, 15*time.Second, "the worker to go on", func() bool { _, open := dirtyStampFor(key); return open })
	if got := h.look(); got != 0 {
		t.Errorf("RED: after the panic an answer with its mark was counted %d times", got)
	}
}

// One line per check that found something: how many, and of which class. Nothing else of them.
func TestHealedCount_TheLogLine(t *testing.T) {
	h := newHealCells(t, 3)
	h.inputs = func(key string, in *ResolvedKeyInputs) {
		in.Namespace, in.Name, in.RepresentativeUsername = "the-namespace", "the-name", "the-person"
		in.RepresentativeGroups = []string{"the-group"}
		if key == h.keys[2] {
			in.CacheEntryClass = "restactions"
		}
	}
	h.refreshAll()
	h.marksGetLost()
	h.change("obj")
	var got uint64
	out := captureSlog(t, func() { got = h.look() })
	if got != 3 {
		t.Fatalf("SETUP: %d lost marks were counted, want 3", got)
	}
	if n := strings.Count(out, "cache.missed_marks.healed"); n != 1 {
		t.Errorf("RED: the check wrote %d lines, want one: %s", n, out)
	}
	for _, want := range []string{"level=WARN", "found=3", `by_class="map[restactions:1 widgets:2]"`} {
		if !strings.Contains(out, want) {
			t.Errorf("RED: the line lacks %s: %s", want, out)
		}
	}
	for _, never := range append([]string{"the-namespace", "the-name", "the-person", "the-group", "the-body"}, h.keys...) {
		if strings.Contains(out, never) {
			t.Errorf("RED: the line holds %s: %s", never, out)
		}
	}
	h.refreshAll()
	if out := captureSlog(t, func() { got = h.look() }); got != 0 || out != "" {
		t.Errorf("RED: a check that counted %d wrote: %s", got, out)
	}
}

// Changes, refreshes and checks at the same time, with the real refresher: no mark is lost, so
// nothing is counted. Then one is lost for every answer, and all are.
func TestHealedCount_WhileThePodWorks(t *testing.T) {
	const answers, changes = 40, 1000
	h := newHealCells(t, answers)
	RegisterRefreshFunc("widgets", func(ctx context.Context, key string, _ ResolvedKeyInputs) error { return h.store(ctx, key) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	StartRefresher(ctx)
	looks, got := 0, uint64(0)
	captureSlog(t, func() { // an event writes an INFO line
		over := make(chan struct{})
		go func() {
			defer close(over)
			for i := range changes {
				h.change([]string{"obj", "other"}[i%2])
			}
		}()
		for running := true; running; looks++ {
			select {
			case <-over:
				running = false
			default:
			}
			got += h.look()
		}
	})
	waitFor(t, 60*time.Second, "the refreshes to end", func() bool { return DirtyWindowsOpenForTest() == 0 })
	got += h.look()
	t.Logf("%d checks during %d changes", looks, changes)
	if got != 0 {
		t.Errorf("RED: no mark was lost and %d answers were counted", got)
	}
	h.marksGetLost()
	h.change("obj")
	if got := h.look(); got != answers {
		t.Errorf("RED: %d lost marks were counted, want %d", got, answers)
	}
}
