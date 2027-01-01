//go:build unit

package dispatchers

// first_login_share_missing_type_test.go: a RESTAction with a `resolve: true` stage that names
// an object of a type which isn't installed. Such a stage has nothing to run, so the
// RESTAction doesn't count as one that writes (nested_write.go), and while the first-login
// lane works on a person its answer is passed on. The type can arrive, with an object that
// writes: then the answer must not be passed on any more, or the write of the widget that
// takes it isn't sent.
//
// The cluster is that of nested_type_missing_test.go. Each part is a person's own request for
// a widget of its own, and all of them read the same RESTAction through apiRef. No refresher
// runs.

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// flexArrives installs the type and waits until whatever depends on "it isn't installed" has
// been told. Nothing here reads the type, so nothing else can tell them.
func (e *w943Env) flexArrives() {
	e.t.Helper()
	before := cache.DepGenEpochNow()
	e.install(nestedFlexes)
	i1126WaitFor(e.t, w943Wait, "SETUP: the install to be seen", func() bool {
		return cache.InstallStateOf(nestedFlexes) == cache.Installed &&
			// the coordinate of what a CRD says about its type (cache.installAnswerNS)
			cache.ContentCoordinateMovedSince(n1882CRDs, "<install-answer>", nestedFlexes.Resource+"."+nestedFlexes.Group, before)
	})
	e.rw.WaitToldForTest(e.t)
}

// a. The type is known to be missing: two widgets, one computation.
func TestFirstLoginShare_MissingType_OneComputationForTwoWidgets(t *testing.T) {
	e := w943Setup(t, nestedFlexPage(), w943Panel("part-1", w943Outer), w943Panel("part-2", w943Outer))
	wsJob(t, n1882Alice.user, n1882Alice.groups)
	before := cache.FirstLoginLaneStatsSnapshot()
	for _, part := range []string{"part-1", "part-2"} {
		if _, writes := e.call(h1WidgetGVR, part); writes != 0 {
			t.Errorf("RED: %s sent %d POSTs, want none", part, writes)
		}
		if !e.isStored(h1WidgetGVR, part) {
			t.Errorf("RED: the answer of %s isn't stored", part)
		}
	}
	now := cache.FirstLoginLaneStatsSnapshot()
	if computed, taken := now.SharedComputed-before.SharedComputed, now.SharedTakenOver-before.SharedTakenOver; computed != 1 || taken != 1 {
		t.Errorf("RED: %d computed and %d taken over, want 1 and 1: %+v", computed, taken, now)
	}
}

// b. After that the type arrives, with an object whose RESTAction writes. The next widget
// computes anew, and its write is sent.
//
// The stage waits, so only the look ahead for writes sees the missing type. It waits for a
// time, as in TestIssue943_AWriteThatFallsDueByTheClock: a change of an object that the
// RESTAction reads would end the kept answer by itself, and the test would prove nothing.
func TestFirstLoginShare_MissingType_ItArrivesWithAWrite(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, nestedFlexPath, `if now >= (.todo.data.due | tonumber) then ["due"] else [] end`),
		w943RA(w943Inner, w943Write(`["due"]`)...),
		w943Panel("part-1", w943Outer), w943Panel("part-2", w943Outer), w943Panel("part-3", w943Outer))
	e.listGroups()
	e.apply(nestedFlexes, nestedFlex(w943Inner))
	wsJob(t, n1882Alice.user, n1882Alice.groups)
	due := time.Now().Add(30 * time.Second).Truncate(time.Second)
	e.todo(map[string]any{"due": fmt.Sprint(due.Unix())})

	before := cache.FirstLoginLaneStatsSnapshot()
	for _, part := range []string{"part-1", "part-2"} {
		if _, writes := e.call(h1WidgetGVR, part); writes != 0 {
			t.Fatalf("SETUP: %s sent %d POSTs before the time", part, writes)
		}
	}
	if !time.Now().Before(due) {
		t.Fatal("SETUP: the first two calls took longer than the time they had")
	}
	if n := cache.FirstLoginLaneStatsSnapshot().SharedTakenOver - before.SharedTakenOver; n != 1 {
		t.Fatalf("RED: %d answers taken over while the type is missing, want 1", n)
	}

	e.flexArrives()
	time.Sleep(time.Until(due))
	if _, writes := e.call(h1WidgetGVR, "part-3"); writes != 1 {
		t.Errorf("RED: the type arrived with a write that is due, and part 3 sent %d POSTs, want 1", writes)
	}
	now := cache.FirstLoginLaneStatsSnapshot()
	if n := now.SharedTakenOver - before.SharedTakenOver; n != 1 {
		t.Errorf("RED: part 3 took the answer from before the type arrived (%d taken over, want 1)", n)
	}
}

// c. The type arrives while the first widget computes and the second one waits for it. The
// first answer is refused as changed, and the second widget computes for itself.
//
// The RESTAction is that of TestNestedTypeMissing_InstalledWhileTheAnswerIsComputed: its stage
// "gone" is where the computation is held, after the look ahead for writes.
func TestFirstLoginShare_MissingType_ItArrivesDuringTheComputation(t *testing.T) {
	gone := w943Get("gone", "/api/v1/namespaces/team/configmaps/not-there", "todo")
	gone["continueOnError"], gone["errorKey"] = true, "goneError"
	wait := w943Resolve("middle", w943RAs+w943Middle, "todo")
	wait["dependsOn"].(map[string]any)["iterator"] = w943Items
	e := w943Setup(t, w943RA(w943Outer, w943Get("todo", w943Todo, ""), gone, wait),
		w943RA(w943Middle, w943Resolve("flex", nestedFlexPath, "")), w943Writer(w943Inner),
		w943Panel("part-1", w943Outer), w943Panel("part-2", w943Outer))
	e.apply(nestedFlexes, nestedFlex(w943Inner))
	wsJob(t, n1882Alice.user, n1882Alice.groups)
	before := cache.FirstLoginLaneStatsSnapshot()

	waits := make(chan struct{})
	t.Cleanup(cache.SetShareWaitHookForTest(sync.OnceFunc(func() { close(waits) })))
	second := make(chan string, 1) // how part 2 was answered
	var fired atomic.Bool
	t.Cleanup(restactionsapi.SetDefiniteNotFoundCheckHookForTest(func(string) {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		go func() {
			defer close(second) // also if the call ends the test
			outcome, _ := e.call(h1WidgetGVR, "part-2")
			second <- outcome
		}()
		i1126WaitFor(t, w943Wait, "SETUP: part 2 to wait for part 1", func() bool {
			select {
			case <-waits:
				return true
			default:
				return false
			}
		})
		e.flexArrives()
	}))
	e.call(h1WidgetGVR, "part-1")
	if !fired.Load() {
		t.Fatal("SETUP: the type didn't arrive during the computation")
	}
	select {
	case outcome := <-second:
		if outcome != "cold" {
			t.Errorf("RED: part 2 was answered %q, want an answer that it computed", outcome)
		}
	case <-time.After(w943Wait):
		t.Fatalf("RED: part 2 still waits %s after part 1 has ended", w943Wait)
	}
	now := cache.FirstLoginLaneStatsSnapshot()
	if n := now.SharedRefusedChanged - before.SharedRefusedChanged; n != 1 {
		t.Errorf("RED: %d answers refused as changed, want the one of part 1: %+v", n, now)
	}
	if n := now.SharedTakenOver - before.SharedTakenOver; n != 0 {
		t.Errorf("RED: %d answers taken over, want none: the type arrived meanwhile", n)
	}
	// Part 2 looked ahead by itself, after the install: it knows that the RESTAction may write.
	key, _ := e.lookup(h1WidgetGVR, "part-2")
	if _, why := cache.ResolvedCache().GetReportingMiss(key); why.Miss != cache.LookupDeclined || why.Decline != cache.DeclineDeclaredWrite {
		t.Errorf("RED: the store says %+v of part 2, want declined for a declared write", why)
	}
}
