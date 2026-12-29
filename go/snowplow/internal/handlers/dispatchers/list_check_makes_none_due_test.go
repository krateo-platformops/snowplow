package dispatchers

// list_check_makes_none_due_test.go — a stored list that follows the informer checks
// itself now and then (cache.ListCell, the comparator pass). Readers make a check due.
// The refresher runs it on a dequeue of the list's own key, and then brings the list up
// to date, which is a read too, but nobody's: it must not make the next check due.
//
// Real: the informer, the store, the refresher's pool and resolveAndPopulateL1. A read is
// made to look dear, so every read that counts makes a check due (small lists are like
// that by themselves, only not every time).

import (
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func checksSoFar() uint64 { return cache.ListCellStatsSnapshot().Passes }

// checksStandStill reports whether no check runs for half a second, within ten.
func checksStandStill() bool {
	last, since := checksSoFar(), time.Now()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if n := checksSoFar(); n != last {
			last, since = n, time.Now()
		} else if time.Since(since) > 500*time.Millisecond {
			return true
		}
	}
	return false
}

// listThatChecksItself is the stored list behind a widget that was opened once, at rest.
func listThatChecksItself(t *testing.T) *cache.ListCell {
	t.Helper()
	t.Cleanup(cache.SetListCellAnchoringForTest(true))
	newStoredListEnv(t, "w-a")
	if !checksStandStill() {
		t.Fatal("RED: the checks don't come to rest after the page was opened")
	}
	for _, k := range cache.ResolvedCache().KeysForTest() {
		if e, ok := cache.ResolvedCache().GetNoTouch(k); ok && e.ListCell().Anchored() {
			e.ListCell().EveryReadMakesAPassDueForTest()
			return e.ListCell()
		}
	}
	t.Fatal("PRECONDITION: no stored list follows the informer")
	return nil
}

func readList(t *testing.T, c *cache.ListCell) {
	t.Helper()
	if _, ok := c.Snapshot(cache.DepGenEpochNow()); !ok {
		t.Fatal("PRECONDITION: the list doesn't serve")
	}
}

// One read, one check, and then none; and so again for the next read.
func TestListCheck_AReadMakesOneCheckDueAndACheckNone(t *testing.T) {
	c := listThatChecksItself(t)
	for i := 1; i <= 3; i++ {
		before, skipped := checksSoFar(), cache.ListCellStatsSnapshot().RefreshSkipped
		readList(t, c)
		still := checksStandStill()
		ran := checksSoFar() - before
		if ran == 0 {
			t.Fatalf("RED: read %d made no check due", i)
		}
		if !still || ran != 1 {
			t.Fatalf("RED: read %d was followed by %d checks (at rest: %v), want 1: a check makes the next one due", i, ran, still)
		}
		if cache.ListCellStatsSnapshot().RefreshSkipped == skipped {
			t.Fatal("PRECONDITION: the refresher didn't bring the list up to date after the check, so nothing was tried")
		}
	}
	if !c.Anchored() {
		t.Fatal("the list was dropped without a reason")
	}
}

// A list that lost a change is found after ONE more read, and not only after a second one:
// the check that sees it first makes the one due that confirms it.
func TestListCheck_ALostChangeIsFoundAfterOneRead(t *testing.T) {
	c := listThatChecksItself(t)
	if !c.CorruptSlotForTest() {
		t.Fatal("PRECONDITION: nothing to corrupt")
	}
	before := checksSoFar()
	readList(t, c)
	for end := time.Now().Add(5 * time.Second); c.Anchored() && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
	}
	if c.Anchored() {
		t.Fatalf("RED: %d checks after one read, and the list that lost a change is still served", checksSoFar()-before)
	}
	if !checksStandStill() {
		t.Fatal("RED: the list was dropped, and the checks go on without a read")
	}
}
