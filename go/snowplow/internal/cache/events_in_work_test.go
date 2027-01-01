package cache

import "testing"

// The number up to which every event is finished is the one before the oldest event in work.
func TestEventsInWork_FinishedUpTo(t *testing.T) {
	ResetDepsForTest() // nobody else counts
	t.Cleanup(ResetDepsForTest)
	var w eventsInWork
	start := depEventSeq.Load()
	want := func(when string, n uint64) {
		t.Helper()
		if got := w.finishedUpTo(); got != start+n {
			t.Errorf("RED: %s: finished up to %d, want %d", when, got-start, n)
		}
	}
	want("nothing in work", 0)
	first := w.begin()
	twin := w.begin() // at the same number
	depEventSeq.Add(1)
	want("two in work", 0)
	w.finish(first)
	want("one of the two is over", 0)
	later := w.begin()
	depEventSeq.Add(1)
	want("a later one too", 0)
	w.finish(twin)
	want("only the later one", 1)
	w.finish(later)
	want("all are over", 2)
}
