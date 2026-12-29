package cache

// list_cell_confirming_pass_test.go — the pass that confirms a mismatch is made due by the
// pass that saw it, and by nothing else: no refresher runs here, so passDue shows it.

import "testing"

func TestListCell_OnlyAPassThatSawAMismatchMakesTheNextOneDue(t *testing.T) {
	defer withCleanRefresher(t, 1, 0)()
	rw, c, _ := c854AnchorWith(t, 5, c854Funcs(), nil)
	pass := func() bool { c.passDue.Store(true); c.runDuePass(t.Context()); return c.passDue.Load() }

	if pass() {
		t.Fatal("RED: a pass that saw nothing made another one due")
	}
	c854LostApply(t, rw, c, 2, "")
	if !pass() {
		t.Fatal("RED: a pass saw a mismatch, and the pass that confirms it isn't due")
	}
	c854LostApply(t, rw, c, 2, "") // the same object, lost again: another mismatch of a known one
	if pass() {
		t.Fatal("RED: a pass made another one due for an object that keeps changing: it would go on like that")
	}
	SetGlobal(nil) // now nothing can be compared; what the last pass saw is still noted
	if pass() {
		t.Fatal("RED: a pass that could not look made another one due: it would go on like that")
	}
	SetGlobal(rw)
	if pass() || c.Anchored() {
		t.Fatalf("RED: the second pass that looked must drop the list and end it; anchored=%v", c.Anchored())
	}
}
