package dispatchers

import "testing"

// A steady pass (every owner lists what it listed before) drops no edge and runs
// no sweep; a removal runs exactly one.
func TestReview1794_S6_ASteadyPassRunsNoSweepARemovalRunsOne(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	root := o1794RootOwner()
	ex := o1794Cur("EUR")
	harvestOwned(h, o1794Widget("p"), o1794GVR, unpaginatedPrewarm, ex, root)
	p := o1794Key("p", -1, -1, ex)
	for i := 0; i < 3; i++ {
		pruneOwned(h, root, map[string]struct{}{p: {}})
	}
	if got := h.sweeps.Load(); got != 0 {
		t.Fatalf("#1794 S6 RED: a steady pass ran %d sweeps", got)
	}
	pruneOwned(h, root, map[string]struct{}{})
	if got := h.sweeps.Load(); got != 1 || o1794Has(h, p) {
		t.Fatalf("#1794 S6 RED: a removal ran %d sweeps, entry present=%v", got, o1794Has(h, p))
	}
}

// A harvest of an extras entry with no owner creates nothing: the roots of the
// seed set are the entries without extras, and an extras entry no walk lists has
// no place in it.
func TestReview1794_S6_AnExtrasEntryWithNoOwnerIsNotCreated(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	harvestOwned(h, o1794Widget("x"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), walkOwner{})
	if o1794Has(h, o1794Key("x", -1, -1, o1794Cur("EUR"))) {
		t.Fatal("#1794 S6 RED: an extras entry with no owner was created")
	}
	if !o1794Has(h, o1794Key("root", -1, -1, nil)) {
		t.Fatal("PRECONDITION: the no-extras root is gone")
	}
}
