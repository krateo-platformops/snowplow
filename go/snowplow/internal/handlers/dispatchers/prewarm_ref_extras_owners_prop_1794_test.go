package dispatchers

// prewarm_ref_extras_owners_prop_1794_test.go — the fourth review of #1794:
// ownership compares struct fields (an extras value may hold any characters), an
// extras entry needs a live owner, and the property test checks all three
// invariants.

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// An extras value that looks like the old string encoding of a page owner.
func TestReview1794_F4_AnExtrasValueContainingPageMarkerBreaksNothing(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	root := o1794RootOwner()
	odd := map[string]any{"k": "x@page=3"}
	p := o1794Owner("p", -1, -1, odd, 1)
	harvestOwned(h, o1794Widget("p"), o1794GVR, unpaginatedPrewarm, odd, root)
	harvestOwned(h, o1794Widget("c"), o1794GVR, unpaginatedPrewarm, odd, p)
	c := o1794Key("c", -1, -1, odd)
	if !o1794Has(h, c) {
		t.Fatal("PRECONDITION: the child was not harvested under a live owner")
	}
	pruneOwned(h, root, map[string]struct{}{})
	if o1794Has(h, o1794Key("p", -1, -1, odd)) {
		t.Fatal("PRECONDITION: the parent was not pruned")
	}
	if o1794Has(h, c) {
		t.Fatal("#1794 F4 RED: the child of a pruned parent whose extras value holds the page marker is still there")
	}
	if err := ownersResolve(h); err != nil {
		t.Fatalf("#1794 F4 RED: %v", err)
	}
}

// The reachable shape: a drain job collected before a later walk pruned its
// parent variant, then run. The child has no live owner: it is not created.
func TestReview1794_F4_ADrainAfterItsParentWasPrunedCreatesNoEntry(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	root := o1794RootOwner()
	ex := o1794Cur("EUR")
	harvestOwned(h, o1794Widget("p"), o1794GVR, newPrewarmPagination(5, 1), ex, root)
	job := o1794Owner("p", 5, 1, ex, 2) // collected while the variant was live
	pruneOwned(h, root, map[string]struct{}{})
	if o1794Has(h, o1794Key("p", 5, 1, ex)) {
		t.Fatal("PRECONDITION: the parent variant was not pruned")
	}
	harvestOwned(h, o1794Widget("c"), o1794GVR, unpaginatedPrewarm, ex, job) // the drain runs
	if o1794Has(h, o1794Key("c", -1, -1, ex)) {
		t.Fatal("#1794 F4 RED: the drain created an extras entry that no live owner lists")
	}
	if err := ownersResolve(h); err != nil {
		t.Fatalf("#1794 F4 RED: %v", err)
	}
}

// ---- the property ----------------------------------------------------------

type propModel struct {
	h     *navWidgetHarvester
	lists map[walkOwner]map[string]struct{} // owner -> children its latest complete walk listed
	dead  []walkOwner                       // owners whose entry has been removed
}

func propValue(rng *rand.Rand) string {
	parts := []string{"EUR", "USD", "@", "=", "@page=", "@page=3", "|", "{}", "\"", "x", ""}
	var b strings.Builder
	for i := 0; i < 1+rng.Intn(3); i++ {
		b.WriteString(parts[rng.Intn(len(parts))])
	}
	return b.String()
}

func (m *propModel) liveKeys() []string {
	m.h.mu.Lock()
	defer m.h.mu.Unlock()
	keys := make([]string, 0, len(m.h.entries))
	for k := range m.h.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// extrasEntry is a random live extras-bearing entry.
func (m *propModel) extrasEntry(rng *rand.Rand) (navWidgetEntry, bool) {
	m.h.mu.Lock()
	defer m.h.mu.Unlock()
	var keys []string
	for k, e := range m.h.entries {
		if len(e.Extras) > 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return navWidgetEntry{}, false
	}
	sort.Strings(keys)
	return m.h.entries[keys[rng.Intn(len(keys))]], true
}

// reachesRoot reports whether the entry under key reaches an entry without
// extras through its owners (visited guards the cycles).
func reachesRoot(h *navWidgetHarvester, key string, visited map[string]bool) bool {
	e, ok := h.entries[key]
	if !ok {
		return false
	}
	if len(e.Extras) == 0 {
		return true
	}
	if visited[key] {
		return false
	}
	visited[key] = true
	for o := range e.Owners {
		if reachesRoot(h, o.base, visited) {
			return true
		}
	}
	return false
}

// check asserts the four invariants.
func (m *propModel) check() error {
	if err := ownersResolve(m.h); err != nil { // (a) every owner resolves to a live entry
		return fmt.Errorf("(a) %v", err)
	}
	m.h.mu.Lock()
	defer m.h.mu.Unlock()
	for k, e := range m.h.entries { // (b) no extras entry without an owner
		if len(e.Extras) > 0 && len(e.Owners) == 0 {
			return fmt.Errorf("(b) the extras entry %q has no owner", k)
		}
	}
	// (e) the reverse index equals the index rebuilt from the owner sets, with no
	// empty sets.
	want := map[string]map[string]struct{}{}
	for k, e := range m.h.entries {
		for o := range e.Owners {
			if want[o.base] == nil {
				want[o.base] = map[string]struct{}{}
			}
			want[o.base][k] = struct{}{}
		}
	}
	if len(want) != len(m.h.children) {
		return fmt.Errorf("(e) the index has %d owner bases, the owner sets give %d", len(m.h.children), len(want))
	}
	for base, kids := range m.h.children {
		if len(kids) == 0 {
			return fmt.Errorf("(e) the index holds an empty child set for %q", base)
		}
		if len(kids) != len(want[base]) {
			return fmt.Errorf("(e) the child set of %q has %d entries, the owner sets give %d", base, len(kids), len(want[base]))
		}
		for c := range kids {
			if _, ok := want[base][c]; !ok {
				return fmt.Errorf("(e) the index lists %q under %q, which does not own it", c, base)
			}
		}
	}
	for k, e := range m.h.entries { // (d) every extras entry reaches a root through owners
		if len(e.Extras) > 0 && !reachesRoot(m.h, k, map[string]bool{}) {
			return fmt.Errorf("(d) the extras entry %q reaches no root through its owners", k)
		}
	}
	for o, listed := range m.lists { // (c) a live owner's latest complete walk still lists it
		if _, live := m.h.entries[o.base]; !live {
			delete(m.lists, o) // the walked entry is gone: its listing went with it
			continue
		}
		for k := range listed {
			if _, ok := m.h.entries[k]; !ok {
				return fmt.Errorf("(c) %q was removed while the live owner %q (page %d) still lists it", k, o.base, o.page)
			}
		}
	}
	return nil
}

func TestReview1794_F4_OwnershipInvariantsHoldUnderAnySequence(t *testing.T) {
	names := []string{"a", "b", "c", "d"}
	for seed := int64(1); seed <= 80; seed++ {
		rng := rand.New(rand.NewSource(seed))
		m := &propModel{h: newNavWidgetHarvester(), lists: map[walkOwner]map[string]struct{}{}}
		harvestOwned(m.h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
		var log []string
		pickOwner := func() walkOwner {
			var o walkOwner
			if keys := m.liveKeys(); len(keys) > 0 {
				o = walkOwner{base: keys[rng.Intn(len(keys))], page: 1 + rng.Intn(3)}
			}
			if len(m.dead) > 0 && rng.Intn(5) == 0 {
				o = m.dead[rng.Intn(len(m.dead))]
			}
			return o
		}
		for step := 0; step < 100; step++ {
			switch rng.Intn(6) {
			case 0, 1, 2, 3: // a walk of an owner: it lists some children, then prunes
				o := pickOwner()
				listed := map[string]struct{}{}
				for i := 0; i < rng.Intn(4); i++ {
					n := names[rng.Intn(len(names))]
					ex := map[string]any{"k": propValue(rng)}
					pg := unpaginatedPrewarm
					if rng.Intn(3) == 0 { // a back edge or a self edge: list an entry that is already there
						if e, ok := m.extrasEntry(rng); ok {
							n, ex, pg = e.Name, e.Extras, e.Pagination
						}
					}
					harvestOwned(m.h, o1794Widget(n), o1794GVR, pg, ex, o)
					listed[navWidgetHarvestKey(o1794GVR, "ns", n, pg.PerPage, pg.Page, ex)] = struct{}{}
				}
				log = append(log, fmt.Sprintf("walk owner=%q page=%d lists=%d", o.base, o.page, len(listed)))
				if _, live := m.h.entries[o.base]; live {
					pruneOwned(m.h, o, listed)
					m.lists[o] = listed
				}
			case 4:
				n := names[rng.Intn(len(names))]
				log = append(log, "forget "+n)
				m.h.forgetCoordinate(o1794GVR, "ns", n)
				for _, listed := range m.lists { // an explicit removal of the child itself is no violation of (c)
					for k := range listed {
						if strings.Contains(k, "|ns|"+n+"|") {
							delete(listed, k)
						}
					}
				}
			case 5: // remember an owner that is about to go
				for _, k := range m.liveKeys() {
					m.dead = append(m.dead, walkOwner{base: k, page: 1 + rng.Intn(3)})
				}
			}
			if err := m.check(); err != nil {
				t.Fatalf("#1794 invariant RED (seed %d, step %d): %v\nsequence: %s", seed, step, err, strings.Join(log, "\n  "))
			}
		}
	}
}
