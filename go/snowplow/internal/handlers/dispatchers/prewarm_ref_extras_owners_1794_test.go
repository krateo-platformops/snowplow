package dispatchers

// prewarm_ref_extras_owners_1794_test.go — the third review of #1794: every owner
// key on every entry resolves to a live seed entry, or to a page of one (B1 deep
// page owners, B2 forgetCoordinate).

import (
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var o1794GVR = schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "panels"}

func o1794Widget(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1", "kind": "Panel",
		"metadata": map[string]any{"name": name, "namespace": "ns"},
	}}
}

func o1794Cur(c string) map[string]any { return map[string]any{"currency": c} }

// o1794Key is the harvest key of `name` at (perPage, page) with `extras`.
func o1794Key(name string, perPage, page int, extras map[string]any) string {
	return navWidgetHarvestKey(o1794GVR, "ns", name, perPage, page, extras)
}

func o1794Has(h *navWidgetHarvester, key string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.entries[key]
	return ok
}

// o1794Resolve is the invariant: the base of the owner key is a live entry.
func o1794Resolve(h *navWidgetHarvester) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, e := range h.entries {
		for o := range e.Owners {
			base := o
			if i := strings.LastIndex(o, "@page="); i >= 0 {
				base = o[:i]
			}
			if _, live := h.entries[base]; !live {
				return fmt.Errorf("the entry %q carries the owner key %q, which resolves to no live entry", k, o)
			}
		}
	}
	return nil
}

// B1 — a root owns P{EUR}; P{EUR} at page 1 owns C1; the page-2 owner key owns
// C2. The root drops P{EUR}: C1 and C2 both go.
func TestReview1794_B1_RemovingAParentVariantRemovesTheChildrenOfEveryPage(t *testing.T) {
	h := newNavWidgetHarvester()
	root := o1794Key("root", -1, -1, nil)
	h.harvestNavWidget(o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, "")
	pKey := o1794Key("p", 5, 1, o1794Cur("EUR"))
	h.harvestNavWidget(o1794Widget("p"), o1794GVR, newPrewarmPagination(5, 1), o1794Cur("EUR"), root)
	page1Owner := pKey
	page2Owner := pKey + "@page=2" // what the drain names the owner of page 2 of this entry
	h.harvestNavWidget(o1794Widget("c1"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), page1Owner)
	h.harvestNavWidget(o1794Widget("c2"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), page2Owner)
	c1, c2 := o1794Key("c1", -1, -1, o1794Cur("EUR")), o1794Key("c2", -1, -1, o1794Cur("EUR"))

	// Page-specific: the page-1 walk dropping C1 never removes the page-2 child.
	h.pruneExtrasChildren(page1Owner, map[string]struct{}{})
	if o1794Has(h, c1) || !o1794Has(h, c2) {
		t.Fatalf("PRECONDITION: a page-1 prune must remove only the page-1 child (c1 present=%v, c2 present=%v)", o1794Has(h, c1), o1794Has(h, c2))
	}
	h.harvestNavWidget(o1794Widget("c1"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), page1Owner)

	// The root no longer lists P{EUR}.
	h.pruneExtrasChildren(root, map[string]struct{}{})
	if o1794Has(h, pKey) {
		t.Fatal("PRECONDITION: the parent variant was not removed")
	}
	if o1794Has(h, c1) {
		t.Fatal("#1794 B1 RED: the page-1 child outlives its parent variant")
	}
	if o1794Has(h, c2) {
		t.Fatal("#1794 B1 RED: the page-2 child outlives its parent variant (its owner key names no entry)")
	}
	if err := o1794Resolve(h); err != nil {
		t.Fatalf("#1794 B1 RED: %v", err)
	}
}

// B2 — forgetCoordinate(P) removes P's entries; what they owned goes with them.
func TestReview1794_B2_ForgettingACoordinateCascadesToItsChildren(t *testing.T) {
	h := newNavWidgetHarvester()
	root := o1794Key("root", -1, -1, nil)
	h.harvestNavWidget(o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, "")
	pKey := o1794Key("p", -1, -1, o1794Cur("EUR"))
	h.harvestNavWidget(o1794Widget("p"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), root)
	h.harvestNavWidget(o1794Widget("c"), o1794GVR, unpaginatedPrewarm, o1794Cur("EUR"), pKey)
	c := o1794Key("c", -1, -1, o1794Cur("EUR"))

	if n := h.forgetCoordinate(o1794GVR, "ns", "p"); n != 1 {
		t.Fatalf("PRECONDITION: forgetCoordinate dropped %d entries, want 1", n)
	}
	h.pruneExtrasChildren(root, map[string]struct{}{})
	if o1794Has(h, c) {
		t.Fatal("#1794 B2 RED: the child of a forgotten widget outlives it")
	}
	if err := o1794Resolve(h); err != nil {
		t.Fatalf("#1794 B2 RED: %v", err)
	}
}

// Property: after any sequence of harvests, prunes and forgets, no entry carries
// an owner key that resolves to no live entry.
func TestReview1794_OwnerKeysAlwaysResolveToALiveEntry(t *testing.T) {
	names := []string{"a", "b", "c", "d", "e"}
	curs := []string{"EUR", "USD", "GBP"}
	for seed := int64(1); seed <= 60; seed++ {
		rng := rand.New(rand.NewSource(seed))
		h := newNavWidgetHarvester()
		h.harvestNavWidget(o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, "")
		var log []string
		seen := []string{} // every key ever live, dead ones included
		pickOwner := func() string {
			// an entry key (live, or one that was removed since), optionally as one of its pages
			h.mu.Lock()
			keys := make([]string, 0, len(h.entries))
			for k := range h.entries {
				keys = append(keys, k)
			}
			h.mu.Unlock()
			if len(keys) == 0 {
				return ""
			}
			sortStrings(keys)
			seen = append(seen, keys...)
			k := keys[rng.Intn(len(keys))]
			if rng.Intn(4) == 0 {
				k = seen[rng.Intn(len(seen))]
			}
			if rng.Intn(3) == 0 {
				k += "@page=" + strconv.Itoa(2+rng.Intn(3))
			}
			return k
		}
		for step := 0; step < 80; step++ {
			switch rng.Intn(5) {
			case 0, 1, 2:
				n := names[rng.Intn(len(names))]
				ex := o1794Cur(curs[rng.Intn(len(curs))])
				o := pickOwner()
				log = append(log, fmt.Sprintf("harvest %s %v owner=%q", n, ex, o))
				h.harvestNavWidget(o1794Widget(n), o1794GVR, unpaginatedPrewarm, ex, o)
			case 3:
				o := pickOwner()
				listed := map[string]struct{}{}
				for _, n := range names {
					for _, c := range curs {
						if rng.Intn(2) == 0 {
							listed[o1794Key(n, -1, -1, o1794Cur(c))] = struct{}{}
						}
					}
				}
				log = append(log, fmt.Sprintf("prune owner=%q", o))
				h.pruneExtrasChildren(o, listed)
			case 4:
				n := names[rng.Intn(len(names))]
				log = append(log, "forget "+n)
				h.forgetCoordinate(o1794GVR, "ns", n)
			}
			if err := o1794Resolve(h); err != nil {
				t.Fatalf("#1794 invariant RED (seed %d, step %d): %v\nsequence: %s", seed, step, err, strings.Join(log, "\n  "))
			}
		}
	}
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
