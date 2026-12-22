package dispatchers

// prewarm_ref_extras_owners_1794_test.go — the third and fourth reviews of #1794:
// every owner on every entry resolves to a live seed entry, or to a page of one
// (B1 deep page owners, B2 forgetCoordinate).

import (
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

// o1794Owner is page `ownerPage` of the walked widget whose first-page entry is
// `name` at (perPage, page) with `extras`.
func o1794Owner(name string, perPage, page int, extras map[string]any, ownerPage int) walkOwner {
	return walkOwner{base: o1794Key(name, perPage, page, extras), page: ownerPage}
}

func o1794RootOwner() walkOwner { return o1794Owner("root", -1, -1, nil, 1) }

func o1794Has(h *navWidgetHarvester, key string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.entries[key]
	return ok
}

// B1 — a root owns P{EUR}; P{EUR} at page 1 owns C1; page 2 of P{EUR} owns C2.
// The root drops P{EUR}: C1 and C2 both go.
func TestReview1794_B1_RemovingAParentVariantRemovesTheChildrenOfEveryPage(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	root := o1794RootOwner()
	ex := o1794Cur("EUR")
	pKey := o1794Key("p", 5, 1, ex)
	harvestOwned(h, o1794Widget("p"), o1794GVR, newPrewarmPagination(5, 1), ex, root)
	page1, page2 := o1794Owner("p", 5, 1, ex, 1), o1794Owner("p", 5, 1, ex, 2)
	harvestOwned(h, o1794Widget("c1"), o1794GVR, unpaginatedPrewarm, ex, page1)
	harvestOwned(h, o1794Widget("c2"), o1794GVR, unpaginatedPrewarm, ex, page2)
	c1, c2 := o1794Key("c1", -1, -1, ex), o1794Key("c2", -1, -1, ex)

	// Page-specific: the page-1 walk dropping C1 never removes the page-2 child.
	pruneOwned(h, page1, map[string]struct{}{})
	if o1794Has(h, c1) || !o1794Has(h, c2) {
		t.Fatalf("PRECONDITION: a page-1 prune must remove only the page-1 child (c1 present=%v, c2 present=%v)", o1794Has(h, c1), o1794Has(h, c2))
	}
	harvestOwned(h, o1794Widget("c1"), o1794GVR, unpaginatedPrewarm, ex, page1)

	pruneOwned(h, root, map[string]struct{}{}) // the root no longer lists P{EUR}
	if o1794Has(h, pKey) {
		t.Fatal("PRECONDITION: the parent variant was not removed")
	}
	if o1794Has(h, c1) {
		t.Fatal("#1794 B1 RED: the page-1 child outlives its parent variant")
	}
	if o1794Has(h, c2) {
		t.Fatal("#1794 B1 RED: the page-2 child outlives its parent variant")
	}
	if err := ownersResolve(h); err != nil {
		t.Fatalf("#1794 B1 RED: %v", err)
	}
}

// B2 — forgetCoordinate(P) removes P's entries; what they owned goes with them.
func TestReview1794_B2_ForgettingACoordinateCascadesToItsChildren(t *testing.T) {
	h := newNavWidgetHarvester()
	harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
	root := o1794RootOwner()
	ex := o1794Cur("EUR")
	harvestOwned(h, o1794Widget("p"), o1794GVR, unpaginatedPrewarm, ex, root)
	harvestOwned(h, o1794Widget("c"), o1794GVR, unpaginatedPrewarm, ex, o1794Owner("p", -1, -1, ex, 1))
	c := o1794Key("c", -1, -1, ex)

	if n := h.forgetCoordinate(o1794GVR, "ns", "p"); n != 1 {
		t.Fatalf("PRECONDITION: forgetCoordinate dropped %d entries, want 1", n)
	}
	pruneOwned(h, root, map[string]struct{}{})
	if o1794Has(h, c) {
		t.Fatal("#1794 B2 RED: the child of a forgotten widget outlives it")
	}
	if err := ownersResolve(h); err != nil {
		t.Fatalf("#1794 B2 RED: %v", err)
	}
}
