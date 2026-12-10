package dispatchers

// prewarm_ref_extras_prune_1794_test.go — the re-review rulings on #1794
// (N1 ownership set with cascade, N2 no prune after a degraded resolve, N3 deep
// pages own their children, no-extras walks own nothing).
//
// Not t.Parallel(): the harness reassigns package vars.

import (
	"context"
	"reflect"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// n1794Seeds is "EUR,USD" style: the currencies of the seed entries of `name`.
func n1794Seeds(f *e1792Fixture, name string) string {
	return strings.Join(r1794Currencies(f, name), ",")
}

func n1794Update(t *testing.T, f *e1792Fixture, name string, build func() *unstructured.Unstructured) {
	t.Helper()
	b2Update(t, f.env, h643WidgetGVR, name, func(u *unstructured.Unstructured) { *u = *build() })
}

const (
	n1794P = "n1794-p"
	n1794C = "n1794-c"
	n1794A = "n1794-a"
	n1794B = "n1794-b"
	n1794T = "n1794-t"
)

// root -> P{EUR}, P{USD}; P -> C (no extras of its own); P and C declare currency.
func n1794VariantTree(rootRefs ...map[string]any) []*unstructured.Unstructured {
	return []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, rootRefs...),
		e1792Panel(n1794P, []any{"currency"}, e1792Ref("c", n1794C, nil)),
		e1792Panel(n1794C, []any{"currency"}),
	}
}

// N1 — each variant of P is walked separately; the seed entries of C inherited
// from both survive a re-walk (a prune owned by P's coordinate left only USD).
func TestReview1794_N1_EveryVariantOfAParentKeepsItsInheritedChildren(t *testing.T) {
	f := e1792SetupObjs(t, n1794VariantTree(
		e1792Ref("p-eur", n1794P, r1794Cur("EUR")),
		e1792Ref("p-usd", n1794P, r1794Cur("USD")),
	))
	for pass := 1; pass <= 2; pass++ {
		if got := n1794Seeds(f, n1794C); got != "EUR,USD" {
			t.Fatalf("#1794 N1 RED: after walk %d the seed set of %s = %q, want EUR,USD", pass, n1794C, got)
		}
		r1794Rewalk(t, f)
	}
	if got := n1794Seeds(f, n1794C); got != "EUR,USD" {
		t.Fatalf("#1794 N1 RED: after the re-walks the seed set of %s = %q, want EUR,USD", n1794C, got)
	}
}

// N1 — a child listed by two parents stays while either one lists it.
func TestReview1794_N1_AChildListedByTwoParentsStaysWhileEitherListsIt(t *testing.T) {
	withT := func(name string) *unstructured.Unstructured {
		return e1792Panel(name, nil, e1792Ref("t", n1794T, r1794Cur("EUR")))
	}
	withoutT := func(name string) *unstructured.Unstructured { return e1792Panel(name, nil) }
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", n1794A, nil), e1792Ref("b", n1794B, nil)),
		withT(n1794A), withT(n1794B),
		e1792Panel(n1794T, []any{"currency"}),
	})
	if got := n1794Seeds(f, n1794T); got != "EUR" {
		t.Fatalf("PRECONDITION: seed set = %q, want EUR", got)
	}
	navOrder := func() int {
		for _, e := range f.env.deps.navHarv.snapshot() {
			if e.Name == n1794T {
				return e.NavOrder
			}
		}
		return -1
	}
	before := navOrder()
	n1794Update(t, f, n1794A, func() *unstructured.Unstructured { return withoutT(n1794A) })
	r1794Rewalk(t, f)
	if got := navOrder(); got != before {
		t.Fatalf("#1794 N1 RED: the entry of %s was removed and harvested again (nav order %d -> %d) though %s lists it throughout", n1794T, before, got, n1794B)
	}
	if got := n1794Seeds(f, n1794T); got != "EUR" {
		t.Fatalf("#1794 N1 RED: %s dropped from the seed set while %s still lists it: %q", n1794T, n1794B, got)
	}
	n1794Update(t, f, n1794B, func() *unstructured.Unstructured { return withoutT(n1794B) })
	r1794Rewalk(t, f)
	if got := n1794Seeds(f, n1794T); got != "" {
		t.Fatalf("#1794 N1 RED: %s stays in the seed set after neither parent lists it: %q", n1794T, got)
	}
}

// N1 — removal cascades: a removed entry stops owning what it owned.
func TestReview1794_N1_RemovingAParentVariantCascadesToItsChildren(t *testing.T) {
	f := e1792SetupObjs(t, n1794VariantTree(
		e1792Ref("p-eur", n1794P, r1794Cur("EUR")),
		e1792Ref("p-usd", n1794P, r1794Cur("USD")),
	))
	n1794Update(t, f, e1792Root, func() *unstructured.Unstructured {
		return e1792Panel(e1792Root, nil, e1792Ref("p-eur", n1794P, r1794Cur("EUR")))
	})
	r1794Rewalk(t, f)
	if got := n1794Seeds(f, n1794P); got != "EUR" {
		t.Fatalf("#1794 N1 RED: seed set of %s = %q, want EUR (USD no longer listed)", n1794P, got)
	}
	if got := n1794Seeds(f, n1794C); got != "EUR" {
		t.Fatalf("#1794 N1 RED: seed set of %s = %q, want EUR (the USD variant of its parent is gone)", n1794C, got)
	}
}

// N2 — a ref that turns into a #1564 failure entry is a degraded resolve: it
// prunes nothing.
func TestReview1794_N2_AFailureEntryPrunesNothing(t *testing.T) {
	f := e1792SetupObjs(t, n1794VariantTree(
		e1792Ref("p-eur", n1794P, r1794Cur("EUR")),
		e1792Ref("p-usd", n1794P, r1794Cur("USD")),
	))
	n1794Update(t, f, e1792Root, func() *unstructured.Unstructured {
		return e1792Panel(e1792Root, nil,
			e1792Ref("p-eur", n1794P, r1794Cur("EUR")),
			// `slice` is refused: this item resolves to a failure entry.
			e1792Ref("p-usd", n1794P, map[string]any{"currency": "USD", "slice": "x"}),
		)
	})
	r1794Rewalk(t, f)
	if got := n1794Seeds(f, n1794P); got != "EUR,USD" {
		t.Fatalf("#1794 N2 RED: seed set of %s = %q after a degraded resolve, want EUR,USD (nothing pruned)", n1794P, got)
	}
	if got := n1794Seeds(f, n1794C); got != "EUR,USD" {
		t.Fatalf("#1794 N2 RED: seed set of %s = %q after a degraded resolve, want EUR,USD", n1794C, got)
	}
}

// N3 — a deep page owns the children it lists, as the page-1 walk does.
func TestReview1794_N3_DeepPagesOwnAndPruneTheirChildren(t *testing.T) {
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil),
		e1792Panel(n1794T, []any{"currency"}),
	})
	path := "/call?apiVersion=" + h643WidgetGVR.Group + "/" + h643WidgetGVR.Version +
		"&resource=" + h643WidgetGVR.Resource + "&namespace=" + h643NS + "&name=" + n1794T

	// drain runs the real iterateApiRefPages (pages 2 and 3), each page listing
	// the currencies pages[page].
	// The drain job's first page is a live seed entry, as the walk made it.
	f.env.deps.navHarv.harvestNavWidget(f.cr(t, e1792Root), h643WidgetGVR, newPrewarmPagination(5, 1), nil, walkOwner{})
	r1794DrainEnv(t) // once: it takes the package pagination lock
	phase1MaxApiRefPagesForTest = 3
	drain := func(pages map[int][]string) {
		paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
			return objects.Result{Unstructured: f.cr(t, e1792Root), GVR: h643WidgetGVR}
		}
		paginationResolvePageFn = func(_ context.Context, o widgets.ResolveOptions) (*unstructured.Unstructured, error) {
			page := nonRBACSensitivePageEnvelope(h643NS, e1792Root, o.Page, o.Page < 3)
			var items []any
			for _, c := range pages[o.Page] {
				items = append(items, map[string]any{"id": "x-" + c, "path": path, "verb": "GET", "allowed": true,
					"extras": map[string]any{"currency": c}})
			}
			page.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)["items"] = items
			return page, nil
		}
		w := newPhase1Walker(f.env.deps.saRC, h643NS)
		w.navWidgetHarvester = f.env.deps.navHarv
		iterateApiRefPages(s966SACtx(f.env), w, f.cr(t, e1792Root), h643WidgetGVR,
			fakePage1Driven(), 1, newPrewarmPagination(5, 1), nil, f.env.deps.authnNS)
	}

	drain(map[int][]string{2: {"EUR", "USD"}, 3: {"EUR"}})
	if got := n1794Seeds(f, n1794T); got != "EUR,USD" {
		t.Fatalf("PRECONDITION: seed set after the first drain = %q, want EUR,USD", got)
	}
	// USD is gone from page 2; EUR moved: still listed by page 3 only.
	drain(map[int][]string{2: {}, 3: {"EUR"}})
	if got := n1794Seeds(f, n1794T); got != "EUR" {
		t.Fatalf("#1794 N3 RED: seed set after USD left page 2 = %q, want EUR", got)
	}
	// Neither page lists EUR any more.
	drain(map[int][]string{2: {}, 3: {}})
	if got := n1794Seeds(f, n1794T); got != "" {
		t.Fatalf("#1794 N3 RED: seed set after no page lists the child = %q, want none", got)
	}
}

// No-extras: an entry that carries no extras has no owner, whatever walked it.
func TestReview1794_NoExtrasEntriesHaveNoOwner(t *testing.T) {
	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("plain", e1792Plain, nil)),
		e1792Panel(e1792Plain, nil),
	})
	h := f.env.deps.navHarv
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for k, e := range h.entries {
		if len(e.Extras) != 0 {
			continue
		}
		n++
		rv := reflect.ValueOf(e)
		for _, field := range []string{"Parent", "Owners"} {
			if v := rv.FieldByName(field); v.IsValid() && !v.IsZero() {
				t.Fatalf("#1794 no-extras RED: the entry %q (no extras) carries %s=%v", k, field, v.Interface())
			}
		}
	}
	if n == 0 {
		t.Fatal("PRECONDITION: no no-extras entry was harvested")
	}
}
