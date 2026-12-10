package dispatchers

// prewarm_ref_extras_cycles_1794_test.go — the fifth review of #1794: ownership
// is a graph, and an entry no root reaches is removed, cycles included.

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	c1794A = "c1794-a"
	c1794B = "c1794-b"
)

func c1794Walk(t *testing.T, objs []*unstructured.Unstructured, after func(f *e1792Fixture)) *e1792Fixture {
	t.Helper()
	f := e1792SetupObjs(t, objs)
	if got := n1794Seeds(f, c1794A); got != "EUR" {
		t.Fatalf("PRECONDITION: seed set of %s = %q, want EUR", c1794A, got)
	}
	after(f)
	return f
}

func c1794DropA(t *testing.T, f *e1792Fixture) {
	t.Helper()
	n1794Update(t, f, e1792Root, func() *unstructured.Unstructured { return e1792Panel(e1792Root, nil) })
	r1794Rewalk(t, f)
}

// A lists B and B lists A: the root dropping A removes both.
func TestReview1794_C1_ATwoEntryCycleIsRemovedWhenTheRootDropsIt(t *testing.T) {
	f := c1794Walk(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", c1794A, r1794Cur("EUR"))),
		e1792Panel(c1794A, []any{"currency"}, e1792Ref("b", c1794B, nil)),
		e1792Panel(c1794B, []any{"currency"}, e1792Ref("a", c1794A, nil)),
	}, func(*e1792Fixture) {})
	if got := n1794Seeds(f, c1794B); got != "EUR" {
		t.Fatalf("PRECONDITION: seed set of %s = %q, want EUR", c1794B, got)
	}
	c1794DropA(t, f)
	if a, b := n1794Seeds(f, c1794A), n1794Seeds(f, c1794B); a != "" || b != "" {
		t.Fatalf("#1794 C1 RED: the cycle survives the root dropping it (%s=%q, %s=%q)", c1794A, a, c1794B, b)
	}
}

// Control: the same tree without the back edge is gone after the drop.
func TestReview1794_C1_ControlWithoutTheBackEdge(t *testing.T) {
	f := c1794Walk(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", c1794A, r1794Cur("EUR"))),
		e1792Panel(c1794A, []any{"currency"}, e1792Ref("b", c1794B, nil)),
		e1792Panel(c1794B, []any{"currency"}),
	}, func(*e1792Fixture) {})
	if got := n1794Seeds(f, c1794B); got != "EUR" {
		t.Fatalf("PRECONDITION: seed set of %s = %q, want EUR", c1794B, got)
	}
	c1794DropA(t, f)
	if a, b := n1794Seeds(f, c1794A), n1794Seeds(f, c1794B); a != "" || b != "" {
		t.Fatalf("#1794 C1 control RED: (%s=%q, %s=%q)", c1794A, a, c1794B, b)
	}
}

// A lists itself.
func TestReview1794_C2_ASelfReferenceIsRemovedWhenTheRootDropsIt(t *testing.T) {
	f := c1794Walk(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", c1794A, r1794Cur("EUR"))),
		e1792Panel(c1794A, []any{"currency"}, e1792Ref("self", c1794A, nil)),
	}, func(*e1792Fixture) {})
	c1794DropA(t, f)
	if a := n1794Seeds(f, c1794A); a != "" {
		t.Fatalf("#1794 C2 RED: the self-referencing entry survives the root dropping it (%q)", a)
	}
}

// Control: no self reference.
func TestReview1794_C2_ControlWithoutTheSelfReference(t *testing.T) {
	f := c1794Walk(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("a", c1794A, r1794Cur("EUR"))),
		e1792Panel(c1794A, []any{"currency"}),
	}, func(*e1792Fixture) {})
	c1794DropA(t, f)
	if a := n1794Seeds(f, c1794A); a != "" {
		t.Fatalf("#1794 C2 control RED: (%q)", a)
	}
}
