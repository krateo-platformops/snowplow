package cache

// spec_answer_1334_test.go — #1334: an answer kept with an object is that object's, and
// no other's.

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestIssue1334_Answer_IsTheObjectsOwn(t *testing.T) {
	rw, idx, stop := newIndexerBackedWatcher(t, compositionGVR)
	defer stop()
	ctx := context.Background()
	version := func(rv string, yes bool) *unstructured.Unstructured {
		u := makeComposition("ns", "a", "K")
		u.SetResourceVersion(rv)
		if err := unstructured.SetNestedField(u.Object, yes, "spec", "yes"); err != nil {
			t.Fatal(err)
		}
		return u
	}
	store := func(u *unstructured.Unstructured) {
		b, err := newBytesObject(u)
		if err != nil {
			t.Fatal(err)
		}
		if err := idx.Add(b); err != nil {
			t.Fatal(err)
		}
	}
	asked := 0
	ask := func(obj map[string]any) bool {
		asked++
		yes, _, _ := unstructured.NestedBool(obj, "spec", "yes")
		return yes
	}
	held := func() (bool, bool) { return rw.HeldSpecAnswer(ctx, RESTActionPages, compositionGVR, "ns", "a", ask) }
	of := func(ctx context.Context, u *unstructured.Unstructured) bool {
		return rw.SpecAnswerOf(ctx, RESTActionPages, compositionGVR, u.Object, ask)
	}

	if _, ok := held(); ok {
		t.Fatal("RED: an object that isn't in memory has an answer")
	}
	for i, want := range []bool{true, false, true} { // each edit turns the answer round
		v := version(string(rune('1'+i)), want)
		store(v)
		asked = 0
		for range 5 {
			if yes, ok := held(); !ok || yes != want {
				t.Fatalf("RED: version %d: answer %v (held %v), want %v", i+1, yes, ok, want)
			}
			if yes := of(ctx, v); yes != want {
				t.Fatalf("RED: version %d as read: answer %v, want %v", i+1, yes, want)
			}
		}
		if asked != 1 {
			t.Fatalf("RED: version %d was asked %d times, want once", i+1, asked)
		}
	}

	// In memory: version 3, yes. What isn't that object is asked itself and leaves nothing.
	other := version("3", false)
	other.SetUID("uid-other")
	for name, yes := range map[string]bool{
		"an older version":                       of(ctx, version("2", false)),
		"another object of the same name":        of(ctx, other),
		"a dry run's object with the same marks": of(WithInert(ctx), version("3", false)),
		"a dry run's object without any marks":   of(WithInert(ctx), &unstructured.Unstructured{Object: map[string]any{}}),
	} {
		if yes {
			t.Errorf("RED: %s got the answer of the object in memory", name)
		}
	}
	if yes, ok := held(); !ok || !yes {
		t.Fatal("RED: another object's answer was kept with the one in memory")
	}

	// The other question about the same object has its own answer.
	if rw.SpecAnswerOf(ctx, WidgetPages, compositionGVR, version("3", true).Object, func(map[string]any) bool { return false }) {
		t.Fatal("RED: one question got the answer of the other")
	}
	if yes, ok := (*ResourceWatcher)(nil).HeldSpecAnswer(ctx, WidgetPages, compositionGVR, "ns", "a", ask); yes || ok {
		t.Fatal("RED: an answer without a watcher")
	}
}
