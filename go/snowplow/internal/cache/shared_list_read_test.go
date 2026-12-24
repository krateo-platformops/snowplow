package cache

// shared_list_read_test.go — #2018: what a resolve learns from a list that was read once
// for several of its calls. Mutations: any part of NoteFor dropped, or the read's sink
// chained to the resolve's → its line RED.

import (
	"context"
	"reflect"
	"testing"
)

func TestSharedListRead2018_NotesTheNamedNamespaceOnly(t *testing.T) {
	ResetDepsForTest()
	t.Cleanup(ResetDepsForTest)
	whole := DepKey{GVR: c854GVR, Name: listWildcard}
	part := DepKey{GVR: c854GVR, Namespace: "ns-a", Name: listWildcard}

	outer := WithL1KeyContext(context.Background(), "L1_page_2018")
	inner := WithDepGenSink(outer)
	readCtx, read := BeginSharedListRead(inner)
	Deps().RecordList(readCtx, "L1_cell_2018", c854GVR, "")
	noteCopyAge(readCtx, whole, 7)
	noteServedCellBody(readCtx, "L1_cell_2018", 3, 4, whole)
	depGenSinkFromContext(readCtx).edgeDropped.Store(true)

	for _, ctx := range []context.Context{inner, outer} {
		s := depGenSinkFromContext(ctx)
		if len(s.deps) != 0 || len(s.asOf) != 0 || len(s.served) != 0 || s.edgeDropped.Load() {
			t.Fatalf("RED: the shared read itself reached the resolve: deps %v, ages %v, cells %v", s.deps, s.asOf, s.served)
		}
	}

	read.NoteFor(WithInert(inner), c854GVR, "ns-a")
	if s := depGenSinkFromContext(inner); len(s.deps) != 0 {
		t.Fatalf("RED: a dry run noted %v", s.deps)
	}

	read.NoteFor(inner, c854GVR, "ns-a")
	for name, ctx := range map[string]context.Context{"the call's sink": inner, "the page's sink": outer} {
		s := depGenSinkFromContext(ctx)
		if !reflect.DeepEqual(s.deps, []DepKey{part}) {
			t.Errorf("RED: %s has the coordinates %v, want only %v", name, s.deps, part)
		}
		if !reflect.DeepEqual(s.asOf, map[DepKey]uint64{part: 7}) {
			t.Errorf("RED: %s has the ages %v, want 7 for %v", name, s.asOf, part)
		}
		want := []ServedCell{{Key: "L1_cell_2018", PutSeq: 3, BodySeq: 4, Covers: []DepKey{part}}}
		if !reflect.DeepEqual(s.served, want) {
			t.Errorf("RED: %s has the cells %v, want %v", name, s.served, want)
		}
		if !s.edgeDropped.Load() {
			t.Errorf("RED: %s does not know that nobody can follow this type", name)
		}
	}

	var none *SharedListRead
	none.NoteFor(outer, c854GVR, "ns-b") // no read: nothing to note
	if s := depGenSinkFromContext(outer); len(s.deps) != 1 {
		t.Errorf("a missing read noted %v", s.deps)
	}
}
