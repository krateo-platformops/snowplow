// issue1883_unread_lists_test.go — #1883: what a cell says about the lists its
// resolve named and does not depend on.
//
//	U1  a note is on the key's own resolve only, reaches the stored entry, and is
//	    replaced by the next Put's; a list another stage DID read is not one.
//	U2  the memo's string form replays onto another key, and only onto it.
//	U3  the gauge: a resident cell that still holds an edge from an earlier
//	    resolve is counted; one without the edge, one that reads the list, and an
//	    evicted one are not.
//
// Mutations, each RED here: the note not copied by putPreamble (U1, U3);
// unreadOnly without the seen check (U1, U3); hasExactEdge replaced by true (U3).

package cache

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func putCtx1883(t *testing.T, c *ResolvedCacheStore, ctx context.Context, key, body string) *ResolvedEntry {
	t.Helper()
	if !c.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, entry1883(key, body), c.CaptureGen(key)) {
		t.Fatalf("PRE: Put of %s refused", key)
	}
	e, ok := c.GetNoTouch(key)
	if !ok {
		t.Fatalf("PRE: %s not resident", key)
	}
	return e
}

func TestIssue1883_U1_TheNoteBelongsToOneResolve(t *testing.T) {
	c := store1883(t)
	outer := WithL1KeyContext(context.Background(), "outer")
	inner := WithL1KeyContext(outer, "inner")
	NoteUnreadList(inner, "inner", g1883A, "ns")
	NoteUnreadList(inner, "outer", g1883B, "")
	NoteUnreadList(inner, "stranger", g1883B, "")
	NoteUnreadList(context.Background(), "inner", g1883B, "")
	if a, b := UnreadLists(inner, "inner"), UnreadLists(outer, "outer"); a != "a1883.io|v1|alerts|ns" || b != "a1883.io|v1|incidents|" {
		t.Fatalf("inner %q outer %q", a, b)
	}
	// One stage was refused the list, another of the same resolve read it.
	NoteUnreadList(inner, "inner", g1883B, "ns")
	Deps().RecordList(inner, "inner", g1883B, "ns")
	if e := putCtx1883(t, c, inner, "inner", `{}`); e.UnreadLists() != 1 {
		t.Errorf("RED: the entry names %d unread lists, want 1 (the one no stage read)", e.UnreadLists())
	}
	if e := putCtx1883(t, c, outer, "outer", `{}`); e.UnreadLists() != 1 {
		t.Errorf("RED: the entry names %d unread lists, want 1", e.UnreadLists())
	}
	if e := putCtx1883(t, c, WithL1KeyContext(context.Background(), "outer"), "outer", `{"n":2}`); e.UnreadLists() != 0 {
		t.Errorf("RED: the next resolve's entry still names %d", e.UnreadLists())
	}
	if n := ((*ResolvedEntry)(nil)).UnreadLists(); n != 0 {
		t.Errorf("nil entry: %d", n)
	}
}

func TestIssue1883_U2_Replay(t *testing.T) {
	store1883(t)
	p := WithL1KeyContext(context.Background(), "producer")
	NoteUnreadList(p, "producer", g1883B, "")
	NoteUnreadList(p, "producer", g1883A, "ns")
	stored := UnreadLists(p, "producer")
	h := WithL1KeyContext(context.Background(), "hitter")
	ReplayUnreadLists(h, "hitter", stored)
	if got := UnreadLists(h, "hitter"); got != stored || stored == "" {
		t.Errorf("RED: replayed %q, stored %q", got, stored)
	}
	ReplayUnreadLists(h, "hitter", "")
	ReplayUnreadLists(h, "hitter", "not|four")
	if got := UnreadLists(h, "hitter"); got != stored {
		t.Errorf("an empty or unknown form changed the note: %q", got)
	}
}

func TestIssue1883_U3_TheGaugeCountsLeftOverEdges(t *testing.T) {
	c := store1883(t)
	resolve := func(key string, read, unread []schema.GroupVersionResource) context.Context {
		ctx := WithL1KeyContext(context.Background(), key)
		for _, g := range read {
			Deps().RecordList(ctx, key, g, "ns")
		}
		for _, g := range unread {
			NoteUnreadList(ctx, key, g, "ns")
		}
		return ctx
	}
	gauge := func() uint64 {
		c.reapPastMaxEntryAge() // recomputes the gauges, as the summary tick does
		return c.Stats().UnneededListEdgeResident
	}
	// Allowed first, refused later, under one key: the edge stays.
	putCtx1883(t, c, resolve("left", []schema.GroupVersionResource{g1883A}, nil), "left", `{"n":1}`)
	if n := gauge(); n != 0 {
		t.Fatalf("PRE: gauge %d before anything was refused", n)
	}
	left := putCtx1883(t, c, resolve("left", nil, []schema.GroupVersionResource{g1883A}), "left", `{"n":2}`)
	putCtx1883(t, c, resolve("clean", nil, []schema.GroupVersionResource{g1883A}), "clean", `{}`)
	putCtx1883(t, c, resolve("both", []schema.GroupVersionResource{g1883A}, []schema.GroupVersionResource{g1883A}), "both", `{}`)
	if n := gauge(); n != 1 {
		t.Errorf("RED: gauge %d, want 1: only \"left\" holds an edge its body does not depend on", n)
	}
	if n := UnneededListEdges("left", left); n != 1 {
		t.Errorf("RED: UnneededListEdges = %d, want 1", n)
	}
	ResetDepsForTest()
	if n := gauge(); n != 0 {
		t.Errorf("RED: gauge %d with no edge left", n)
	}
}
