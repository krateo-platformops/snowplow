package cache

// refresh_keeps_event_list_1928_test.go — #1928: the refresh of a shared list that began
// before a reader stored the list as one that follows events must not put its own plain
// copy in its place. The copy is older, and the list would have to be read as a whole
// again after the next change. Mutation: drop the check in replaceIfGenRefresh → RED.

import (
	"context"
	"testing"
)

func TestRefreshKeepsEventList1928(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := cycleEnv(t)
	_, cell, _ := c854AnchorWith(t, 5, c854Funcs(), nil)
	in := ResolvedKeyInputs{CacheEntryClass: CacheEntryClassApistage, Group: c854GVR.Group, Version: c854GVR.Version,
		Resource: c854GVR.Resource, Namespace: "c854"}
	key := ComputeKey(in)
	ctx := WithL1KeyContext(context.Background(), key)
	gen := c.CaptureGen(key) // the refresh begins
	if !c.PutContentIfGen(ctx, key, NewListCellEntry(cell, &in), gen) {
		t.Fatal("PRECONDITION: the reader's list was refused")
	}
	plain := func() *ResolvedEntry { return &ResolvedEntry{RawJSON: []byte(`{"items":[]}`), Inputs: &in} }
	if put := c.replaceIfGenRefresh(ctx, key, plain(), gen); put != PutIdentical {
		t.Errorf("the refresh reports %s, want identical: its reader has everything it read", put)
	}
	if e, ok := c.GetNoTouch(key); !ok || e.ListCell() != cell || !cell.Anchored() {
		t.Fatal("RED: the refresh replaced a list that follows events with its older copy")
	}

	// Control: a list that no longer follows events is replaced.
	cell.Close()
	if put := c.replaceIfGenRefresh(ctx, key, plain(), c.CaptureGen(key)); !put.Stored() {
		t.Fatalf("CONTROL: the refresh was %s", put)
	}
	if e, ok := c.GetNoTouch(key); !ok || e.ListCell() != nil {
		t.Fatal("CONTROL: the list that stopped following events was kept")
	}
}
