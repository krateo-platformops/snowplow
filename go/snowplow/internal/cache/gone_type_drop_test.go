package cache

import (
	"context"
	"testing"
)

// What the refresher drops is the copy it looked at, of a type that is gone, and nothing else
// (dropContentOfGoneType).
func TestGoneTypeDrop_OnlyThatCopy(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c, d := p3CacheEnv(t), Deps()
	gone, there := gvrGoneType(0, oldGoneType), gvrGoneType(1, oldGoneType)
	d.OnResourceTypeRemoved(gone)
	put := func(in ResolvedKeyInputs) (string, *ResolvedEntry) {
		key, e := ComputeKey(in), &ResolvedEntry{RawJSON: []byte(`{}`), Inputs: &in}
		c.put(key, e)
		return key, e
	}
	ctx := context.Background()
	copyKey, e := put(inputsGoneType(CacheEntryClassApistage, gone))
	pageKey, page := put(inputsGoneType("restactions", gone))
	otherKey, other := put(inputsGoneType(CacheEntryClassApistage, there))
	if c.dropContentOfGoneType(ctx, pageKey, page) || !c.Has(pageKey) {
		t.Error("RED: an answer that is no copy was dropped")
	}
	if c.dropContentOfGoneType(ctx, otherKey, other) || !c.Has(otherKey) {
		t.Error("RED: a copy of a type that is there was dropped")
	}
	_, newer := put(inputsGoneType(CacheEntryClassApistage, gone))
	if c.dropContentOfGoneType(ctx, copyKey, e) || !c.Has(copyKey) {
		t.Error("RED: a copy that was stored meanwhile was dropped")
	}
	if !c.dropContentOfGoneType(ctx, copyKey, newer) || c.Has(copyKey) {
		t.Error("RED: the copy was not dropped")
	}
	if c.dropContentOfGoneType(ctx, copyKey, newer) {
		t.Error("RED: a copy that has left was dropped again")
	}
}
