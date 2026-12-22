// issue1883_put_trigger_test.go — #1883 (#1719 item 3): the accepted refresh Puts
// by trigger. Every accepted refresh Put is in exactly one row, and the rows add up
// to put_total.
//
// Mutations, each RED here: several triggers counted under the first; an unwatched
// kind given a row.

package cache

import (
	"context"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	g1883A = schema.GroupVersionResource{Group: "a1883.io", Version: "v1", Resource: "alerts"}
	g1883B = schema.GroupVersionResource{Group: "a1883.io", Version: "v1", Resource: "incidents"}
)

func store1883(t *testing.T) *ResolvedCacheStore {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	ResetResolvedCacheForTest()
	ResetDepsForTest()
	ResetRefreshCycleForTest()
	t.Cleanup(func() { ResetRefreshCycleForTest(); ResetDepsForTest(); ResetResolvedCacheForTest() })
	CompleteRBACSnapshotForTest(t)
	c := ResolvedCache()
	if c == nil {
		t.Fatal("PRE: resolved cache disabled")
	}
	Deps().SetStore(c)
	return c
}

func entry1883(key, body string) *ResolvedEntry {
	return &ResolvedEntry{RawJSON: []byte(body), Inputs: &ResolvedKeyInputs{CacheEntryClass: "restactions", Name: key}}
}

func TestIssue1883_T1_EveryRefreshPutIsInOneTriggerRow(t *testing.T) {
	c := store1883(t)
	t.Cleanup(SetRefreshPutTriggerWatchedForTest(func(g schema.GroupVersionResource) bool { return g == g1883A || g == g1883B }))
	other := schema.GroupVersionResource{Group: "x1883.io", Version: "v1", Resource: "unwatched"}
	const key = "t1"
	c.PutResolved(fixtureStoreVerdict, key, entry1883(key, `{"n":0}`))
	put := func(body string, trigger ...schema.GroupVersionResource) {
		t.Helper()
		ctx := WithL1KeyContext(WithRefreshTriggerGVRs(context.Background(), trigger), key)
		if out := c.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, key, entry1883(key, body), c.CaptureGen(key)); !out.Stored() {
			t.Fatalf("PRE: refresh Put refused: %v", out)
		}
	}
	put(`{"n":0}`, g1883A)
	put(`{"n":0}`, g1883A)
	put(`{"n":1}`, g1883A)
	put(`{"n":1}`, g1883B)
	put(`{"n":1}`, g1883A, g1883B)
	put(`{"n":2}`)
	put(`{"n":2}`, other)

	want := []RefreshPutTriggerRow{
		{g1883A.String(), 2, 1}, {g1883B.String(), 1, 0},
		{"__none__", 0, 1}, {"__other__", 1, 0}, {"__several__", 1, 0},
	}
	got := RefreshPutTriggerSnapshot()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RED: rows\n got %+v\nwant %+v", got, want)
	}
	var rows, total uint64
	for _, r := range got {
		rows += r.Identical + r.Changed
	}
	for _, n := range refreshCycleStats.puts {
		total += n.Load()
	}
	if rows != total || total != 7 {
		t.Errorf("RED: the rows add up to %d, put_total to %d, want 7", rows, total)
	}
}
