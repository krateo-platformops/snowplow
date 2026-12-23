// issue1883_debug_deps_test.go — #1883: /debug/deps?filter=missing-backing-edges
// must not call a cell broken whose every list was refused to its identity: that
// cell has no backing edge by design. It is counted apart, as nothingToRead, and
// a cell that simply lost its edges is still flagged.
//
// Mutations, each RED here: the filter without the unread check; the filter
// skipping without counting.

package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1883_ACellWithOnlyRefusedListsIsNotMissingAnEdge(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() { cache.ResetDepsForTest(); cache.ResetResolvedCacheForTest() })
	store, d := cache.ResolvedCache(), cache.Deps()
	ra := schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}
	const refused, broken, left = "L1_1883_refused", "L1_1883_broken", "L1_1883_left"
	put := func(key string, note bool) {
		t.Helper()
		ctx := cache.WithL1KeyContext(context.Background(), key)
		d.Record(ctx, key, ra, "krateo-system", "some-ra")
		if note {
			cache.NoteUnreadList(ctx, key, depsBackingGVR(), "krateo-system")
		}
		if !store.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`), Inputs: depsWidgetInputs(key)}, store.CaptureGen(key)) {
			t.Fatalf("PRE: Put of %s refused", key)
		}
	}
	d.RecordList(context.Background(), left, depsBackingGVR(), "krateo-system") // an earlier resolve's
	put(refused, true)
	put(broken, false)
	put(left, true)

	code, out := driveDebugDeps(t, "filter=missing-backing-edges")
	var fv depsFilterView
	if err := json.Unmarshal([]byte(out), &fv); err != nil || code != http.StatusOK {
		t.Fatalf("status %d, %v: %s", code, err, out)
	}
	if depsSampleHas(fv.Sample, refused) {
		t.Error("RED: a cell whose one list was refused is reported as missing its edge")
	}
	if !depsSampleHas(fv.Sample, broken) || fv.Count != 1 {
		t.Errorf("RED: count=%d sample=%+v, want exactly the cell that lost its edges", fv.Count, fv.Sample)
	}
	if fv.NothingToRead != 1 {
		t.Errorf("RED: nothingToRead=%d, want 1", fv.NothingToRead)
	}
	for key, want := range map[string][2]int{refused: {1, 0}, broken: {0, 0}, left: {1, 1}} {
		var kv depsKeyView
		_, out := driveDebugDeps(t, "key="+key)
		if err := json.Unmarshal([]byte(out), &kv); err != nil {
			t.Fatal(err)
		}
		if kv.UnreadLists != want[0] || kv.UnneededListEdges != want[1] {
			t.Errorf("RED: %s: unreadLists=%d unneededListEdges=%d, want %v", key, kv.UnreadLists, kv.UnneededListEdges, want)
		}
	}
}
