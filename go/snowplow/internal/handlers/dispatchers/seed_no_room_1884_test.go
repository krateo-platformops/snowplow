package dispatchers

// seed_no_room_1884_test.go — #1884: a full store and what is prepared in advance.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// What the engine prepares for the known groups replaces the entry that was unused
// longest, as every write does, whichever limit is full.
func TestSeed1884_PreparingReplacesTheOldestEntry(t *testing.T) {
	for limit, value := range map[string]string{"RESOLVED_CACHE_MAX_ENTRIES": "1", "DEPS_MAX_RECORDS": "40"} {
		t.Run(limit, func(t *testing.T) {
			t.Setenv(limit, value)
			cache.ResetDepsForTest()
			t.Cleanup(cache.ResetDepsForTest)
			quietLoggingE(t)
			a1BuildTwoTenantWatcher(t)
			widgetKey, raKey, handle, _, _ := s394Keys(t)
			h := &s394Harness{widgetKey: widgetKey, raKey: raKey, handle: handle, removeOn: func(int) bool { return false }}
			h.install(t)
			putFixture(handle, "old", &cache.ResolvedEntry{RawJSON: []byte(`{}`)})
			for i := 0; i <= 40; i++ { // made after the write, they evict nothing yet
				cache.Deps().Record(context.Background(), "old", schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r"}, "ns", itoaLine(i))
			}
			if _, there := handle.GetNoTouch("old"); !there {
				t.Fatal("PRECONDITION: the old entry is stored")
			}
			ctx := withCohortSeedContext(context.Background(), s394Cohort(), endpoints.Endpoint{}, nil)
			if err := seedOneRestaction(ctx, s394RARef(), h1NS, seedModeBoot); err != nil {
				t.Fatal(err)
			}
			_, kept := handle.GetNoTouch("old")
			_, prepared := handle.GetNoTouch(raKey)
			if kept || !prepared {
				t.Fatalf("RED: the old entry is there: %v, the prepared one: %v", kept, prepared)
			}
		})
	}
}

// The room for what the engine prepares counts the dependency records, and an entry of
// the mean size includes them.
func TestSeed1884_TheRoomCountsTheRecords(t *testing.T) {
	quietLoggingE(t)
	a1BuildTwoTenantWatcher(t)
	restore := cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 60 }, func() int64 { return 0 })
	t.Cleanup(restore)
	_, _, handle, _, _ := s394Keys(t)
	putFixture(handle, "k", &cache.ResolvedEntry{RawJSON: []byte(`{}`)})
	mem, _, avg := learnedMemoryInputs()
	gvr := schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r"}
	const n = 200
	for i := 0; i < n; i++ {
		cache.Deps().Record(context.Background(), "k", gvr, "ns", itoaLine(i))
	}
	mem2, _, avg2 := learnedMemoryInputs()
	if mem-mem2 < n*100 || avg2 <= avg {
		t.Fatalf("RED: %d records take %d bytes of the room, and the mean entry goes from %d to %d", n, mem-mem2, avg, avg2)
	}
}
