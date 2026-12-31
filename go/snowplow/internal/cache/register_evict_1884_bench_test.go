package cache

// register_evict_1884_bench_test.go — #1884: how long ONE write holds the store lock when
// it evicts thousands of entries, each with its dependency records. The room is taken away
// before the write, instead of filled by a large one, so that no time is spent on a body.
// It uses nothing that is newer than the change, so that it runs on the version before too.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func BenchmarkRegister1884_OneWriteEvictsMany(b *testing.B) {
	const (
		each    = 34 // records of an entry
		objects = 2000
		body    = 4 << 10
		room    = 24 << 10 // of an entry, body and records, on either version
	)
	gvr := schema.GroupVersionResource{Group: "bench.example.io", Version: "v1", Resource: "gadgets"}
	CompleteRBACSnapshotForTest(b)
	names := make([]string, objects)
	for i := range names {
		names[i] = fmt.Sprintf("object-%d", i)
	}
	for _, entries := range []int{100, 1000, 5000, 20000} {
		b.Run(fmt.Sprintf("entries=%d", entries), func(b *testing.B) {
			var total time.Duration
			evicted := uint64(0)
			for n := 0; n < b.N; n++ {
				ResetDepsForTest()
				c := newResolvedCache(1_000_000, int64(entries*room), time.Hour)
				Deps().SetStore(c)
				for i := 0; i < entries; i++ {
					key := fmt.Sprintf("%064d", i)
					for j := 0; j < each; j++ {
						Deps().Record(context.Background(), key, gvr, "ns", names[(i*each+j)%objects])
					}
					c.put(key, &ResolvedEntry{RawJSON: make([]byte, body)})
				}
				if got := c.Stats(); got.Entries != entries {
					b.Fatalf("HARNESS: %d entries before the write, want %d", got.Entries, entries)
				}
				c.mu.Lock()
				c.maxBytes = 2 * room
				c.mu.Unlock()
				t0 := time.Now()
				c.put("one more", &ResolvedEntry{RawJSON: make([]byte, body)})
				total += time.Since(t0)
				evicted += c.Stats().EvictLRUTotal
			}
			ResetDepsForTest()
			if evicted < uint64(b.N*entries/2) {
				b.Fatalf("HARNESS: %d evictions in %d writes", evicted, b.N)
			}
			b.ReportMetric(float64(total.Microseconds())/1000/float64(b.N), "ms/write")
			b.ReportMetric(float64(total.Microseconds())/float64(evicted), "us/evicted")
			b.ReportMetric(float64(evicted)/float64(b.N), "evicted/write")
		})
	}
}
