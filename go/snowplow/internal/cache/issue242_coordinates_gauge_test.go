// issue242_coordinates_gauge_test.go — #242: the coordinates gauge is the number of
// buckets in the forward index, and none of them is empty, also after records and
// strips of the same coordinates at the same time (leaveBucket, dropDeadBucket).

package cache

import (
	"context"
	"sync"
	"testing"
)

func TestIssue242_GaugeIsExactAfterConcurrentRecordsAndStrips(t *testing.T) {
	d := newTestDepTracker(t, 0)
	gvr := gvrCompositions()

	const goroutines = 24
	const iters = 40
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			key := "L1_" + itoa(g)
			for i := 0; i < iters; i++ {
				// Shared coordinates (one bucket, many keys) and unique ones (new buckets).
				d.Record(context.Background(), key, gvr, "ns", "shared"+itoa(i%8))
				d.Record(context.Background(), key, gvr, "ns", "uniq"+itoa(g)+"_"+itoa(i))
				if i%5 == g%5 {
					d.RemoveL1Key(key)
				}
			}
		}(g)
	}
	wg.Wait()

	live, empty := int64(0), 0
	d.forward.Range(func(_, v any) bool {
		if v.(*keySet).count.Load() == 0 {
			empty++
		} else {
			live++
		}
		return true
	})
	if live == 0 {
		t.Fatal("HARNESS: nothing left to count")
	}
	if got := d.Stats().Coordinates; empty != 0 || got != live {
		t.Fatalf("RED #242: coordinates=%d, buckets in use %d, empty ones %d", got, live, empty)
	}
}
