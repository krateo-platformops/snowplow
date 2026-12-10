package dispatchers

import (
	"fmt"
	"testing"
)

// BenchmarkSweepUnreachable1794 is the cost of one reachability sweep over a
// seed set of n extras entries (a root with a chain of owners: the worst depth).
func BenchmarkSweepUnreachable1794(b *testing.B) {
	for _, n := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			h := newNavWidgetHarvester()
			harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
			owner := walkOwner{base: o1794Key("root", -1, -1, nil), page: 1}
			for i := 0; i < n; i++ {
				ex := map[string]any{"k": fmt.Sprint(i)}
				name := fmt.Sprintf("w%d", i)
				harvestOwned(h, o1794Widget(name), o1794GVR, unpaginatedPrewarm, ex, owner)
				owner = walkOwner{base: o1794Key(name, -1, -1, ex), page: 1}
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				h.mu.Lock()
				h.sweepUnreachableLocked()
				h.mu.Unlock()
			}
		})
	}
}
