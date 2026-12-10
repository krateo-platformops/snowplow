package dispatchers

import (
	"fmt"
	"testing"
)

// BenchmarkSteadyPass1794 is one steady pass over a seed set of n extras entries
// in a tree (each entry lists up to 10 children): every walked entry's complete
// descent prunes with the children it lists, and nothing changes. The cost of a
// pass must be linear in n, with no sweep.
func BenchmarkSteadyPass1794(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			h := newNavWidgetHarvester()
			harvestOwned(h, o1794Widget("root"), o1794GVR, unpaginatedPrewarm, nil, walkOwner{})
			ex := o1794Cur("EUR")
			keys := make([]string, n+1)
			keys[0] = o1794Key("root", -1, -1, nil)
			listed := make([]map[string]struct{}, n+1)
			for i := range listed {
				listed[i] = map[string]struct{}{}
			}
			for i := 1; i <= n; i++ {
				parent := (i - 1) / 10
				name := fmt.Sprintf("w%d", i)
				harvestOwned(h, o1794Widget(name), o1794GVR, unpaginatedPrewarm, ex, walkOwner{base: keys[parent], page: 1})
				keys[i] = o1794Key(name, -1, -1, ex)
				listed[parent][keys[i]] = struct{}{}
			}
			b.ResetTimer()
			for it := 0; it < b.N; it++ {
				for i := 0; i <= n; i++ {
					pruneOwned(h, walkOwner{base: keys[i], page: 1}, listed[i])
				}
			}
			b.StopTimer()
			if got := len(h.snapshot()); got != n+1 {
				b.Fatalf("a steady pass changed the seed set: %d entries, want %d", got, n+1)
			}
		})
	}
}
