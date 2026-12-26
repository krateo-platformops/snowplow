// store_lock_1887_bench_test.go — #1887: what the store's one mutex holds, at
// production size. It uses only API the base has too, so the same file measures
// both. ns/op is single-threaded: the whole operation, of which the lock hold is
// the larger part. p999-ns and max-ns are per operation: the hold no average shows.

package cache

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const b1887Cells = 100_000

func b1887Fill(b *testing.B, n int) (*ResolvedCacheStore, []string) {
	b.Helper()
	b.Setenv("CACHE_ENABLED", "true")
	b.Setenv("RESOLVED_CACHE_ENABLED", "true")
	CompleteRBACSnapshotForTest(b)
	ResetDepsForTest()
	b.Cleanup(ResetDepsForTest)
	c := newResolvedCache(n, 1<<40, time.Hour)
	Deps().SetStore(c)
	keys := make([]string, n)
	for i := range keys {
		keys[i] = b1887Put(c, i)
	}
	return c, keys
}

// b1887Put stores cell i the way a widget is stored: a body and six edges.
func b1887Put(c *ResolvedCacheStore, i int) string {
	in := &ResolvedKeyInputs{CacheEntryClass: "widgets", Name: fmt.Sprint(i)}
	key := ComputeKey(*in)
	for e := 0; e < 6; e++ {
		Deps().Record(context.Background(), key, schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r"}, "ns", fmt.Sprint((i+e*7919)%50_000))
	}
	c.put(key, &ResolvedEntry{RawJSON: make([]byte, 3500), Inputs: in})
	return key
}

func b1887Timed(b *testing.B, f func(i int)) {
	b.Helper()
	took := make([]int64, b.N)
	b.ResetTimer()
	for i := range took {
		t0 := time.Now()
		f(i)
		took[i] = time.Since(t0).Nanoseconds()
	}
	b.StopTimer()
	slices.Sort(took)
	b.ReportMetric(float64(took[len(took)*999/1000]), "p999-ns")
	b.ReportMetric(float64(took[len(took)-1]), "max-ns")
}

// A customer hit anywhere in a full store.
func BenchmarkStore1887_Hit(b *testing.B) {
	c, keys := b1887Fill(b, b1887Cells)
	b1887Timed(b, func(i int) { c.Get(keys[i*7919%len(keys)]) })
}

// Hits from every core: the contended case.
func BenchmarkStore1887_HitParallel(b *testing.B) {
	c, keys := b1887Fill(b, b1887Cells)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i += 7919 {
			c.Get(keys[i%len(keys)])
		}
	})
}

// A new cell into a full store: one eviction each, its six edges included.
func BenchmarkStore1887_PutFull(b *testing.B) {
	c, keys := b1887Fill(b, b1887Cells)
	for _, k := range keys { // every cell was read since it was stored
		c.Get(k)
	}
	b1887Timed(b, func(i int) { b1887Put(c, b1887Cells+i) })
	if c.Len() != b1887Cells {
		b.Fatalf("%d cells", c.Len())
	}
}

// A refresh of a resident cell.
func BenchmarkStore1887_Refresh(b *testing.B) {
	c, keys := b1887Fill(b, b1887Cells)
	b1887Timed(b, func(i int) {
		k := keys[i*7919%len(keys)]
		c.replaceIfGen(context.Background(), k, &ResolvedEntry{RawJSON: make([]byte, 3500), Inputs: &ResolvedKeyInputs{CacheEntryClass: "widgets"}}, c.CaptureGen(k))
	})
}

// A page opening and closing with 110 widgets, the most the 16 KiB subscription of then held.
func BenchmarkStore1887_PageOpensAndCloses(b *testing.B) {
	b.Setenv(envRefreshSSEEnabled, "")
	c, keys := b1887Fill(b, b1887Cells)
	_ = c
	resetRefreshBroadcasterForTest()
	b.Cleanup(resetRefreshBroadcasterForTest)
	b1887Timed(b, func(i int) {
		page := make(map[string]struct{}, 110)
		for w := 0; w < 110; w++ {
			page[keys[(i*110+w)*7919%len(keys)]] = struct{}{}
		}
		SubscribeRefreshStream(page).Unsub()
	})
}

// The hub of run 35e at 1,000 people: 37.5 pages opened (and closed) per second and
// 8.2 frames published per second at its busiest 15 s sample (17 and 0.33 on
// average), 3,270 distinct cells watched. Doubled here.
const (
	b1887Opens  = 75 // per second
	b1887Frames = 17 // per second
	b1887Page   = 100
)

// b1887Watch keeps 1,000 pages of 100 cells open on the first `cells` keys, so every
// watched cell has 20 pages on it, and until the benchmark ends opens and closes
// pages anywhere in the store and publishes frames, at the rates above, or as fast
// as it can when endless is set.
func b1887Watch(b *testing.B, keys []string, cells int, endless bool) {
	b.Helper()
	page := func(from, among int) map[string]struct{} {
		arm := make(map[string]struct{}, b1887Page)
		for w := 0; w < b1887Page; w++ {
			arm[keys[(from*b1887Page+w)*7919%among]] = struct{}{}
		}
		return arm
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		st := SubscribeRefreshStreamAs(StaleSubject(fmt.Sprint("p", i)), page(i, cells))
		b.Cleanup(st.Unsub)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-st.Keys:
				case <-done:
					return
				}
			}
		}()
	}
	every := func(perSecond int, f func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := time.NewTicker(time.Second / time.Duration(perSecond))
			defer tick.Stop()
			for i := 0; ; i++ {
				if endless {
					select {
					case <-done:
						return
					default:
					}
				} else {
					select {
					case <-done:
						return
					case <-tick.C:
					}
				}
				f(i)
			}
		}()
	}
	every(b1887Frames, func(i int) { PublishRefresh(keys[i*7919%cells]) })
	every(b1887Opens, func(i int) {
		SubscribeRefreshStreamAs("visitor", page(i, len(keys))).Unsub()
	})
	b.Cleanup(func() { close(done); wg.Wait() }) // runs first: the streams close after it
}

// b1887Arriving is b1887Timed for operations that arrive 50 µs apart instead of
// back to back: back to back, hardly any would meet a page that opens 75 times a
// second, and the tail would hide it.
func b1887Arriving(b *testing.B, f func(i int)) {
	b.Helper()
	next := time.Now()
	took := make([]int64, b.N)
	for i := range took {
		for next = next.Add(50 * time.Microsecond); time.Now().Before(next); {
		}
		t0 := time.Now()
		f(i)
		took[i] = time.Since(t0).Nanoseconds()
	}
	slices.Sort(took)
	b.ReportMetric(0, "ns/op") // it would be the pause
	b.ReportMetric(float64(took[len(took)/2]), "p50-ns")
	b.ReportMetric(float64(took[len(took)*999/1000]), "p999-ns")
	b.ReportMetric(float64(took[len(took)-1]), "max-ns")
}

func b1887Hub(b *testing.B) {
	b.Helper()
	b.Setenv(envRefreshSSEEnabled, "")
	resetRefreshBroadcasterForTest()
	b.Cleanup(resetRefreshBroadcasterForTest)
}

// The same with 5,000 cells watched and pages opening at run 35e's rate, doubled.
func BenchmarkStore1887_HitWatchedBusyHub(b *testing.B) {
	b1887Hub(b)
	c, keys := b1887Fill(b, b1887Cells)
	b1887Watch(b, keys, 5000, false)
	b1887Arriving(b, func(i int) { c.Get(keys[i*7919%len(keys)]) })
}

func BenchmarkStore1887_PutFullWatchedBusyHub(b *testing.B) {
	b1887Hub(b)
	c, keys := b1887Fill(b, b1887Cells)
	b1887Watch(b, keys, 5000, false)
	b1887Arriving(b, func(i int) { b1887Put(c, b1887Cells+i) })
}

// The same without anybody opening or closing a page: what the watched cells cost by
// themselves, apart from a busy hub.
func BenchmarkStore1887_PutFullWatchedQuietHub(b *testing.B) {
	b1887Hub(b)
	c, keys := b1887Fill(b, b1887Cells)
	for p := 0; p < 1000; p++ {
		arm := make(map[string]struct{}, b1887Page)
		for w := 0; w < b1887Page; w++ {
			arm[keys[(p*b1887Page+w)*7919%5000]] = struct{}{}
		}
		b.Cleanup(SubscribeRefreshStreamAs(StaleSubject(fmt.Sprint("p", p)), arm).Unsub)
	}
	b1887Arriving(b, func(i int) { b1887Put(c, b1887Cells+i) })
}

// No real hub: pages opening and closing in an endless loop.
func BenchmarkStore1887_HitEndlessOpenings(b *testing.B) {
	b1887Hub(b)
	c, keys := b1887Fill(b, b1887Cells)
	b1887Watch(b, keys, 5000, true)
	b1887Timed(b, func(i int) { c.Get(keys[i*7919%len(keys)]) })
}

func BenchmarkStore1887_PutFullEndlessOpenings(b *testing.B) {
	b1887Hub(b)
	c, keys := b1887Fill(b, b1887Cells)
	b1887Watch(b, keys, 5000, true)
	b1887Timed(b, func(i int) { b1887Put(c, b1887Cells+i) })
}

// The rule's worst cases, for their size alone (the base does not look). "nearly":
// 95,000 of the 100,000 cells are watched, all of them older than the others, so the
// first write passes them all (max-ns) and the next 4,999 none. In the other three
// every cell is watched, by 200 people with 500 each. "taken": a newcomer's write finds one at
// once. "nothing": the writer watches as much as anybody, so it looks for nothing.
// "shared": 1,000 more people watch 100 cells each, spread over the others', and the
// writer is one of them, so every cell is somebody's who has no more than the writer:
// the search looks at all of them and the write is not stored. Few operations: run
// with -benchtime 500x.
func BenchmarkStoreAllWatched1887(b *testing.B) {
	for who, writer := range map[string]string{"nearly": "newcomer", "taken": "newcomer", "nothing": "rich0", "shared": "poor0"} {
		b.Run(who, func(b *testing.B) {
			b1887Hub(b)
			c, keys := b1887Fill(b, b1887Cells)
			watch := func(who string, n int, key func(w int) string) {
				arm := make(map[string]struct{}, n)
				for w := 0; w < n; w++ {
					arm[key(w)] = struct{}{}
				}
				b.Cleanup(SubscribeRefreshStreamAs(who, arm).Unsub)
			}
			people := 200
			if who == "nearly" {
				people = 190
			}
			for p := 0; p < people; p++ {
				watch(StaleSubject(fmt.Sprint("rich", p)), 500, func(w int) string { return keys[p*500+w] })
			}
			if who == "shared" {
				for p := 0; p < 1000; p++ {
					watch(StaleSubject(fmt.Sprint("poor", p)), 100, func(w int) string { return keys[w*1000+p] })
				}
			}
			ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: writer}))
			took := make([]int64, b.N)
			b.ResetTimer()
			for i := range took {
				k := fmt.Sprint("new", i)
				e := &ResolvedEntry{RawJSON: make([]byte, 3500), Inputs: &ResolvedKeyInputs{CacheEntryClass: "widgets", Name: k}}
				t0 := time.Now()
				c.putIfGen(ctx, k, e, c.CaptureGen(k))
				took[i] = time.Since(t0).Nanoseconds()
				if who == "taken" { // or the next write would take this one
					b.StopTimer()
					watch(StaleSubject(k), 1, func(int) string { return k })
					b.StartTimer()
				}
			}
			slices.Sort(took)
			b.ReportMetric(float64(took[len(took)/2]), "p50-ns")
			b.ReportMetric(float64(took[len(took)-1]), "max-ns")
		})
	}
}
