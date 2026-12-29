package cache

// refresh_move_evicted_test.go — answers leave the store while an open stream goes over to their
// keys (RefreshStream.Move). The handler writes a frame for each such key once Move has
// returned, which stands for what left before that. What leaves after it is told as ever.

import (
	"sync"
	"testing"
	"time"
)

// Under -race: what leaves beside a Move is told once at most, and what leaves after it always.
func TestMoveEvicted_WhatLeavesAfterAMoveIsTold(t *testing.T) {
	withRefreshLayer(t)
	t.Setenv("REFRESH_EVICTION_PUBLISH_RATE_PER_SECOND", "1000")
	for round := range 20 {
		keys, _ := armEvictedKeys(20)
		st := SubscribeRefreshStream(map[string]struct{}{"move_evicted_before": {}})
		st.CatchUp(nil)
		got, after := map[string]int{}, map[string]int{}
		listen := func(into map[string]int, enough int) {
			for {
				wait := 60 * time.Millisecond
				if len(into) < enough {
					wait = 5 * time.Second
				}
				k, ok := drainOne(t, st.Keys, wait)
				if !ok {
					return
				}
				got[k]++
				into[k]++
			}
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, k := range keys {
				PublishEviction(k)
			}
		}()
		st.Move(keys, []string{"move_evicted_before"})
		wg.Wait()
		listen(map[string]int{}, 0)
		for _, k := range keys {
			PublishEviction(k)
		}
		listen(after, len(keys))
		st.Unsub()
		for _, k := range keys {
			if after[k] == 0 || got[k] > 2 {
				t.Fatalf("RED: round %d: %q was told %d times after the move and %d in all, want once at least and twice at most", round, k, after[k], got[k])
			}
		}
	}
}
