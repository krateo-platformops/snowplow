package cache

// refresh_arm_evicted_test.go — a stream that opens (an arm) while cells of its keys leave
// the store: the arm's own checks can remove a cell that is too old, which is told, and
// then find it absent, which is told by the catch-up. One arm writes at most one frame per
// key (#1325), and none is lost (noteEvictionSentLocked, offerCatchUp).

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func armEvictedKeys(n int) ([]string, map[string]struct{}) {
	keys, armed := make([]string, n), map[string]struct{}{}
	for i := range keys {
		keys[i] = fmt.Sprintf("arm_evicted_%02d", i)
		armed[keys[i]] = struct{}{}
	}
	return keys, armed
}

// Ten frames go out at once and the next one at the pace of evictions, all while the arm
// is open. The catch-up repeats none of them, and takes the others off the slow pace.
func TestArmEvicted_SentOnceAndTheOthersAreNotPaced(t *testing.T) {
	withRefreshLayer(t)
	keys, armed := armEvictedKeys(40)
	st := SubscribeRefreshStream(armed)
	defer st.Unsub()
	for _, k := range keys {
		PublishEviction(k)
	}
	got := map[string]int{}
	for len(got) < 11 { // the 11th was deferred and has been released by the pace
		k, ok := drainOne(t, st.Keys, 10*time.Second)
		if !ok {
			t.Fatalf("PRECONDITION: %d frames came out, want 11", len(got))
		}
		got[k]++
	}
	st.CatchUp(keys)
	// At the pace of evictions (5 per second) the other 29 would take almost 6 seconds.
	until := time.After(2 * time.Second)
	for open := true; open; {
		select {
		case k := <-st.Keys:
			got[k]++
		case <-until:
			open = false
		}
	}
	twice, missing := 0, 0
	for _, k := range keys {
		switch {
		case got[k] == 0:
			missing++
		case got[k] > 1:
			twice++
		}
	}
	if twice != 0 || missing != 0 {
		t.Fatalf("RED: of %d keys %d were told more than once, and %d not within 2 seconds", len(keys), twice, missing)
	}
	// The arm is closed: a later eviction is told as ever.
	PublishEviction(keys[0])
	if k, ok := drainOne(t, st.Keys, 10*time.Second); !ok || k != keys[0] {
		t.Fatalf("RED: an eviction after the arm was not told (got %q, %v)", k, ok)
	}
}

// Under -race: evictions run beside the catch-up. Whoever comes first, each key is told
// once or twice (the catch-up, then a later eviction), and never not at all.
func TestArmEvicted_BesideTheCatchUpNothingIsLost(t *testing.T) {
	withRefreshLayer(t)
	t.Setenv("REFRESH_EVICTION_PUBLISH_RATE_PER_SECOND", "1000")
	for round := range 30 {
		keys, armed := armEvictedKeys(30)
		st := SubscribeRefreshStream(armed)
		for _, k := range keys[:5] { // these leave before the catch-up in every round
			PublishEviction(k)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for _, k := range keys[5:] {
				PublishEviction(k)
			}
		}()
		go func() {
			defer wg.Done()
			st.CatchUp(keys)
		}()
		got := map[string]int{}
		for len(got) < len(keys) {
			k, ok := drainOne(t, st.Keys, 5*time.Second)
			if !ok {
				t.Fatalf("RED: round %d: %d of %d keys were never told", round, len(keys)-len(got), len(keys))
			}
			got[k]++
		}
		wg.Wait()
		for open := true; open; {
			select {
			case k := <-st.Keys:
				got[k]++
			case <-time.After(60 * time.Millisecond):
				open = false
			}
		}
		st.Unsub()
		for k, n := range got {
			if n > 2 {
				t.Fatalf("RED: round %d: %q was told %d times", round, k, n)
			}
		}
	}
}
