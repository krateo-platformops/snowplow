package api

// first_login_share_parked_test.go: a computation that others wait for says when it queues for
// memory (cache/first_login_share.go, SHORT MEMORY), at each of the places where background
// work queues: the nested resolve, the filling of a list, and a filling that somebody else
// leads. The person's request that waits for it goes on.

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestFirstLoginShare_G1_WhoQueuesForMemoryLetsThePersonGoOn(t *testing.T) {
	const gvr = "parked.example/v1, Resource=things"
	fillGateFull := func(t *testing.T) {
		fill710Admission(t)
		fill710SeamCeiling(t, 1000)
		release, _, err := admitContentFillForTest(context.Background(), gvr, 1<<20, fillClassBackground)
		if err != nil {
			t.Fatalf("SETUP: the first filling goes alone: %v", err)
		}
		t.Cleanup(release)
	}
	for name, c := range map[string]struct {
		full  func(t *testing.T)              // somebody else fills the gate
		queue func(ctx context.Context) error // the computation's step, until ctx ends
	}{
		"a nested resolve": {
			full: func(t *testing.T) {
				resetNestedResolveBoundForTest()
				t.Cleanup(resetNestedResolveBoundForTest)
				setRuntimeSeamsForTest(func() int64 { return 1 << 30 }, func() int64 { return 1 << 30 })
				release, err := enterNestedResolveUnit(custTreeCtx())
				if err != nil {
					t.Fatalf("SETUP: %v", err)
				}
				t.Cleanup(release)
			},
			queue: func(ctx context.Context) error {
				release, err := enterNestedResolveUnit(ctx)
				if err == nil {
					release()
				}
				return err
			},
		},
		"the filling of a list": {
			full: fillGateFull,
			queue: func(ctx context.Context) error {
				release, _, err := admitContentFillForTest(ctx, gvr, 1<<20, fillClassBackground)
				if err == nil {
					release()
				}
				return err
			},
		},
		"a filling that somebody else leads": {
			full: fillGateFull,
			queue: func(ctx context.Context) error {
				f := &contentFlight{key: "k", gvr: gvr, done: make(chan struct{}), ticket: newFillTicket(fillClassBackground)}
				f.wait(ctx)
				return ctx.Err()
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("CACHE_ENABLED", "true")
			cache.ObserveLiveIdentity("newbie", []string{"devs"}, time.Now().Add(time.Hour))
			t.Cleanup(cache.ResetLearnedIdentitiesForTest)
			cache.SetFirstLoginLaneOwned(cache.LearnedClassKey("newbie", []string{"devs"}), true)
			share := cache.OpenFirstLoginShare("newbie", []string{"devs"})
			t.Cleanup(share.Close)
			c.full(t)

			lane, cancel := context.WithCancel(bgTreeCtx())
			defer cancel()
			run, first := share.Begin(lane, "k")
			if !first {
				t.Fatal("SETUP: the first who asks computes")
			}
			waits, queued := make(chan bool, 1), make(chan error, 1)
			go func() { waits <- run.Wait(context.Background()) }()
			go func() { queued <- c.queue(run.On(lane)) }()
			select {
			case again := <-waits:
				if !again {
					t.Error("RED: the person is told to compute alone, want to look and begin again")
				}
			case err := <-queued:
				t.Fatalf("SETUP: the computation must queue, it got %v", err)
			case <-time.After(20 * time.Second):
				t.Fatal("RED: the person still waits after 20 seconds")
			}
			if _, first := share.Begin(context.Background(), "k"); !first {
				t.Error("RED: the person's request doesn't compute in its place")
			}
			cancel()
			if err := <-queued; err == nil {
				t.Error("SETUP: the computation was still queueing")
			}
		})
	}
}
