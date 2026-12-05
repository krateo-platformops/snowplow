package dispatchers

// build_flight_bench_1646_test.go — #1646: the cost of the join check every
// /call pays (hits included) at the build registry.
//
//	go test -run xxx -bench BenchmarkBuildFlight -cpu 1,4,8 ./internal/handlers/dispatchers/
//
// DistinctKeys: each goroutine joins its own key (production: 1,000 users, no
// flight in progress). SameKey: every goroutine joins one key with no flight.
// SameKeyInFlight: one key is in flight (a leader holds it) and every goroutine
// takes the join check against it with an already-expired ctx (the cost of the
// check and the wake path, never a wait).

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
)

func BenchmarkBuildFlight_JoinCheck_DistinctKeys(b *testing.B) {
	resetBuildFlightForTest()
	ctx := context.Background()
	var id atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		key := "bench-key-" + strconv.FormatInt(id.Add(1), 10)
		for pb.Next() {
			joinBuild(ctx, key, true)
		}
	})
}

func BenchmarkBuildFlight_JoinCheck_SameKey(b *testing.B) {
	resetBuildFlightForTest()
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			joinBuild(ctx, "bench-shared-key", true)
		}
	})
}

func BenchmarkBuildFlight_JoinCheck_SameKeyInFlight(b *testing.B) {
	resetBuildFlightForTest()
	end, _ := beginBuild("bench-inflight-key")
	defer end()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			joinBuild(ctx, "bench-inflight-key", true)
		}
	})
}

func BenchmarkBuildFlight_BeginEnd_DistinctKeys(b *testing.B) {
	resetBuildFlightForTest()
	var id atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		key := "bench-lead-" + strconv.FormatInt(id.Add(1), 10)
		for pb.Next() {
			end, _ := beginBuild(key)
			end()
		}
	})
}
