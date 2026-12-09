// put_decline_metrics.go — #1699: how often the Put gate declines a resolve, by
// reason, and what the resolves it declined for reading the clock cost.
//
// WHY. A cell whose filters read the clock (`now`) is never stored (reason
// reads_clock), so every read of it resolves. That trades cache hits for
// correctness; the share of reads it touches and their latency are what decide
// whether the trade is cheap (057, bench). Existing counters name only the
// external and UAF declines; none counts reads_clock, and none gives the latency.
//
// SHAPE. One expvar key, snowplow_put_declines, a map[string]int64:
//
//	<reason>_total              declines by the verdict's closed reason set
//	reads_clock_resolve_count   reads_clock declines whose resolve latency was recorded
//	reads_clock_resolve_ns_sum  their summed resolve latency (ns); mean = sum / count
//	reads_clock_resolve_ns_max  the slowest one (ns)
//
// A decline is counted at the site that attempted the Put (NotePutDecline), once
// per resolve, never for an inert (dry-run) resolve (#443). The latency is the
// time since the resolve's Put-gate sink was installed (the resolve's start).
// Metadata only: a reason label and a duration.
//
// The family is NOT a refresher family: the snowplow_refresher_ prefix stays
// reserved for the C7 tag-derived families (metrics.go).

package cache

import (
	"context"
	"expvar"
	"sync"
	"sync/atomic"
	"time"
)

// PutDeclineReasons is the closed set the counter reports, in export order.
var PutDeclineReasons = []PutReason{
	PutReasonDeclaredWrite, PutReasonStageError, PutReasonExternal, PutReasonReadsClock, PutReasonUnobserved,
}

var (
	putDeclinesByReason = make([]atomic.Uint64, len(PutDeclineReasons)) // PutDeclineReasons order

	readsClockResolveCount atomic.Uint64
	readsClockResolveNs    atomic.Uint64
	readsClockResolveMaxNs atomic.Uint64
)

// NotePutDecline records that a Put site declined v. ext is the resolve's
// ExternalTouchedSink (its start time prices a reads_clock resolve). A verdict
// that stores, and an inert resolve, count nothing. Every site that attempts a
// verdict-gated Put calls it on a decline.
func NotePutDecline(ctx context.Context, v PutVerdict, ext *ExternalTouchedSink) {
	if v.Store() || Inert(ctx) {
		return
	}
	for i, r := range PutDeclineReasons {
		if r == v.Reason() {
			putDeclinesByReason[i].Add(1)
			break
		}
	}
	if v.Reason() == PutReasonReadsClock && ext != nil && !ext.startedAt.IsZero() {
		ns := uint64(time.Since(ext.startedAt))
		readsClockResolveCount.Add(1)
		readsClockResolveNs.Add(ns)
		for {
			cur := readsClockResolveMaxNs.Load()
			if ns <= cur || readsClockResolveMaxNs.CompareAndSwap(cur, ns) {
				break
			}
		}
	}
}

// PutDeclineStats is the expvar map.
func PutDeclineStats() map[string]int64 {
	out := make(map[string]int64, len(PutDeclineReasons)+3)
	for i, r := range PutDeclineReasons {
		out[string(r)+"_total"] = int64(putDeclinesByReason[i].Load())
	}
	out["reads_clock_resolve_count"] = int64(readsClockResolveCount.Load())
	out["reads_clock_resolve_ns_sum"] = int64(readsClockResolveNs.Load())
	out["reads_clock_resolve_ns_max"] = int64(readsClockResolveMaxNs.Load())
	return out
}

// PutDeclineCountForTest reads one reason's count. TEST-ONLY.
func PutDeclineCountForTest(r PutReason) uint64 {
	for i, pr := range PutDeclineReasons {
		if pr == r {
			return putDeclinesByReason[i].Load()
		}
	}
	return 0
}

var putDeclineExpvarOnce sync.Once

func init() {
	// CFG-1: under CACHE_ENABLED=false there is no L1 Put to decline.
	if Disabled() {
		return
	}
	registerPutDeclineExpvar()
}

func registerPutDeclineExpvar() {
	putDeclineExpvarOnce.Do(func() {
		expvar.Publish("snowplow_put_declines", expvar.Func(func() any { return PutDeclineStats() }))
	})
}

// RegisterPutDeclineExpvarForTest forces registration under tests that flip
// CACHE_ENABLED after init(). Production callers MUST NOT use it.
func RegisterPutDeclineExpvarForTest() { registerPutDeclineExpvar() }
