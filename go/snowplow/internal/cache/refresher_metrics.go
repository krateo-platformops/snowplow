// refresher_metrics.go — Ship OBS-1 (0.30.186): expose the refresher
// atomic counters (declared at refresher.go:101-106, snapshotted by
// refresherStatsSnapshot at refresher.go:357) via expvar so /debug/vars
// reports them. Read-only — zero new populate paths, zero changes to
// the queue / handler / processOne hot path.
//
// PRIOR ART
//
//   - internal/handlers/dispatchers/phase1_pip_metrics.go:94-127 —
//     established expvar.Publish + expvar.Func + sync.Once idiom for
//     dispatcher-side counters.
//   - internal/cache/cohort_gate_memo_metrics.go:99 — established
//     pattern for an expvar.Func that walks live runtime state at
//     scrape time (here: r.queue.Len() and the snapshot atomics).
//
// REGISTRATION TIMING
//
// init() runs at process start before main, gated by Disabled() so
// the keys do NOT appear under CACHE_ENABLED=false (transparent-
// fallback contract — project_cache_off_is_transparent_fallback).
// expvar.Func is lazy: it reads refresherSingleton() at scrape time,
// so registration is safe even when the refresher pool has not been
// started yet (the singleton is constructed by the first caller; a
// pre-start scrape simply returns zero counters from the freshly
// allocated struct).
//
// COST PER SCRAPE
//
// Eight atomic.Uint64.Load + one workqueue.Len() (which takes the
// queue's internal RWMutex briefly). Scrape rate is ~every 10-60s
// from prometheus / the tester poller; the 1.0× per-/call hot path
// is unchanged (no populate amplification, per
// feedback_refresher_populate_amplification).

package cache

import (
	"expvar"
	"sync"
)

// refresherMetricsOnce guards expvar.Publish so the registration runs
// at most once per process even if both init() and the test helper
// invoke registerRefresherMetrics. expvar.Publish panics on duplicate
// key; sync.Once prevents that.
var refresherMetricsOnce sync.Once

func init() {
	// CFG-1 mirror (same gate as the other cache-side expvar publishers):
	// under CACHE_ENABLED=false the refresher does not run and these
	// counters MUST NOT be registered.
	if Disabled() {
		return
	}
	registerRefresherMetrics()
}

// registerRefresherMetrics performs the expvar.Publish calls for the
// refresher observability keys (incl. the #386 M1 p95_resolve_ms scalar).
// Guarded by refresherMetricsOnce
// so it is safe to call from init() and from RegisterExpvarForTest.
//
// All values are expvar.Func — evaluated lazily at scrape time, so
// there is no per-/call cost and the refresher singleton is read on
// demand (handles the pre-StartRefresher window gracefully).
func registerRefresherMetrics() {
	refresherMetricsOnce.Do(func() {
		// 1.12.6 C7: every closure reads ONE coherent RefresherStatsByStat() map
		// derived from the `stat` tags on refresherStats + RefreshTerminalStats
		// (stats_by_tag.go); none of them constructs the refresher (#203). The
		// KEY strings stay literal on purpose: the C0 structural cache-off guard
		// (e2e/bench/cfg1_probe) derives the CFG-1 key set from literal
		// expvar.Publish arguments, so a computed key would be invisible to it.
		// The two lists cannot drift apart: TestC7_Expvar_PublishesEveryDerivedStat
		// asserts literal set == tag-derived set in both directions, and the
		// literal for each stat is StatFamily.ExpvarKey (counters
		// snowplow_refresher_<stat>_total, gauges snowplow_refresher_<stat>).
		// Per-stat meaning lives on the struct fields and in
		// docs/architecture/observability.md.
		expvar.Publish("snowplow_refresher_enqueue_total", refresherStatFunc("enqueue"))
		expvar.Publish("snowplow_refresher_completed_total", refresherStatFunc("completed"))
		expvar.Publish("snowplow_refresher_failed_total", refresherStatFunc("failed"))
		expvar.Publish("snowplow_refresher_retried_total", refresherStatFunc("retried"))
		expvar.Publish("snowplow_refresher_dropped_total", refresherStatFunc("dropped"))
		expvar.Publish("snowplow_refresher_skipped_no_entry_total", refresherStatFunc("skipped_no_entry"))
		expvar.Publish("snowplow_refresher_skipped_no_handler_total", refresherStatFunc("skipped_no_handler"))
		expvar.Publish("snowplow_refresher_skipped_stage_error_total", refresherStatFunc("skipped_stage_error"))
		expvar.Publish("snowplow_refresher_queue_depth", refresherStatFunc("queue_depth"))
		expvar.Publish("snowplow_refresher_yielded_total", refresherStatFunc("yielded"))
		expvar.Publish("snowplow_refresher_capped_total", refresherStatFunc("capped"))
		expvar.Publish("snowplow_refresher_floored_total", refresherStatFunc("floored"))
		// #765 — the viewed tier (refresher_viewed.go).
		expvar.Publish("snowplow_refresher_viewed_enqueue_total", refresherStatFunc("viewed_enqueue"))
		expvar.Publish("snowplow_refresher_viewed_enqueue_route_dirty_total", refresherStatFunc("viewed_enqueue_route_dirty"))
		expvar.Publish("snowplow_refresher_viewed_enqueue_reroute_in_flight_total", refresherStatFunc("viewed_enqueue_reroute_in_flight"))
		expvar.Publish("snowplow_refresher_viewed_promoted_total", refresherStatFunc("viewed_promoted"))
		expvar.Publish("snowplow_refresher_viewed_dequeued_total", refresherStatFunc("viewed_dequeued"))
		expvar.Publish("snowplow_refresher_viewed_skipped_consumed_total", refresherStatFunc("viewed_skipped_consumed"))
		expvar.Publish("snowplow_refresher_viewed_customer_triggered_total", refresherStatFunc("viewed_customer_triggered"))
		expvar.Publish("snowplow_refresher_viewed_unsubscribed_total", refresherStatFunc("viewed_unsubscribed"))
		expvar.Publish("snowplow_refresher_viewed_queue_depth", refresherStatFunc("viewed_queue_depth"))
		expvar.Publish("snowplow_refresher_deferred_in_flight_total", refresherStatFunc("deferred_in_flight"))
		// Completions by tier and the age of the change a dequeue runs, by
		// side: the counters #1085's run-22 pair compares between its arms.
		expvar.Publish("snowplow_refresher_normal_completed_total", refresherStatFunc("normal_completed"))
		expvar.Publish("snowplow_refresher_viewed_completed_total", refresherStatFunc("viewed_completed"))
		// #1069 — parks of the reserved worker (the viewed reservation).
		expvar.Publish("snowplow_refresher_viewed_reserve_parks_total", refresherStatFunc("viewed_reserve_parks"))
		expvar.Publish("snowplow_refresher_viewed_dirty_age_ms_p95", refresherStatFunc("viewed_dirty_age_ms_p95"))
		expvar.Publish("snowplow_refresher_viewed_dirty_age_ms_max", refresherStatFunc("viewed_dirty_age_ms_max"))
		expvar.Publish("snowplow_refresher_unviewed_dirty_age_ms_p95", refresherStatFunc("unviewed_dirty_age_ms_p95"))
		expvar.Publish("snowplow_refresher_unviewed_dirty_age_ms_max", refresherStatFunc("unviewed_dirty_age_ms_max"))
		expvar.Publish("snowplow_refresher_suppressed_set_total", refresherStatFunc("suppressed_set"))
		expvar.Publish("snowplow_refresher_suppressed_skips_total", refresherStatFunc("suppressed_skips"))
		expvar.Publish("snowplow_refresher_suppressed_keys", refresherStatFunc("suppressed_keys"))
		// #354 P3 — the invalidation→fresh window (dirty_window.go).
		expvar.Publish("snowplow_refresher_parked_ms_total", refresherStatFunc("parked_ms"))
		expvar.Publish("snowplow_refresher_dirty_to_fresh_samples_total", refresherStatFunc("dirty_to_fresh_samples"))
		expvar.Publish("snowplow_refresher_dirty_ended_unfresh_remarked_total", refresherStatFunc("dirty_ended_unfresh_remarked"))
		expvar.Publish("snowplow_refresher_dirty_ended_unfresh_evicted_total", refresherStatFunc("dirty_ended_unfresh_evicted"))
		expvar.Publish("snowplow_refresher_dirty_ended_unfresh_declined_total", refresherStatFunc("dirty_ended_unfresh_declined"))
		expvar.Publish("snowplow_refresher_dirty_ended_unfresh_dropped_total", refresherStatFunc("dirty_ended_unfresh_dropped"))
		expvar.Publish("snowplow_refresher_dirty_to_fresh_ms_p95", refresherStatFunc("dirty_to_fresh_ms_p95"))
		expvar.Publish("snowplow_refresher_dirty_to_fresh_ms_max", refresherStatFunc("dirty_to_fresh_ms_max"))

		// #386 M1 — p95 of the REAL resolve latency (ms). A STANDALONE expvar
		// scalar, published OUTSIDE the snowplow_refresher_ family ON PURPOSE: that
		// family is C7-tagged and auto-mirrored to OTLP, and a snowplow_refresher_-
		// prefixed literal with no tagged source fails the C7 parity guard
		// (c7_stats_parity_test.go). M1 is a DIAGNOSTIC sizing input (#384/#365) that
		// stays expvar-only, so it gets its own name. expvar.Func is lazy — it reads
		// the live P² estimate at scrape time.
		expvar.Publish("snowplow_resolve_latency_p95_ms", expvar.Func(func() any {
			return RefresherP95ResolveMS()
		}))

		// #608 — refresh failures split by the closed (err_class, stage) set,
		// keyed "<err_class>/<stage>". Outside the C7-tagged snowplow_refresher_
		// family on purpose (that prefix is reserved for tag-derived stats);
		// mirrored to OTLP as snowplow_refresh_failed{err_class,stage}. During
		// the #608 defect it would have read forbidden/validate ≈ 50,189.
		expvar.Publish("snowplow_refresh_failed_by_class", expvar.Func(func() any {
			out := map[string]uint64{}
			for _, c := range RefreshFailedByClassSnapshot() {
				out[c.Class+"/"+c.Stage] = c.N
			}
			return out
		}))
	})
}

// refresherStatFunc is the expvar.Func for one derived refresher stat.
func refresherStatFunc(stat string) expvar.Func {
	return expvar.Func(func() any { return RefresherStatsByStat()[stat] })
}

// RegisterRefresherMetricsForTest forces refresher expvar registration
// under tests that flip CACHE_ENABLED=true via t.Setenv after init()
// already ran with CACHE_ENABLED unset. Idempotent (sync.Once-guarded).
// Production callers MUST NOT use this function.
func RegisterRefresherMetricsForTest() {
	registerRefresherMetrics()
}
