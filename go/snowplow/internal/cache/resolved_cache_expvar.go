// resolved_cache_expvar.go — 1.12.4 §7b. expvar exposure for the L1
// resolved-output store's occupancy and lifetime counters.
//
// WHY THIS FILE EXISTS. Every field below already exists on
// ResolvedCacheStats and is already computed by Stats(). Until now the
// ONLY place it went was the periodic `resolved_cache.summary` INFO line
// emitted by startResolvedCacheSummary — and the chart ships
// LOG_LEVEL=warn, which suppresses INFO entirely. So in production the
// numbers that say whether the L1 cache is full, thrashing, or evicting
// were computed every N seconds and then thrown away. This publishes
// them on the surface that is actually readable (/debug/vars, and via
// the OTLP mirror in internal/metrics).
//
// SHAPE. One expvar key, `snowplow_resolved_cache`, returning a
// map[string]int64 keyed by stat name — the same "one counter keyed by
// stat" idiom the OTLP mirror already uses for snowplow_refresher and
// snowplow_crd_discovery, so the two surfaces map 1:1 with no per-stat
// key sprawl at /debug/vars.
//
// NON-CONSTRUCTING. The closure reads resolvedCachePublished (an
// atomic.Pointer written inside resolvedCacheOnce), NOT ResolvedCache(),
// which would lazily build the store, wire the dep tracker and start the
// summary goroutine. A telemetry scrape must never create the thing it
// is measuring. Before the store is built the closure returns an empty
// map rather than zeros, so "not built yet" and "built and empty" are
// distinguishable.
//
// COST. Stats() takes the store's full exclusive mutex (resolved.go
// Stats), not an RLock, and the body is order.Len() plus a handful of
// field reads — microseconds. startResolvedCacheSummary already calls it
// on a timer, so this is not a new class of contention; it is the same
// call on two more read paths. Noted deliberately and NOT "fixed" in
// this release (design §7b / gate §C).
//
// CFG-1 (cache-off compliance, project_cache_off_is_transparent_fallback).
// Under CACHE_ENABLED=false there is no L1 store, so the key MUST NOT be
// registered at all — not registered-with-zeros. The gate is at init()
// time, matching fallthrough_meter_expvar.go, and
// RegisterResolvedCacheExpvarForTest is the sync.Once-guarded seam for
// tests that flip CACHE_ENABLED with t.Setenv after init() already ran.
package cache

import (
	"expvar"
	"sync"
)

// resolvedCacheExpvarOnce guards the Publish call against the
// duplicate-key panic when both init() and the test seam run.
var resolvedCacheExpvarOnce sync.Once

func init() {
	if Disabled() {
		return
	}
	registerResolvedCacheExpvar()
}

// registerResolvedCacheExpvar publishes snowplow_resolved_cache.
// Idempotent (sync.Once), so init() and the test seam can both call it.
func registerResolvedCacheExpvar() {
	resolvedCacheExpvarOnce.Do(func() {
		expvar.Publish("snowplow_resolved_cache", expvar.Func(func() any {
			return ResolvedCacheStatsByStat()
		}))
	})
}

// RegisterResolvedCacheExpvarForTest forces registration under tests
// that flip CACHE_ENABLED=true via t.Setenv after init() already ran
// with the var unset. Idempotent. Production callers MUST NOT use it —
// the init() gate is the authoritative CFG-1 mechanism.
func RegisterResolvedCacheExpvarForTest() {
	registerResolvedCacheExpvar()
}

// ResolvedCacheStatsByStat flattens the live ResolvedCacheStats into the
// `stat -> value` map both the expvar key and the OTLP observable
// callback publish, so the two surfaces cannot drift.
//
// Returns an EMPTY map (not a map of zeros) when the store has not been
// constructed, so a caller can tell "no cache" from "empty cache".
//
// The per-class members are limited to the store/evict totals that
// already exist. Per-class RESIDENT and EXPIRED accounting is only half
// available — ResidentEntries/ResidentBytes are global and EvictTTLTotal
// is global — and adding it means new counters on the Put/evict path,
// which is behaviour-adjacent. Deferred to 1.13.0 (design §7b scope note).
func ResolvedCacheStatsByStat() map[string]int64 {
	c := resolvedCachePublished.Load()
	if c == nil {
		return map[string]int64{}
	}
	return resolvedCacheStatsByStatOf(c.Stats())
}

// resolvedCacheStatsByStatOf is the flattening itself, separated from the
// live-store read so the KEY SET can be derived from a zero value with no
// process-global state (1.12.6 C7 N1: the docs and matrix guards must not
// depend on whether a sibling test left the store published).
func resolvedCacheStatsByStatOf(s ResolvedCacheStats) map[string]int64 {
	out := map[string]int64{
		// occupancy vs its two ceilings
		"entries":     int64(s.Entries),
		"bytes":       s.Bytes,
		"max_entries": int64(s.MaxEntries),
		"max_bytes":   s.MaxBytes,
		// #1884 — the dependency records of the entries, and what they use of
		// max_bytes next to `bytes`, the bodies (register_weight.go).
		"register_records": s.RegisterRecords,
		"register_bytes":   s.RegisterBytes,
		// lifetime effectiveness
		"hit_total":   int64(s.HitTotal),
		"miss_total":  int64(s.MissTotal),
		"store_total": int64(s.StoreTotal),
		// why entries leave — lru means the budget is the binding
		// constraint, ttl means staleness, delete means invalidation
		"evict_lru_total":                 int64(s.EvictLRUTotal),
		"evict_subscribed_total":          int64(s.EvictSubscribedTotal), // #1887
		"room_refused_total":              int64(s.RoomRefusedTotal),     // #1887
		"evict_ttl_total":                 int64(s.EvictTTLTotal),
		"evict_max_age_total":             int64(s.EvictMaxAgeTotal),             // 1.12.6 C5 bounded lifetime
		"evict_no_representative_total":   int64(s.EvictNoRepresentativeTotal),   // #444
		"evict_unstorable_total":          int64(s.EvictUnstorableTotal),         // #1255
		"absence_ledger_overwrites_total": int64(s.AbsenceLedgerOverwritesTotal), // #1265
		"evict_delete_total":              int64(s.EvictDeleteTotal),
		// #345 — #248's resident-suppressed GAUGE (current count, up/down), not a
		// total. Non-zero DURING the UAF-decline-freeze; distinguishes decline-
		// frozen cells from never-yet-refreshed ones. Was computed by the #248
		// reaper every summary tick and thrown away into the LOG_LEVEL=warn-
		// suppressed INFO line; now on /debug/vars + OTLP (rides snowplow_resolved_
		// cache, the Int64ObservableGauge whose ObserveInt64 reports the current
		// value each callback — correct gauge semantics — via metrics.go's range
		// over ResolvedCacheStatsByStat(), OTLP-observed by construction).
		"suppressed_resident": int64(s.SuppressedResident),
		// #315 C4 detector — resident WARM cells past maxEntryAge, un-re-minted
		// (a GAUGE): the AT-RISK population the read-independent pass keeps (C3)
		// rather than cold-evicts, and keeps body-fresh via #316. #378: the
		// refresher terminal re-mints a warm cell it refreshes inside the lead
		// window [maxAge − L, …), L = min(TTL, maxAge/2), so a cell lands here only
		// if no refresh was accepted in its window.
		"warm_past_max_age": int64(s.WarmPastMaxAge),
		// #378 — the warm-cell cap detectors (monotonic). A maxAge evict of a WARM
		// cell on the CUSTOMER read path is a cold navigation of the working set:
		// evict_max_age_warm_customer_total is the owner's P5 trigger. The internal
		// twin is the same evict on the GetNoTouch path. evict_ttl_warm_customer_total
		// is a warm cell whose BODY lapsed under a customer. All three are subsets of
		// evict_max_age_total / evict_ttl_total, which are unchanged.
		"evict_max_age_warm_customer_total": int64(s.EvictMaxAgeWarmCustomerTotal),
		"evict_max_age_warm_internal_total": int64(s.EvictMaxAgeWarmInternalTotal),
		"evict_ttl_warm_customer_total":     int64(s.EvictTTLWarmCustomerTotal),
		// #378 — GAUGE: the oldest BornAt age (s) over warm cells at the last reaper
		// walk. The detectors' scope: a zero above is evidence only once this has
		// exceeded maxEntryAge − L.
		"oldest_warm_born_age_seconds": int64(s.OldestWarmBornAgeSeconds),
		// #378 — refresher-terminal writes that re-minted (reset BornAt). By class:
		// the hand-wired OTLP counter snowplow_resolved_cache_remint_total{class}.
		"remint_total": int64(s.RemintTotal),
		// #496 — in-window refreshes the warmth gate REFUSED (the cell was cold, so
		// it stays reclaimable by the reaper's cold-evict: the #259/#191 bound).
		// Read as a pair with remint_total — see the field doc on
		// ResolvedCacheStore.remintRefusedColdTotal for the truth table.
		"remint_refused_cold_total": int64(s.RemintRefusedColdTotal),
		// #506/#538 — the deadline trigger's MARGINAL enqueues. Read with
		// remint_total (intent vs effect) and only above the
		// oldest_warm_born_age_seconds scope threshold; see the field doc on
		// ResolvedCacheStore.remintDeadlineEnqueuedTotal.
		"remint_deadline_enqueued_total": int64(s.RemintDeadlineEnqueuedTotal),
		// #506/#538 — the DENOMINATOR (a gauge). eligible > 0 with enqueued == 0 is a
		// defect; eligible == 0 means unmeasured, not healthy.
		"warm_in_lead_window": int64(s.WarmInLeadWindow),
		// #1724 change-driven expiry. tracked_resident: resident cells that no
		// timer expires (gauge). untracked_incomplete_resident: cells that kept
		// the TTL because they read a version its CRD dropped, which nobody watches
		// (#1921; gauge; healthy 0). missed_mark_healed_total: refreshes enqueued for a tracked cell whose
		// dependency moved with no dirty window open (a missed dirty-mark found
		// from state). orphan_drop_total: cells dropped at a key-rotating RBAC
		// event. refresh_unread_since_put_total: refresher dequeues of a cell no
		// customer read since its last Put. Memory evictions are evict_lru_total.
		"dep_events_degraded":           int64(s.DepEventsDegraded),
		"tracked_resident":              int64(s.TrackedResident),
		"untracked_incomplete_resident": int64(s.UntrackedIncompleteResident),
		// #1883 — resident cells still holding an edge to a list they were refused
		// or never asked for (a GAUGE, unread_lists.go): each event on that list
		// refreshes them for nothing.
		"unneeded_list_edge_resident": int64(s.UnneededListEdgeResident),
		"missed_mark_healed_total":    int64(s.MissedMarkHealedTotal),
		"orphan_drop_total":           int64(s.OrphanDropTotal),
		// #1724 P2 — the reconcile audit's deterministic cursor over residency.
		"reconcile_cursor_position":      int64(s.ReconcileCursorPosition),
		"reconcile_cursor_size":          int64(s.ReconcileCursorSize),
		"reconcile_cursor_cycles_total":  int64(s.ReconcileCursorCyclesTotal),
		"refresh_unread_since_put_total": int64(s.RefreshUnreadSincePutTotal),
		// #376 — resident WARM cells split by warmth SOURCE (both GAUGES). warm_seeded
		// = boot-prewarmed cells; warm_lastread = cells kept warm by a read-within-TTL
		// lastRead and NOT seeded. Decomposes the warm working set so GetNoTouch's
		// effect is observable: post-fix, warm_lastread on an unbrowsed cluster
		// collapses toward ~0 (internal reads no longer fake lastRead warmth) while
		// warm_seeded holds. Rides snowplow_resolved_cache on OTLP by construction.
		"warm_seeded":   int64(s.WarmSeeded),
		"warm_lastread": int64(s.WarmLastRead),
		// #316 — proactive refreshes ENQUEUED by the read-independent pass (a
		// monotonic total): non-zero DURING a missed-dirty-mark defect the pass is
		// catching, zero if the pass is inert. Read next to snowplow_refresher's
		// completed_total (the refresher's dedup collapses these enqueues).
		"proactive_refresh_total": int64(s.ProactiveRefreshTotal),

		// #578 — lazy LIST-item materialisation. Published as a TRIO; see the
		// ResolvedCacheStats field doc for why a single one of these is not
		// readable on its own.
		"lazy_items_parsed_total": int64(s.LazyItemsParsedTotal),
		"lazy_items_served_total": int64(s.LazyItemsServedTotal),
		"lazy_items_eager_total":  int64(s.LazyItemsEagerTotal),
		// Ship 4a resident region
		"resident_entries":      int64(s.ResidentEntries),
		"resident_bytes":        s.ResidentBytes,
		"max_resident_bytes":    s.MaxResidentBytes,
		"resident_pin_total":    int64(s.ResidentPinTotal),
		"resident_demote_total": int64(s.ResidentDemoteTotal),
		// per-class store/evict — the three classes that carry their own
		// counters today
		"apistage_store_total":       int64(s.ApistageStoreTotal),
		"apistage_evict_total":       int64(s.ApistageEvictTotal),
		"widget_content_store_total": int64(s.WidgetContentStoreTotal),
		"widget_content_evict_total": int64(s.WidgetContentEvictTotal),
		"ra_full_list_store_total":   int64(s.RAFullListStoreTotal),
		"ra_full_list_evict_total":   int64(s.RAFullListEvictTotal),
		// #189 write-side generation guard — refusals of a stale in-flight Put
		// that would have resurrected a DELETE-evicted body.
		"put_refused_generation_moved_total": int64(s.PutRefusedGenerationMovedTotal),
		// #261 case-2 serve-time detector — L1 hits of a cell whose serve-time
		// first-permitting binding's winning subject matched only through an
		// implicit group (system:authenticated / synthetic
		// system:serviceaccounts[:ns]). Not a leak count, and since #1443 not a
		// rotation-gap signal (the key fold reads those groups). Rides both this expvar
		// (snowplow_resolved_cache) and the OTLP RegisterCallback that ranges
		// ResolvedCacheStatsByStat() (metrics.go) — OTLP-observed by construction.
		"serve_missed_rotation_atrisk_implicit_group": int64(s.ServeMissedRotationAtriskImplicitGroup),
		// #354 P3 (C) — customer hits (the hit_total population: one funnel,
		// ResolvedCacheStore.Get) on a cell whose invalidation→fresh window is open,
		// and the max age of such a serve over ~one OTLP export interval (ms). The
		// #354 driver reads them per 1k hits. Scalars: no key, identity or body.
		"stale_served_total":      int64(s.StaleServedTotal),
		"stale_served_age_ms_max": s.StaleServedAgeMSMax,
		// #547 — the KNOWN-STALE detector (known_stale.go). served_total counts
		// the customer hits that delivered a body whose latest dirty mark was NOT
		// closed by an accepted re-Put; it is bumped by those very hits, so it
		// cannot read zero while a frozen card is being reloaded. Flattened per
		// reason of the closed set (KnownStaleReasons) beside the sum, like the
		// refresher's dirty_ended_unfresh_<reason>; the reason-labelled OTLP
		// counter is snowplow_resolved_cache_known_stale_served_total{reason}.
		// resident is a GAUGE. read_through counts substrate reads that took the
		// MISS fall-through instead of the stale cell; revalidation_{fresh,failed}
		// the demand revalidations by outcome.
		"known_stale_served_total":              int64(sumKnownStale(s.KnownStaleServed)),
		"known_stale_resident":                  int64(s.KnownStaleResident),
		"known_stale_read_through_total":        int64(s.KnownStaleReadThroughTotal),
		"known_stale_revalidation_fresh_total":  int64(s.KnownStaleRevalidationFresh),
		"known_stale_revalidation_failed_total": int64(s.KnownStaleRevalidationFailed),
		// team ruling (b): a structurally-permanent suppression skips the
		// revalidation (it could never succeed); the skip is counted here.
		"known_stale_revalidation_skipped_total": int64(s.KnownStaleRevalidationSkip),
	}
	for i, reason := range KnownStaleReasons {
		out["known_stale_served_"+reason+"_total"] = int64(s.KnownStaleServed[i])
	}
	// #740 — reruns an ABSORBED read earned (a read that found the revalidation
	// slot held while the cell was still known-stale), per slot of the closed set;
	// the slot-labelled OTLP counter is
	// snowplow_resolved_cache_known_stale_revalidation_rerun_total{slot}.
	for i, slot := range KnownStaleRevalidationSlots {
		out["known_stale_revalidation_rerun_"+slot+"_total"] = int64(s.KnownStaleRevalidationRerun[i])
	}
	// #354 P3 (E, B3) — warm cells keyed by page / by request extras, per
	// identity-bound class (GAUGES; denominator warm_seeded + warm_lastread).
	for i, suffix := range b3StatSuffix {
		out["warm_keyed_page_"+suffix] = int64(s.WarmKeyedPage[i])
		out["warm_keyed_extras_"+suffix] = int64(s.WarmKeyedExtras[i])
	}
	return out
}

func sumKnownStale(v [knownStaleReasons - 1]uint64) uint64 {
	var n uint64
	for _, x := range v {
		n += x
	}
	return n
}
