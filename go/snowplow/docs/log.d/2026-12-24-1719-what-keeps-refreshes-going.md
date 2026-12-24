## 2026-12-24 — More counters say what keeps refreshes going (#1719)

A refresh can store the bytes that were already there. `snowplow_refresh_cycle_put_by_trigger`
(#1883) says which type's events ask for such refreshes. These counters say more about the way there. Each
splits a counter that exists, adds up to it, and has a closed set of labels: a reason defined in the
code, or a type snowplow watches.

- **Why a cell is refreshed whatever field changed:** `interest_all_by_reason` and
  `jq_unprovable_by_reason` in `snowplow_deps_list_narrow`. A filter that reads the clock is `jq:now`,
  also for the widgets that take over that result.
- **Why an open page's cell was queued:** a change (`viewed_enqueue_route_dirty`), a tab that opened
  on a waiting cell (`viewed_promoted`), or a change during its refresh
  (`viewed_enqueue_reroute_in_flight`). They count queue entries, so a change during a refresh is in
  the first and in the last.
- **What the comparison of the incremental lists costs:** `pass_ns_total` in
  `snowplow_list_incremental`, next to the number of passes.
- **Which type is replayed without a write:** `snowplow_deps_update_same_rv_by_gvr`.

All of them are in `/debug/vars` and in OpenTelemetry. Nothing reads them to decide anything, and a
hit does no extra work. No existing counter changes its name, labels or value.
