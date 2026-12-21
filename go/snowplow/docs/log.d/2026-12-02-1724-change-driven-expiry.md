## 2026-12-02 — tracked cache entries no longer expire on a timer (#1724)

An L1 cell whose every input is read through a recorded dependency edge (a TRACKED cell: no bound of its own,
not an external-TTL cell, a complete recorded dependency set, not refresh-suppressed) now has no TTL and no
maximum entry age. It leaves the store only by memory eviction (the LRU sweep, cold cause `evicted_memory`) or by
invalidation (a DELETE of an input, an unrefreshable or stale-derived terminal, a rotated-key orphan drop, cold
cause `evicted`). Untracked cells keep today's bounds. Cache keys are unchanged.

What replaces the timer, so no property relied on expiry silently:
- a missed dirty-mark is found from state: the reaper walk refreshes a tracked cell whose dependency moved
  after its body was resolved with no dirty window open (`missed_mark_healed_total`);
- the reconcile audit walks residency with a cursor, so a lost DELETE is found within `ceil(N / sample)` ticks
  instead of by chance (`reconcile_cursor_*`);
- an edge dropped at `DEPS_MAX_RECORDS` marks the cell untracked, so it keeps the TTL
  (`untracked_incomplete_resident`);
- a key-rotating RBAC event (the per-subject sub-generation flush, the boot-window epoch) drops the cells whose
  recorded identities no longer derive their key (`orphan_drop_total`).

The keep-warm sweep skips a live tracked cell at any age. It is a scheduling change: it does not ship before a
paired throughput bench. The `X-Snowplow-Serve-Cause` header gains the token `evicted_memory`.
