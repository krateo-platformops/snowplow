## 2026-12-26: the dependency records count in the store's memory (#1884)

For every stored answer snowplow records which objects and lists it was read from. These records had a limit on their number (`DEPS_MAX_RECORDS`, 1,000,000 by default), and their memory was not counted.

- They now count in `RESOLVED_CACHE_MAX_BYTES`, together with the answers. A store with the same setting can therefore hold fewer answers than before.
- When the budget is used up, the store evicts the least recently used answers, with their records. An answer that is over the limit on its own is not stored.
- `DEPS_MAX_RECORDS` has no default any more. Set, it is a second limit with the same effect; `max_records` on `snowplow_deps` is 0 without it. `dropped_cap` stays and is always 0.
- Records that belong to no answer the store could evict end with what they are kept for: a refresh of a pinned list takes out those its new answer does not have, and a widget that calls an outside service gives up its own when the rights its key is made of change (`rights_changed` on `snowplow_prewarm_declined_external_retired_total`).
- New on `snowplow_resolved_cache`: `register_records` and `register_bytes`. New log lines, at most one per walk over the store: WARN `cache.memory.full`, with the settings whose limit was reached, and INFO `cache.memory.room_again`.
