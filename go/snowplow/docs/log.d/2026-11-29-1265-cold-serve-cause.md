## 2026-11-29 — a cold serve names its cause on the response (#1265)

A customer /call served cold now says why: `X-Snowplow-Serve-Cause` (exposed through CORS) carries
the closed cause token beside `X-Snowplow-Serve-Outcome`, set exactly when the outcome is `cold`, and the span
carries it as `snowplow.serve.cold_cause`. `no_cell` is retired: the store records, at the decision that
removes or refuses a cell (a bounded absence ledger, never an unbounded map), why a key has none, so the
cause is `never_stored`, `declined`, `evicted` or `stale_input_resolve`, not a guess. For `expired_ttl` /
`evicted_maxage` the cell's age and TTL class (`store`, `uaf_override`, `other_override`) are recorded as a
bucketed histogram and as span attributes. `first_for_identity` is not provided (it needs an unbounded set).
Attribution only: what is served and cached is unchanged.
