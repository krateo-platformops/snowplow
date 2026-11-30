## 2026-11-29 — permission-filtered cells lose the 5-minute TTL cap (#1651)

Owner ruling. Cells whose body a `userAccessFilter` narrowed no longer carry a 300 s
`TTLOverride` (`UAF_RESOLVED_TTL_SECONDS`, #118 (d), removed with its chart value) and are no longer
excluded from proactive keep-warm: they take the standard store lifetime and the same keep-warm as
every other identity-bound cell. The cap was an interim bound for "an RBAC change makes the
requester's own view wrong with nothing to evict it"; that is now covered without a clock. A
binding grant or revoke bumps the per-subject sub-generation, a Role or ClusterRole rule edit bumps
it for every subject bound to the role (`onRoleRulesChanged`, bumping when in doubt), a
listed-object change dirties the cell (also on refresh, #1642), and a role edit made before the
bindings index is ready is rotated once at ready (#682), so no UAF cell minted in that boot window
outlives it. The keep-warm exclusion stays for the two other `TTLOverride` users, whose bound is
their freshness mechanism (external-widget TTL, catalog-unservable backstop). The
`snowplow_customer_serves_cold_age_at_expiry_ms` `ttl_class` value `uaf_override` is gone. Added
background work: keep-warm now refreshes these cells; paired throughput is measured in paid run 34
with #1648.
