## 2026-12-02 — who decided a 401 or 403, and the reseed pass names its driver (#1708)

A line whose `err.status` is 401 or 403 now carries `err.deny_by`: `snowplow` when snowplow
decided the refusal (the per-identity re-gate, the pre-dial deny, the informer's per-identity
RBAC deny, the dispatch RBAC gate) and `apiserver` when the status came from an apiserver or an
upstream. It is derived from the error value, so no call site can mislabel it. `sa_dial` is
unchanged: it is the endpoint the call used, and names a stale SA token only with
`deny_by=apiserver`. The new `work_origin` value `prewarm-reseed` is stamped at the start of the
prewarm engine's reseed pass, so `prewarm.engine.reseed.target_error` no longer reads `unknown`.
Additive.
