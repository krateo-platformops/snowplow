## 2026-11-29 — every log line says which driver produced it (#1260)

Resolve-path WARN and ERROR lines fire on the request path and on background drivers, and
did not say which. Every record now carries a top-level `work_origin`: `customer`,
`refresher`, `cohort-seed`, `prewarm-engine-boot`, `prewarm-path`, `d2-stale-replace`,
`background`, or `unknown` when the context carries no marker. It is stamped once at each
driver's root, through the markers that already exist, and added by the log decorator the way
`trace_id` is, so no call site changed. The resolve span's `source` folds the same value.
Additive: a record that had no field gains one (the no-span byte-identity tests now expect
`work_origin`). Unblocks observability OTEL-14.
