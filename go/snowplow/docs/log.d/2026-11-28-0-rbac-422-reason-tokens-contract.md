## 2026-11-28 — the GET /rbac 422 reason tokens get a machine-readable contract

core-provider switches on `unresolved[].reason` and wants the switch exhaustive, but the
closed set lived in an `internal` package (not importable from another module) and was
restated by hand in the swagger comment and the design doc. It is now published as
[`go/snowplow/api/rbac/unresolved-reasons.json`](../go/snowplow/api/rbac/unresolved-reasons.json)
(token, one-line meaning, `retryable`), generated from the const block with `go generate`
and pinned to it, the swagger `enums` tag and the swagger comment by guard tests in both
directions. No version field: a client pins the file by snowplow tag. `retryable` is true
only for `discoveryFailed`.
