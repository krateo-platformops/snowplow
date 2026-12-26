## 2026-12-24 — the audit record says `session_ended` when a sign-in was ended (#1934)

Snowplow uses the shared audit library v0.31.0 (before: v0.17.0). One value in snowplow's records
changes: a request, or a RESTAction step that writes, refused because the person's sign-in was ended
after the token was issued now has `krateo.audit.denial_reason` = `session_ended`. Before, it had
`session_credential_missing`, because the audit schema allowed `session_ended` on authn's own records
only. A query that counts ended sign-ins must read both values for older records.

A token without an issue time, a moment that cannot be read and a missing credential keep
`session_credential_missing`. The answer to the caller (401 `SessionEnded`) is as before.

`/debug/vars` shows new cells in `snowplow_audit_incomplete_total`: the markers the newer schema
allows in a request writer's record (`approver`, `affected_user_claim`, `audience`). Snowplow's
records do not use them, so they stay 0.
