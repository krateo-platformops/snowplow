## 2026-12-24 — a token that can't be judged at the moment gets 503

`/refreshes` and the browser telemetry intake answer `503` with `Retry-After` when snowplow can't tell whether a token still counts. Ask again; it says nothing about the person. `/debug/*` asks the apiserver instead and answers `503` only if that fails too. `/call`, `/health` and `/readyz` never answer it.

Counter: `snowplow_sign_in_unknown_total`, on `/debug/vars` and OTLP. It should stay at 0 (`howto/operating.md`).
