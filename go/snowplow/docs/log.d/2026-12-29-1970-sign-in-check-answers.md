## 2026-12-29: the question whether a sign-in still stands has an exact answer (#1970)

`GET /refreshes` without a query now says `X-Snowplow-Sign-In: current` when the person's sign-in stands, and only then. Snowplow answers from memory while it follows the Secrets in `AUTHN_NAMESPACE` and holds one of the person's; otherwise it reads the person's own Secrets from the apiserver, within a second, and keeps nothing of them. The status and body of that answer are as before. A token whose one fault is its audience gets the header on its `401 TokenAudienceMismatch`, or the `401 SessionEnded`; it opens nothing.

The other answers have a cause: a person without a session or step-up Secret gets `401 SessionCredentialMissing`, a blocked one whose sign-in is not ended yet `503 SignInBlocked`, and while snowplow can't tell the answer is `503 SignInUnknown`. With live updates switched off the question has the same answers, no idle stream; with the cache off it is `503 SignInUnknown`. Requests with a subscription, `POST /refreshes`, the telemetry intake and `/debug/*` are unchanged.

Counters: `snowplow_sign_in_checks`, by outcome, and `snowplow_sign_in_check_reads`. The answers are in `docs/howto-frontend-live-refresh-sse.md`, section 12.
