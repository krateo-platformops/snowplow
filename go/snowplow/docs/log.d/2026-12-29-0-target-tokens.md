## 2026-12-29: a stage can present a token made out to the service it calls

New chart value `targetTokens` (`TARGET_TOKENS`), empty by default: nothing changes. For each address in it, a RESTAction stage with `exportJwt: true` presents a token that authn issued for that service (`POST /delegate`), in place of the person's own token.

- The address is the `server-url` of the endpoint: scheme, host and port. snowplow doesn't start on an entry that is not valid.
- Without a token the call isn't sent, and the stage fails under its `errorKey` with a `502`.
- When authn asks to wait (`Retry-After`), only the same person's exchange for the same service waits.
- Such a call follows no redirect, and isn't sent when its endpoint names a proxy.
- New metrics: `snowplow_target_token_exchanges_total{outcome}`, `snowplow_target_token_exchange_ms{outcome}` and `snowplow_caller_token_calls_total`, the calls that carry the caller's own token to other servers while a target is set.

How to set it: `howto/target-tokens.md`.
