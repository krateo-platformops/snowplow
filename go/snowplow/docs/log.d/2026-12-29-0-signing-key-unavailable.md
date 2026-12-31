## 2026-12-29: the 503 for a missing signing key names no detail

While snowplow can't fetch the token signing key from authn, it answers `503`. The message is always `token signing key unavailable`, so that no client takes an outage for a refusal; status, other fields and headers are unchanged. The detail is in snowplow's log: `auth.key_set_fetch_failed` says what authn answered, as one warning per outage. `auth.signing_key_unavailable` is written per refused request at debug level, and as a warning once per pod; it holds nothing of the token.
