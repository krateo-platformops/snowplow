## 2026-12-26: a stage that forwards the caller's token is not sent when nobody called (#1870)

A stage with `exportJwt: true` forwards the token of the person who asked. In background work (the warm-up, the seeds, the renewals) there is no such person. The stage then presented snowplow's own token to the server it calls or, where that work had none, went out without a token.

- Such a stage is no longer sent in background work. Its `errorKey` gets a `401` that says so; the other stages run.
- An answer that lacks the stage is never stored, an older stored one goes away, and no further warm-up round starts because of it.
- Snowplow uses its own token for its calls to itself. Such a `/call` says so with `X-Snowplow-No-Caller: 1`, and its stages that forward a caller's token aren't sent. A call to itself for which there is no token isn't sent either.
- A person's own call is unchanged.

The DEBUG line `stage not sent: it needs a caller's token` names the stage, the reason and the kind of work.
