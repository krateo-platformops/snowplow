## 2026-12-31: an answer with a read that snowplow does not send because of its path is stored

A read whose rendered path is invalid is not sent, and its stage fails (`InvalidPath`). Such an answer was not stored, so every visit computed it again. The refusal follows from the definition and from what the earlier stages read, so the answer is now stored like any other when every failure in it is of this kind, a denial or a definite NotFound, and a change of either refreshes it.

This holds for a read with `continueOnError` and no `endpointRef`. A jq error, a write, a read of a named endpoint and a failure that can pass (a 5xx, a timeout) keep the answer out of the store as before. What the caller sees (`errorKey`, `X-Snowplow-Stage-Outcomes`) is unchanged. The refresher's line about a declined answer now names the first failure that kept it out.
