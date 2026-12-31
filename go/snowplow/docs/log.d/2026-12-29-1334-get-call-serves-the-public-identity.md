## 2026-12-29: The public identity is served on GET /call only

With `publicIdentity.enabled` (off by default), a request without an `Authorization` header is served on `GET /call`, the route a public page is read with. Every other route needs a token and answers such a request `401`, cause `TokenMissing`: `POST /call/read`, the `/call` write verbs, `/call/dry-run`, `/export` and `/list` too. A route added later needs a token unless it is opened on purpose. Nothing changes for a request with a token, or where the public identity is off.

A public page's reads must therefore all be `GET /call`. A public page that takes values from the part of the link behind the `#` needs frontend 1.8.250 or later: older ones read them with `POST /call/read`. Without a sign-in, a public page's export buttons, its actions that hand values to the page and its values worked out by `/jq` don't work.
