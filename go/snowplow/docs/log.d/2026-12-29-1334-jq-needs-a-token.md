## 2026-12-29: POST /jq needs a token

`POST /jq` needs a token, also where the public identity is on (`publicIdentity.enabled`, off by default). A request to it without an `Authorization` header is answered `401`, cause `TokenMissing`, as on `GET /rbac`. Nothing changes for a request with a token, or where the public identity is off.
