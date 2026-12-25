## 2026-12-24: no API server's text and no body in any output (#1684)

The rule of #1684 (an API server's free text is never logged) held for an error that wraps a Status. It did not hold for an error whose text was copied out of a Status with `%s`, and nothing followed a request body.

Changed lines:

- `api stage had per-item errors (continuing)` (DEBUG): the joined text of all item errors is gone. It carries `failed_items` and the `err` of the first failed item.
- `SelfSubjectAccessReviews result` (DEBUG, cache off): the verdict instead of the whole answer, whose reason names a binding, its role and a person.
- `unable to perform SelfSubjectAccessReviews` (ERROR, cache off): `verb`, `group`, `resource` and `namespace` instead of the whole request under `selfCheck`.
- `converting data to JSON` / `YAML` (DEBUG): the body's length and digest instead of its first 128 characters. No route serves it.
- `otel export/sdk error` (WARN): the address and the code of the collector's answer, not its text.
- Eight lines that printed `redact.Err(err)` under `err` use `redact.UpstreamErr(err)`, so an API server's answer is the documented group there too. **A query that reads `err` as a string on these lines must read the group when a Status is behind it:** `prewarm.engine.seed.not_served`, `prewarm.engine.seed.expected_deny`, `prewarm.engine.seed.operational_failure`, `prewarm.seed_loopback_token_unavailable`, `resource ref failed; it is a failure entry in status.resourcesRefs`, `cache.secrets.watch.set_error_handler_failed`, `cache.controller_health.watch.set_error_handler_failed`.
- `prewarm.engine.seed.not_served`, `prewarm.engine.seed.expected_deny` and `prewarm.engine.seed.operational_failure` name the failed step in the new field `stage` (`apiref`, `widget_data`, `resources_refs`, `validate`, `none`): the text that named it is gone when a Status is behind the error. `expected_deny` carries `work_origin` like its neighbours; it said `unknown`.
- `rbac: RESTAction has unresolvable stage(s); ...` (WARN, `GET /rbac` answered 422): `unresolved` lists the `stage` and the `reason` token of each. The `message` is gone from the line: it could be the API server's answer to a discovery read, or a jq error that quotes the data. The caller still gets it.

What a caller receives is unchanged.

`TestLogGuard_NoOutputCarriesAnAPIServersTextOrABody` follows the message of an API server's answer and a body over the whole module to every output. It does not follow the reason or the evaluation error of an access review; the one line that has them is covered by its own test, `TestAccessReview_ItsExplanationIsNotLogged`.
