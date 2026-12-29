## 2026-12-28: a `/call` can say that an older response of an outside service will do

Snowplow keeps the last good response of a service outside Kubernetes for up to one hour, within the memory that the converted responses already have. A `/call` with `Cache-Control: max-stale` uses it at once and says its age in `Age`; one with `stale-if-error=3600` asks the service and uses the kept one if the service fails. Without these words every read is live. Permissions and cluster data are determined anew for each call.

- A write through snowplow to such a service ends the kept responses of the same endpoint Secret, whatever the service answers. Other copies of snowplow don't hear of it.
- `GET /capabilities` lists `call.olderResponse`. The contract for the page is in `docs/howto-frontend-call-older-response.md`.
- Such requests to a service carry no `baggage` and no `tracestate`.
- Openings of a widget with `krateo.io/external-cache-ttl-seconds` that come while one with the same permissions is computed share its answer, with `Age`. One that finds that a kept response in it has ended meanwhile (a write, a 401 or 403, a new version of the endpoint's Secret) computes its own.
- New counter: `snowplow_external_response_kept_total{outcome}`.
