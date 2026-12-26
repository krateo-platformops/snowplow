# Browser RUM ingest: `POST /telemetry/v1/traces`

This is for the portal frontend (#1015, acmp X5).

The portal sends its browser RUM spans to **snowplow**, authenticated as the signed-in user. It never sends them to a collector route: the collector stays ClusterIP-only. snowplow keeps only the allowlisted fields, rebuilds the payload, and forwards it to the same OTel collector its own spans go to.

The portal's `krateo.widget.fetch` spans link to snowplow's `Server` spans (#1013) through the W3C `traceparent` the fetch carries.

## Endpoint

| | |
|---|---|
| URL | `<snowplow base URL>/telemetry/v1/traces`: the same base the portal uses for `/call` (on 057: `<origin>/content/telemetry/v1/traces`) |
| Method | `POST` |
| Content type | `application/json`, **OTLP/JSON only** (`@opentelemetry/exporter-trace-otlp-http`). Protobuf (`application/x-protobuf`) gets `415`. Send no `Content-Encoding`. |
| Auth | `Authorization: Bearer <JWT>`, the same header as `/call`. Without a valid one: `401`. When snowplow can't tell at the moment whether the token still counts: `503` with `Retry-After`; the exporter sends the batch again by itself. |
| CORS | The preflight allows `Authorization`, `Content-Type`, `traceparent`, `tracestate` and `baggage` (`snowplowCORSOptions`, every route). |
| Enabled | Only when snowplow's own tracing is on (`OTEL_TRACING_ENABLED`, defaulting to `OTEL_ENABLED`) **and** `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Otherwise the route answers `404` to everyone. |

Exporter configuration, as a sketch:

```js
new OTLPTraceExporter({
  url: `${snowplowBase}/telemetry/v1/traces`,
  headers: { Authorization: `Bearer ${jwt}` },
});
// BatchSpanProcessor: keep maxExportBatchSize <= 512 (the default).
```

## Limits

| limit | value | answer |
|---|---|---|
| body | 512 KiB, with or without `Content-Length` | `413` |
| spans per request | 512 | `413` |
| attributes per span | 64 sent (at most 12 are forwarded, on `krateo.page.ready`; see the allowlist; the rest are dropped) | `413` |
| elements of a list value (`arrayValue`) | 8, plain strings only | the request is accepted; the list is dropped whole and counted |
| resource attributes | 64 | `413` |
| resource spans / scope spans per request | 16 / 64 | `413` |
| a key repeated within any JSON object | refused | `400` |
| requests per user | 1/s sustained, bursts of 10 | `429` with `Retry-After` (seconds) |
| requests in flight per user | 1 | `429` with `Retry-After: 1` |
| decodes in flight, all users | GOMAXPROCS of the pod | `429` with `Retry-After: 1` |
| spans into the collector, all users | 2000/s, bursts of 2048 | `429` with `Retry-After` |

- **Structural limits:** the span, attribute and container caps are enforced *while* the body is decoded. The decoder stops at cap+1, so what a request allocates is set by the caps, not by the shape of the body.
- **Per-user limit:** one user hitting it does not affect another. The browser exporter's default 5 s batching uses about 0.2 requests/s per tab.
- **Repeated keys:** a JSON key that appears twice in one object (a span, a resource, a resource span, a scope span, an attribute or its value) gets `400`. A repeat used to restart the attribute count (#1020 delta D1).
- **What remains, by design** (#1020 delta D2/D3):
  - **Decode slots:** one user can hold at most one of them. But GOMAXPROCS *distinct* authenticated users sending slow bodies together can still hold every slot. That blocks **telemetry only** (others get `429`), never the portal. Each slot is bounded by the server's 10 s read timeout.
  - **Span budget:** the per-user limit counts *requests*, not spans. So a few users at their limit with full 512-span batches can use up the shared 2000 spans/s, and other users' batches get `429` until it refills.
- **Refusal log:** every refusal (400, 413, 415, 429) writes a sampled WARN line `rum.ingest.refused` with the status and the reason. It carries nothing about the caller: no identity reaches a snowplow log line (#1192).

## Allowlist

Everything not listed here is dropped. Nothing is forwarded as sent: the payload is rebuilt from the fields below.

- **Resource:** `service.name` must be exactly `krateo-frontend`. Any other value drops the whole resource's spans. No other resource attribute is forwarded: the forwarded resource carries `service.name=krateo-frontend` only. Scope is set by snowplow to `snowplow/rum-ingest`.
- **Span names:** `krateo.page.load`, `krateo.composition.open`, `krateo.form.submit`, `krateo.page.publish`, `krateo.widget.fetch` ("the first five" below), `krateo.page.ready`, `krateo.agentiko.claim.unbacked`, `krateo.agentiko.a2a`, `krateo.widget.read.loop`, `krateo.live.list.dropped`. A name matches exactly (case, whitespace and suffixes included). Any other name is dropped.
- **Span fields kept:**
  - `traceId`, `spanId`, `parentSpanId`, as hex, the OTLP/JSON encoding;
  - `kind`;
  - `startTimeUnixNano` and `endTimeUnixNano` (the duration);
  - `status.code`. `status.message` is dropped.
  - Events, links and trace state are dropped.
  - A span with a malformed id or time is dropped.
- **Span attributes kept:** the allowlist is per span name. A key is kept only on the spans that list it, and only when its value passes the key's check.

| key | on spans | allowed values |
|---|---|---|
| `http.route` | the first five, `krateo.page.ready`, `krateo.agentiko.a2a`, `krateo.widget.read.loop` and `krateo.live.list.dropped` (not `krateo.agentiko.claim.unbacked`) | on `krateo.widget.fetch`: exactly one of snowplow's registered routes. On the page-level spans, `krateo.page.ready`, `krateo.agentiko.a2a`, `krateo.widget.read.loop` and `krateo.live.list.dropped`: a route **template** (`/compositions/{namespace}/{name}`) that starts with `/`, uses only `A-Z a-z 0-9 / _ . : { } -`, is at most 256 characters, and has no segment of 24 characters or more and no JWT-shaped segment; a query string, fragment or `%`-escape fails the character check. See the contract below. |
| `http.request.method` | the first five and `krateo.agentiko.a2a` | on the first five: `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS` (upper case). On `krateo.agentiko.a2a`: exactly `POST` (`stringValue`). |
| `http.response.status_code` | the first five and `krateo.agentiko.a2a` | an integer from 100 to 599 (`intValue`) |
| `krateo.interaction.abandoned` | `krateo.composition.open`, `krateo.form.submit`, `krateo.page.publish`, `krateo.page.ready` only | exactly `true` (`boolValue`). See below. |
| `krateo.navigation.type` | `krateo.page.ready` only | exactly `hard` or `in-app` (`stringValue`). See below. |
| `krateo.page.widgets` | `krateo.page.ready` only | an integer from 0 to 10000 (`intValue`), forwarded only together with `krateo.page.widgets_errored`. See below. |
| `krateo.page.widgets_errored` | `krateo.page.ready` only | an integer from 0 to 10000 (`intValue`), at most `krateo.page.widgets` on the same span, forwarded only together with it. See below. |
| `krateo.page.incomplete` | `krateo.page.ready` only | exactly `true` (`boolValue`). See below. |
| `krateo.page.app_start_ms`, `krateo.page.routes_ready_ms`, `krateo.page.signed_in_ms` | `krateo.page.ready` only | each an integer from 0 to 600000 (`intValue`). See below. |
| `krateo.page.program_bytes` | `krateo.page.ready` only | an integer from 0 to 100000000 (`intValue`). See below. |
| `krateo.page.program_cached` | `krateo.page.ready` only | `true` or `false` (`boolValue`). See below. |
| `krateo.page.app_version` | `krateo.page.ready` only | a string (`stringValue`) matching `^[0-9]{1,4}(\.[0-9]{1,4}){2}$`. See below. |
| `krateo.live.armed`, `krateo.live.subscribed` | `krateo.live.list.dropped` only | each an integer from 0 to 100000 (`intValue`). See below. |
| `krateo.live.cause` | `krateo.live.list.dropped` only | exactly one of `bytes`, `entries`, `refused` (`stringValue`). See below. |
| `krateo.agentiko.claim.family` | `krateo.agentiko.claim.unbacked` only | a string (`stringValue`) matching `^[a-z][a-z0-9_]{0,31}$`. See below. |
| `krateo.agentiko.claim.outcome` | `krateo.agentiko.claim.unbacked` only | a string (`stringValue`) matching `^[a-z][a-z0-9_]{0,31}$`. See below. |
| `krateo.a2a.method` | `krateo.agentiko.a2a` only | exactly one of `message/stream`, `message/send`, `tasks/get`, `tasks/resubscribe` (`stringValue`). See below. |
| `krateo.read_loop.params` | `krateo.widget.read.loop` only | one list (`arrayValue`) of at most 8 strings (`stringValue`), each matching `^[A-Za-z][A-Za-z0-9_.-]{0,63}$`, sorted, each once; it may be empty. Kept whole or dropped whole. See below. |
| `krateo.read_loop.changes` | `krateo.widget.read.loop` only | an integer from 1 to 25 (`intValue`). See below. |
| `krateo.widget.resource` | `krateo.widget.fetch` and `krateo.widget.read.loop` only | the widget plural from the `/call` URL (for example `tables`): a DNS-1123 label (`stringValue`; lower-case `a-z 0-9 -`, starts and ends alphanumeric, at most 63 characters) AND a plural snowplow's own informer cache serves widgets for. See below. |
| `krateo.widget.namespace` | `krateo.widget.fetch` and `krateo.widget.read.loop` only | the widget's namespace: a DNS-1123 label, as above, kept only with the two other widget keys and only when that widget is in snowplow's informer cache. See below. |
| `krateo.widget.name` | `krateo.widget.fetch` and `krateo.widget.read.loop` only | the widget's name: a DNS-1123 subdomain (`stringValue`; dot-separated labels as above, at most 253 characters in all), kept on the same terms as the namespace. See below. |

### `krateo.widget.resource`, `.namespace`, `.name`: bounded by snowplow's own configuration

The three values join a browser fetch to snowplow's server spans by widget. They come from the browser, so snowplow does not trust them: after the shape check above, each is checked against the informers snowplow already runs, in process and with no apiserver call (`cache.WatchedResource`).

- `krateo.widget.resource` is kept only when it is a plural of the `widgets.templates.krateo.io` group that snowplow holds a synced, servable informer for. The set is whatever the live informers say, never a hand-written list.
- `krateo.widget.namespace` and `krateo.widget.name` are kept only together, only when the resource was kept, and only when that widget is in the informer's cache.
- Anything else is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded.
- With `CACHE_ENABLED=false` there are no informers, so all three are dropped and counted. The same holds while an informer is not yet synced or its watch is broken (unknown is not known): a widget fetched in the first moments after a pod start, before its informer is servable, loses the three attributes.

So the distinct values of the three keys are bounded by the widgets in the cluster, whatever a browser sends. They are still trace attributes: join on them, but a span-metrics aggregation that groups by them makes one series per widget, so do not use them as metric dimensions without that in mind.

Every other attribute is dropped and counted, as is an allowlisted key on a span that does not list it, or whose value fails its check. That includes `enduser.id`, `url.full` and any header.

### `krateo.interaction.abandoned`: the frontend contract

Agreed with the frontend owner on 2026-11-01, and for `krateo.page.ready` on 2026-12-17 (#1833). The frontend sets it on an interaction the user left before it finished, and on a `krateo.page.ready` navigation the user left before the page was ready.

- **Meaning:** the interaction is **excluded from the latency SLI, but not dropped.** It still counts for throughput and for the error rate.
- **Why an attribute, not a status:** encoding it as span status `ERROR` would move it into the error-rate SLI. Leave the status as it is and send the attribute.
- **Value:** the bool `true`, sent as `{"boolValue": true}`. It is never sent as `false`: absent means not abandoned.
- **Spans:** only `krateo.composition.open`, `krateo.form.submit`, `krateo.page.publish` and (since #1833) `krateo.page.ready`. It is not valid on `krateo.widget.fetch` (a child span: its parent interaction carries the mark) or on `krateo.page.load`.

What snowplow does with it:

| sent | result |
|---|---|
| `{"boolValue": true}` on one of the three interaction spans or `krateo.page.ready` | forwarded as the bool `true` |
| absent | nothing added; the span is forwarded as before |
| `{"boolValue": false}`, `{"stringValue": "true"}`, an `intValue`, a `doubleValue`, an `arrayValue`, or a `true` with any other member beside it (`stringValue`, `intValue`, `doubleValue`, `arrayValue`, `kvlistValue`, `bytesValue`: an OTLP `AnyValue` holds exactly one) | dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| on `krateo.widget.fetch` or `krateo.page.load` | dropped and counted; the span is still forwarded |
| `{"boolValue": "true"}` (a JSON string where OTLP/JSON requires a bool) | the body is not OTLP/JSON: the request is refused `400` |

### `krateo.page.ready`: the frontend contract

Agreed with the frontend on 2026-12-17 (#1833). The portal emits one per navigation, for both hard loads and in-app navigation. It runs from the start of the navigation until every widget on the route has resolved. The page-speed SLI uses this span only; `krateo.page.load` is a separate measure and is unchanged.

- **Attributes:** `http.route`, `krateo.navigation.type`, `krateo.page.widgets`, `krateo.page.widgets_errored`, `krateo.page.incomplete`, `krateo.interaction.abandoned` and the six parts of the page's opening (#2015, below), and **nothing else**. No `http.request.method` or `http.response.status_code`, and no identity: snowplow drops and counts any other key on this span.
- **Values:**
  - `http.route`: the pattern the portal router matched, with the same template check as the other page-level spans (see the `http.route` contract below).
  - `krateo.navigation.type`: exactly `hard` or `in-app` (`stringValue`).
  - `krateo.page.widgets`: every widget read on screen for this navigation, **the header and the navigation included** (the page chrome), not only the widgets of the route's own page; an `intValue` from 0 to 10000 (the ceiling is the frontend contract of 2026-12-20, a contract value like the status code's 100-599, not a setting).
  - `krateo.page.widgets_errored`: how many of those reads resolved with an error, an `intValue` from 0 to 10000 and at most `krateo.page.widgets` on the same span.
  - **The two counts are a pair, all or nothing** (frontend contract, 2026-12-20; the frontend always sends both). They are forwarded only when both pass their own checks and `krateo.page.widgets_errored` is at most `krateo.page.widgets`. Otherwise neither is forwarded, each one sent is counted as dropped, and the span is still forwarded. This holds whatever the order of the two keys. A repeated key keeps its first value that passes the check (the repeats are dropped and counted), and the pair is judged on that value.
  - `krateo.page.incomplete`: exactly `true` (`boolValue`). The frontend sets it when its 12000 ms timeout fired while the user was **still on the page**, before every read resolved. Absent means complete. Leaving the page before it was ready is not `incomplete`: that is `krateo.interaction.abandoned`.
  - `krateo.interaction.abandoned`: exactly `true` (`boolValue`), as on the interaction spans. The frontend sets it when the user left the page before it was ready.
  - **The parts of the page's opening** (#2015). They say where the time went. A hard load sends five or six of them, a page switch (`in-app`) only `krateo.page.app_version`. snowplow does not check that: it accepts each of them with any navigation type.
    - `krateo.page.app_start_ms`, `krateo.page.routes_ready_ms`, `krateo.page.signed_in_ms`: milliseconds, each an `intValue` from 0 to 600000. **Round them:** the browser's clock gives fractions, the exporter sends a fraction as a `doubleValue`, and that is dropped.
    - `krateo.page.program_bytes`: how many bytes of the portal's program were loaded, an `intValue` from 0 to 100000000. 0 means that everything came from the browser's cache.
    - `krateo.page.program_cached`: `true` or `false` (`boolValue`). Unlike the two marks, `false` is forwarded.
    - `krateo.page.app_version`: a released version of the portal, three numbers of one to four digits (`1.8.319`). The version of a development build (`dev`, `1.8.243-rc.1`) is dropped.
    - **Each stands alone:** a bad value drops only its own key, and a missing key is normal.
- **Span fields:** as every other span. The frontend sends it as a root span (its own trace, no `parentSpanId`) on hard loads and on in-app navigation. snowplow neither requires nor refuses a parent: an absent `parentSpanId` is forwarded as absent, a well-formed one as sent, and only a malformed id drops the span, as on every span.
- The two marks are exclusive: the frontend never sends `incomplete` and `abandoned` together. snowplow forwards whatever passes the checks and adds no rule between them.

What snowplow does with each attribute:

| sent | result |
|---|---|
| the values above | forwarded as sent, each in its OTLP type |
| a navigation type other than `hard` or `in-app` (`soft`, `HARD`, `in_app`, empty, not a string); `{"boolValue": false}` or a non-bool for either mark | that attribute is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| a count that is negative, above 10000, sent as a `stringValue` or a `doubleValue`, or with any other member beside its `intValue`; `krateo.page.widgets_errored` above `krateo.page.widgets`; one count sent without the other | **both** counts are left out, each one sent is counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| one of the six parts of the page's opening with a value outside its limits, of another type, or with any other member beside it | only that attribute is dropped and counted; the span is still forwarded |
| any other key on this span (`http.request.method`, `http.response.status_code`, `enduser.id`, …); `krateo.navigation.type` or any `krateo.page.*` key on any other span | dropped and counted; the span is still forwarded |

### `krateo.widget.read.loop`: the frontend contract

Agreed with the frontend on 2026-12-22 (#1913; frontend 1.8.235). The portal emits it when it stops a widget that kept changing its own read. It is sent once per widget and page visit, also after "Try again". It is counted, not timed.

- **Attributes:** `http.route`, `krateo.read_loop.params`, `krateo.read_loop.changes`, `krateo.widget.resource`, `krateo.widget.namespace` and `krateo.widget.name`, and **nothing else**. No parameter value, URL, user or session. The three widget keys may be missing.
- **Status:** the portal always sends `ERROR`. snowplow forwards the status code as sent, as on every span, and does not check it. The status message, the events and the links are never forwarded.
- **Values:**
  - `http.route`: the pattern the portal router matched, with the template check of the page-level spans.
  - `krateo.read_loop.params`: the **names** of the page parameters that alternated (`month`, `range`, `status`), as one list of strings. Sorted means by byte value, so upper case comes before lower case, as JavaScript's `sort()` does.
  - `krateo.read_loop.changes`: how often the read changed before the portal stopped it, an `intValue` from 1 to 25.
  - the widget keys: the same shape check and the same check against snowplow's informers as on `krateo.widget.fetch`.

What snowplow does with each attribute:

| sent | result |
|---|---|
| the values above, an empty list included | forwarded as sent |
| a list with more than 8 names, a name that does not match the pattern, names out of order, a name twice, an element that is not exactly one `stringValue`, a list inside the list, or any other member beside the `arrayValue` | the **whole list** is dropped, counted once in `snowplow_rum_ingest_attributes_dropped_total` and once in `snowplow_rum_ingest_read_loop_params_dropped_total`; the span is still forwarded |
| a change count outside 1 to 25, or not exactly an `intValue`; any other key | dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| `krateo.read_loop.*` on any other span | dropped and counted there; the span is still forwarded |

- **Why the whole list:** the portal filters, sorts and cuts the list before it sends it. A list that fails was not built that way, and a list with one name taken out would read as the complete answer.
- **What the check cannot see:** a page's chart chooses the parameter names, so there is no fixed set to compare them with. A name shaped like a person's name, or like a short opaque token, passes. (A signed JWT does not: it is longer than 64 characters.) That names are sent and never values is the portal's guarantee.
- **Do not use the names as a metric dimension:** their number is not bounded by anything in the cluster.
- **It is not an interaction.** An SLI that counts every span of this ingest counts each read loop as one failed call, because it has status `ERROR` and no `http.response.status_code`. It must be left out of availability and error-rate figures and counted on its own. The platform's collector does that from otel-collector-daemonset 0.1.60. **Install otel-collector-daemonset 0.1.60 or later BEFORE this snowplow version.** Otherwise each read loop counts as a failed call.
- **How many can arrive:** "once per page visit" is the portal's rule. snowplow does not check it: a client that repeats the span meets the limits above, like any other span.

### `krateo.live.list.dropped`: the frontend contract

The portal emits it when a page's list of live updates did not go through whole, so that some of its widgets do not update by themselves (#2015). It is counted, not timed.

- **Attributes:** `http.route`, `krateo.live.armed`, `krateo.live.subscribed` and `krateo.live.cause`, and **nothing else**. No entry of the list, no widget, URL, user or session.
- **Values:**
  - `http.route`: the pattern the portal router matched, with the template check of the page-level spans.
  - `krateo.live.armed`: how many entries the page wanted live updates for, an `intValue` from 0 to 100000.
  - `krateo.live.subscribed`: how many it subscribed to, an `intValue` from 0 to 100000. snowplow does not compare the two.
  - `krateo.live.cause`: `bytes` (the list was too long), `entries` (it had too many entries) or `refused` (the subscription was refused).
- **Status:** the portal always sends `ERROR`. snowplow forwards the status code as sent, as on every span, and does not check it. The status message, the events and the links are never forwarded.
- **A trace of its own:** the portal sends it without a parent and without a link to the page's trace. The name of its tracer (`krateo-live-list`) is not forwarded: the scope is `snowplow/rum-ingest`, as for every span.

What snowplow does with each attribute:

| sent | result |
|---|---|
| the values above | forwarded as sent |
| a count that is negative, above 100000, sent as a `stringValue` or a `doubleValue`, or with any other member beside its `intValue`; another cause; a route that fails its check | only that attribute is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| any other key on this span; `krateo.live.*` on any other span | dropped and counted; the span is still forwarded |

- **It is not an interaction.** As with `krateo.widget.read.loop`, an SLI that counts every span of this ingest counts each one as one failed call, because it has status `ERROR` and no `http.response.status_code`. It must be left out of availability and error-rate figures and counted on its own. **Make sure that the platform's collector does that before the portal sends it.**
- **How many can arrive:** snowplow does not check how often the portal sends it. The limits above apply, as for any other span.

### `krateo.agentiko.claim.unbacked`: the frontend contract

Agreed with the frontend session on 2026-11-09 (Diego's decision to accept it). The portal emits it for an agentiko claim that is not backed.

- **Attributes:** `krateo.agentiko.claim.family` and `krateo.agentiko.claim.outcome`, and **nothing else**. No `http.*`, no session or conversation id, no identity: snowplow drops and counts any other key on this span, including `krateo.agentiko.*` keys outside these two.
- **Values:** each is a `stringValue` matching `^[a-z][a-z0-9_]{0,31}$`: a lower-case ASCII letter, then up to 31 lower-case letters, digits or `_` (at most 32 characters). They are classifiers, never free text, an id or a name.
- **Span fields:** as every other span: ids, `kind`, start and end time, `status.code` (never `status.message`). The resource must be `service.name=krateo-frontend`; the forwarded scope is `snowplow/rum-ingest`.

What snowplow does with each of the two attributes:

| sent | result |
|---|---|
| a `stringValue` that matches, e.g. family `"preview"`, `"publish"`, `"apply"`, `"controller"`, `"compose"`, `"chart"` and outcome `"missing"`, `"refused"`, `"failed"`, `"declined"`, `"dropped"` (the values the frontend sends today; snowplow checks the shape, not this list) | forwarded as the same string |
| upper case anywhere, a leading digit or `_`, empty, longer than 32, any other character (`-`, `.`, space, a non-ASCII letter) | that attribute is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| not a string (`intValue`, `boolValue`, `doubleValue`, `arrayValue`, …), or a matching string with any other member beside it | dropped and counted; the span is still forwarded |
| on any other span | dropped and counted; the span is still forwarded |

### `krateo.agentiko.a2a`: the frontend contract

Agreed with the frontend on 2026-11-13 (#1398; frontend 1.8.43). The portal emits it for each of the agent's JSON-RPC `POST`s under the Agentiko A2A base. It is the browser's fetch span, renamed by the portal, so its context is the request's `traceparent` and the gateway's `POST /api/a2a/*` span is its child.

- **Attributes:** `http.request.method`, `http.response.status_code`, `http.route` and `krateo.a2a.method`, and **nothing else**. No user, token, session, conversation or message content: snowplow drops and counts any other key on this span.
- **Values:**
  - `http.request.method`: exactly `POST`. The availability-probe `GET` is never exported, so any other method breaks the contract.
  - `http.response.status_code`: an integer from 100 to 599. When no complete response was read (a stream that fails or is aborted after the `200`), the portal omits it and sets span status `ERROR` instead. snowplow forwards the status code, never its message. It does not accept `0`.
  - `http.route`: the template `/api/a2a/{namespace}/{agent}`, never the concrete path. The A2A route is the gateway's, not snowplow's, so it passes the page-span template check, not the registered-route check. That check cannot tell a short concrete path (`/api/a2a/ns1/agent1`) from a template (see the `http.route` contract below). Sending the template is the frontend's guarantee.
  - `krateo.a2a.method`: one of `message/stream`, `message/send`, `tasks/get`, `tasks/resubscribe`.
- **Duration:** to the end of the response body. For `message/stream` that is the whole streamed turn, up to the last SSE byte. A stream that errors or aborts ends the span there. A tab closed mid-stream never ends it, so nothing is exported.

What snowplow does with each attribute:

| sent | result |
|---|---|
| the values above | forwarded as sent |
| `http.request.method` other than `POST` (`GET`, `post`, …); a `krateo.a2a.method` outside the four; a concrete path with a query string, escape or token-shaped segment in `http.route`; a status outside 100–599 | that attribute is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; the span is still forwarded |
| no `http.response.status_code`, with span status `ERROR` | forwarded with status `ERROR` and nothing dropped |
| any other key, including `enduser.id`, on this span; `krateo.a2a.method` on any other span | dropped and counted; the span is still forwarded |

`krateo.widget.fetch` is unchanged: an `http.route` under `/api/a2a/` is not a snowplow route, so it is dropped and counted there.

### `http.route`: the frontend contract

Diego's ruling (2026-10-30, #1020 F3): **exact where possible, trust the rest.**

| span | what `http.route` must be | what snowplow checks |
|---|---|---|
| `krateo.widget.fetch` | the **snowplow route** the widget called: `/call`, `/call/read`, `/export`, … with no query string | **Exact:** the route must be one of snowplow's own registered routes, looked up on snowplow's live routing table (never a hand-written list). Anything else is dropped and counted in `snowplow_rum_ingest_widget_routes_unregistered_total` |
| `krateo.page.load`, `krateo.page.ready`, `krateo.composition.open`, `krateo.form.submit`, `krateo.page.publish`, `krateo.widget.read.loop`, `krateo.live.list.dropped` | the **pattern your router matched**, e.g. `/compositions/:namespace/:name` or `/compositions/{namespace}/{name}` | **Trusted as sent,** with today's checks: no query string, fragment, escape or space; no segment of 24+ characters; no JWT-shaped segment |

**Never send `location.pathname`.** Send the router's matched pattern.
- **Why:** a concrete path such as `/compositions/team-a/prod-db` carries names.
- **The limit of the page-span checks:** they cannot catch a short, word-shaped name, because `/users/alice/profile` and `/users/settings/profile` look the same to any syntax rule.
- **So:** for page spans, the frontend sending the matched pattern is the guarantee.

**Spans carry no identity.** snowplow uses the authenticated user only for the rate limit and never adds it to a span.

## Response

- `200` with `{}` when every span was forwarded.
- `200` with `{"partialSuccess":{"rejectedSpans":"<n>","errorMessage":"…"}}` when spans were dropped by the allowlist or because the forward queue was full.
- `400` for a body that is not OTLP/JSON, plus the codes above.

Forwarding is asynchronous and bounded (a 64-batch queue, one worker, 5 s per post). A slow or absent collector never delays the response: what cannot be queued is dropped and counted.

## Metrics

**Uploads get no Server span.** `POST /telemetry/v1/traces` is excluded from snowplow's own Server spans exactly like the health probes (Diego, 2026-10-30, #1020 D6). It is telemetry about the portal, not platform API, so it is never in the API SLIs.

Read upload health from these counters instead:
- `requests_total{outcome=accepted}` against the `dropped_*` outcomes: refused, busy, rate;
- `spans_total{outcome=forwarded}` against `forward_rate_limited`, `forward_overflow` and `forward_failed`.

They are on `/debug/vars` as `snowplow_rum_ingest`, and over OTLP:

| metric | `outcome` values |
|---|---|
| `snowplow_rum_ingest_requests_total` | `accepted`, `dropped_auth`, `dropped_size`, `dropped_rate`, `dropped_content_type`, `dropped_malformed`, `dropped_busy` |
| `snowplow_rum_ingest_spans_total` | `accepted`, `dropped_service`, `dropped_name`, `dropped_invalid`, `forwarded`, `forward_failed`, `forward_overflow`, `forward_rate_limited` |
| `snowplow_rum_ingest_attributes_dropped_total` | (none) |
| `snowplow_rum_ingest_widget_routes_unregistered_total` | (none): `krateo.widget.fetch` routes that are not a snowplow route (a subset of `attributes_dropped`) |
| `snowplow_rum_ingest_read_loop_params_dropped_total` | (none): `krateo.widget.read.loop` parameter lists that break the contract (a subset of `attributes_dropped`). Not zero means the frontend sends a list its contract does not allow. |

No audit event is written: this is telemetry, not a mutation.
