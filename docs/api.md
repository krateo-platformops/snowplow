---
type: API
title: snowplow — API
description: The RESTAction CRD (templates.krateo.io) and the HTTP surface snowplow serves on its single port.
resource: restactions.templates.krateo.io
tags: [crd, restaction, http, openapi]
timestamp: 2026-08-06T00:00:00Z
---

# API

snowplow exposes two contracts: the **`RESTAction` CRD** it owns, and the **HTTP
surface** it serves (which also resolves the frontend-owned `Widget` CRDs).

## The `RESTAction` CRD

`restactions.templates.krateo.io` — group `templates.krateo.io`, version `v1`, kind
`RESTAction`, namespaced, short name `ra`. Shipped by the
[`snowplow-crds` chart](../helm/snowplow-crds/templates/templates.krateo.io_restactions.yaml);
Go types under [`go/snowplow/apis/templates/`](../go/snowplow/apis/templates/) are the
source of truth (the CRD is generated, drift-gated in CI).

A `RESTAction` declaratively defines one or more HTTP calls (`spec.api[]`) that may
depend on each other. Each call's JSON (or YAML — converted transparently,
[ADR 0006](../go/snowplow/docs/adr/0006-snowplow-owned-external-fetch.md)) response
joins a shared context that later calls and JQ expressions can reference.

| `spec.api[]` field | Meaning |
|---|---|
| `name` | Stage identifier — and the key its filtered result lands under in the returned `status`. |
| `verb`, `path`, `headers`, `payload` | The HTTP request (verb defaults to `GET`). |
| `endpointRef` | Reference to an [`Endpoint`](../go/snowplow/howto/endpoints.md) Secret (server URL, auth, TLS, proxy). Absent = the Kubernetes API server. |
| `dependsOn` | Chains this stage after another; its output is referenceable via JQ. |
| `filter` | JQ expression applied to the response ([custom modules](./configuration.md) available). |
| `continueOnError`, `errorKey` | Keep going on failure; the key that gets the stage's errors, always as [a list](../go/snowplow/howto/restactions.md#what-errorkey-holds-always-a-list). |
| `exportJwt` | Forward the token of the person who asked to the server this stage calls. For a service listed in the chart value `targetTokens`, a token made out to that service instead. Not sent in background work, which nobody asked for. |
| `resolve` | When `path` points at a `RESTAction`/`Widget` CR, resolve it in-process. Opt-in: omitted means `false`, and the raw stored CR is returned. |
| `userAccessFilter` | Dispatch the read via snowplow's ServiceAccount, then RBAC-refilter the result per item against the requesting user. CEL rules on the CRD enforce read-verb-only, no `exportJwt`, and the `resource`/`resourcesFrom` XOR. |
| `access` | A stage kind that asks "may the caller `verb` `group/resource` [in `namespace`] [named `name`]?" and dials nothing; output is a list of `{verb, group, resource, namespace, name, allowed}`. Mutually exclusive with `path`, `endpointRef`, `payload` and `userAccessFilter`. |

A top-level `spec.filter` shapes the overall output.

**Lifecycle — resolved on read, no controller.** Nothing reconciles a `RESTAction`.
Applying one stores inert spec; the calls execute when the CR is read **through
`GET /call`**, and the resolved output is returned in the response's `status`. Reading
the CR via `kubectl` shows it as-is; snowplow does not persist resolved results back to
the cluster (the CRD's status subresource is free-form for compatibility). Caching and
prewarm may resolve ahead of time, but that is transparent
([overview](./overview.md)).

Authoring references: [restactions.md](../go/snowplow/howto/restactions.md) (full field
reference), [endpoints.md](../go/snowplow/howto/endpoints.md),
[widgets.md](../go/snowplow/howto/widgets.md), and the worked
[examples](./examples.md).

## The HTTP surface

Everything is served on the single `http` port (default `8081`). Authenticated routes
take a Krateo JWT (`Authorization: Bearer …`), validated as RS256 against authn's
public key, fetched and cached from authn's JWKS endpoint
(`/.well-known/jwks.json`; see [configuration](./configuration.md)). The
authoritative machine-readable spec is
[`go/snowplow/docs/swagger.json`](../go/snowplow/docs/swagger.json) (served live at
`GET /swagger/doc.json`). Every route requires a sign-in, except the probes
`GET /health` and `GET /readyz`, which Kubernetes asks, and, where an install
switches the public identity on, `GET /call`.

From a page at another address than snowplow's, a browser can read the answers of every route if the page's origin is
allowed. By default every origin is; the chart value `cors.allowedOrigins` sets a list
([the allowed origins](./configuration.md#the-allowed-origins)). If a gateway in front of snowplow has a CORS policy
of its own, that policy decides.

| Route | What it does |
|---|---|
| `GET /call` | **The content endpoint.** Resolves the referenced `RESTAction` or `Widget` (`apiVersion`, `resource`, `name`, `namespace` query params; optional [`extras`](../go/snowplow/howto/extras.md)) — dispatched, RBAC-gated, cached. |
| `POST/PUT/PATCH/DELETE /call` | Write passthrough to the apiserver under the caller's identity — never resolved, never cached. |
| `POST /call/read` | The same read as `GET /call`, with the extras in the request body (`{"extras":{...}}`), for extras too large for a URL. With an `object` it resolves a RESTAction that isn't stored ([raw reads and inline resolve](../go/snowplow/docs/howto-frontend-call-dryrun-raw.md)). |
| `POST/PUT/PATCH /call/dry-run` | The same write as on `/call`, always sent to the apiserver as a dry run: nothing is stored ([dry-run writes](../go/snowplow/docs/howto-frontend-call-dryrun-raw.md)). |
| `GET /export` | Any `/call`-resolvable list as a CSV, JSON or PDF attachment, with optional column labels; re-dispatches in-process with identical auth/RBAC ([export.md](../go/snowplow/howto/export.md)). |
| `POST /export` | The same export with the extras in the request body (`{"extras":{...}}`, as `POST /call/read`), for filters too large for a URL; pages go through the `/call/read` read lane ([export.md](../go/snowplow/howto/export.md)). |
| `GET /list` | List resources by category in a namespace. If the apiserver refuses the caller the discovery (`401`, `403`, `429`), the answer has that code. On a `429` with a `Retry-After`, snowplow first waits and repeats the read as long as the wait fits the request's 10 s; the `429` then names no wait. Any other failure of the discovery is a `500`, a `401` about snowplow's own token included. |
| `GET /api-info/names` | API names/plurals discovery helper. It requires a sign-in, like `GET /call`. `404`: the kind is not served. |
| `GET /rbac` | Enumerates the (group, version, resource, verb) read-set a RESTAction *would* perform, without dispatching — for RBAC pre-generation. `200` when every stage was enumerated; `422` with the same JSON body plus `unresolved: [{stage, reason, message}]` (stable `reason` tokens) and the rows that were enumerated, when some stage was not ([design §4](../go/snowplow/docs/restaction-rbac-endpoint-design.md)). |
| `GET /refreshes` | Per-subject live-refresh SSE stream (cookie-or-header JWT). |
| `POST /refreshes` | The same stream, with the parts of the page in the request body ([live refresh](../go/snowplow/docs/howto-frontend-live-refresh-sse.md)). |
| `POST /jq` | Evaluate a JQ expression against a JSON input. A body that is not JSON, and a query that does not parse, does not compile or fails on the data, is a `400`. A `500` is snowplow's own failure: a module of `JQ_MODULES_PATH` that it cannot use, or a request that ended before the query did. |
| `GET /capabilities` | Names the optional features this version has. It requires a sign-in, like `GET /call` ([capability discovery](../go/snowplow/docs/howto-frontend-call-dryrun-raw.md)). |
| `POST /telemetry/v1/traces` | Takes browser spans from the portal and forwards them to the trace collector ([rum-ingest.md](../go/snowplow/howto/rum-ingest.md)). |
| `GET /health`, `GET /readyz` | Liveness (always 200 once serving) / readiness (200 on prewarm-complete). |
| `GET /swagger/doc.json` | The OpenAPI document. It requires a sign-in in the `Authorization` header, like `GET /call`. Snowplow serves the document only, without a page that shows it: download it with your token, `curl -H "Authorization: Bearer $TOKEN" -o snowplow-openapi.json …/swagger/doc.json`, and open the file in any OpenAPI viewer. Every other path under `/swagger/` is a `404`. |
| `GET /debug/vars`, `/debug/pprof/*`, `/debug/servable`, `/debug/apistage`, `/debug/refreshes`, `/debug/reconcile`, `/debug/harvest`, `/debug/store`, `/debug/deps`, `GET`/`POST /debug/shadow-parity` | Operator diagnostics ([observability](../go/snowplow/docs/architecture/observability.md)). Every route needs a JWT **and** the RBAC grant `nonResourceURLs: ["/debug/*"]` (verb `get`; `post` for the POST). Without the grant the answer is `403` (#1362). |

Every answer carries `X-Content-Type-Options: nosniff`, whatever its status.

### Names

Kubernetes takes no name and no namespace that is `.` or `..`, or that has a `/` or a `%` in it. `/call` (with `/call/read` and
`/call/dry-run`), `/export`, `/list` and `/rbac` answer such a one with a `400`, before anything is read. The
message names the parameter and the reason. The `name` in the query of a create (`POST`) isn't checked: it isn't sent, the
name is in the body. `/refreshes` doesn't refuse such a part.

### Paging

`GET /call` takes the query parameters `page` (starting at 1) and `perPage`, always both. Snowplow passes them to the jq
expressions of the `RESTAction` or `Widget` as `.slice.page`, `.slice.perPage` and `.slice.offset`, which is
`(page - 1) * perPage`. The expressions cut the list to that page, so a resource that doesn't use `.slice` returns
the whole list.

