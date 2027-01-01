---
type: Architecture
title: snowplow — observability
description: The runtime observability surface — expvars at /debug/vars, structured slog events, pprof, the OTel export (traces/metrics/logs + audit; default-on since 1.12.4), and the probe endpoints.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [observability, expvar, otel, metrics, logging, pprof]
timestamp: 2026-08-06T00:00:00Z
---

# Observability

Snowplow's runtime observability surface is four things, all on the single HTTP
port the server listens on (`main.go` `server.Addr = :<port>`):

1. **expvars** at `GET /debug/vars` — the metric surface.
2. **structured `slog` events** on stdout — the event log.
3. **pprof** at `GET /debug/pprof/*` — runtime profiling.
4. **OTel export** — traces, metrics and logs to an OTLP collector,
   **default-on since 1.12.4** behind the `OTEL_ENABLED` master switch (see below).

Plus the diagnostic endpoints `GET /debug/servable`, `GET /debug/apistage`, `GET /debug/harvest`,
`GET /debug/refreshes` (the live-refresh subscription registry),
`GET /debug/reconcile` (1.12.6 C3 — the on-demand full reconcile audit, see the
dependency-tracker section) and `GET /debug/store` (#237 — the per-object informer-store read),
and two probe endpoints used by the chart.

> **Every `/debug/*` route needs a JWT (since 1.12.3) AND an RBAC grant (since
> #1362).** The whole surface (pprof, vars, servable, apistage, refreshes,
> reconcile, harvest, store, shadow-parity, deps) is registered by
> `registerDebugRoutes` (`debug_routes.go`) behind one chain:
> `middleware.RefreshAuth`, the stateless header-or-cookie RS256 gate
> `/refreshes` uses, then `middleware.DebugAuthz`.
>
> **A valid JWT alone is not enough.** Several routes report metadata about
> *every* identity's cache entries and about objects the caller's own RBAC may
> forbid. `/debug/apistage`, for example, lists each resident entry's
> coordinates and item count, whoever created it. So `DebugAuthz` authorizes
> each request through Kubernetes RBAC as a **non-resource request**, exactly as
> the apiserver would authorize the same request against itself. The verb is
> the lowercase HTTP method (`get`, or `post` for `POST /debug/shadow-parity`),
> and the path is the request path, decided for the JWT's username and groups.
> The decision is the same authorizer every other snowplow RBAC check uses
> (`rbac.EvaluateRBAC`, the same group-set rules and authz memo). With the cache
> on it runs in-process against the informer-cached RBAC, so a diagnostic pull
> still makes zero apiserver calls. With the cache off it is a
> SelfSubjectAccessReview.
>
> The grant is an ordinary ClusterRole rule. The chart ships it as
> `<fullname>-debug-<namespace>` (`helm/snowplow/templates/clusterrole-debug.yaml`)
> and **binds it to no one**, because the chart has no notion of an admin
> group. Bind it to your operator group:
>
> ```yaml
> rules:
> - nonResourceURLs: ["/debug/*"]
>   verbs: ["get", "post"]
> ```
>
> ```bash
> kubectl create clusterrolebinding snowplow-debug-operators \
>   --clusterrole=snowplow-debug-krateo-system --group=<your-operator-group>
> ```
>
> An identity bound to `cluster-admin` already holds it, because cluster-admin
> carries `nonResourceURLs: ["*"]`. A RoleBinding cannot grant it: a
> non-resource request has no namespace. Pass the token explicitly:
>
> ```bash
> curl -H "Authorization: Bearer $TOKEN" http://pod:8081/debug/vars
> ```
>
> | outcome | status |
> |---|---|
> | no token, an expired token, or a token only in the query string | `401` |
> | a JWKS the pod cannot fetch | `503` |
> | a valid token whose identity lacks the grant | `403`, a `Status` body: `forbidden: User "<u>" cannot get path "/debug/vars"` |
> | the authorization cannot be decided | `503`, with the reason in the message `debug authorization unavailable (<reason>)`: `rbac_snapshot_not_built` (the boot window before the RBAC snapshot is published, pprof included: #1368), `rbac_watcher_not_wired`, `review_unavailable` (cache off, see below), `evaluator_error`, `no_identity` |
>
> **Known limitation (cache off).** With `CACHE_ENABLED=false` the authorizer is
> the requester's own SelfSubjectAccessReview, which needs the requester's
> `<user>-clientconfig` endpoint. `RefreshAuth` deliberately never reads that
> Secret, so with the cache off **every** `/debug` route answers `503
> review_unavailable`. It fails closed and never serves unauthorized.
>
> **An ended sign-in (#1934).** A token issued before the person's sign-in was
> ended answers `401 SessionEnded` on every `/debug` route: the grant comes from
> groups written in the token, and they may no longer be the person's.
> It is decided from the Secrets in memory, so it adds no apiserver read, and
> says nothing with the cache off. While memory can't tell, `middleware.DebugAuth`
> asks the apiserver instead, and answers `503` if that fails too.
>
> `/health` and `/readyz` stay anonymous, because the kubelet presents no
> credentials. Operator recipes are in [operating.md](../../howto/operating.md).
>
> **Which routes expose what** (#1362):
>
> | route | output depends on other identities' state? |
> |---|---|
> | `GET /debug/pprof/` (`heap`, `goroutine`, `allocs`, …), `/cmdline`, `/profile`, `/symbol`, `/trace` | process-wide: memory, stacks and argv of the process serving every identity. No per-identity records. `/profile` and `/trace` also pin a CPU for their window. |
> | `GET /debug/vars` | aggregate across all identities. It includes per-cell maps keyed by `path\|gvr\|reason` and learned-identity class counts, a map of the tenant's GVRs. |
> | `GET /debug/servable` | no: per-GVR informer status (cluster shape), regardless of the caller's RBAC. |
> | `GET /debug/apistage` | **yes**: every resident L1 entry, whoever created it: coordinates, item count, binding UID, key-attribution fields; `?key_hash` adds a body sha256. Never a body. |
> | `GET /debug/refreshes` | aggregate: totals and the live subscriber count across all identities, with no per-key breakdown. |
> | `GET /debug/reconcile` | **yes**: walks every identity's L1 entries, returns the divergent ones' metadata, and evicts them. |
> | `GET /debug/harvest` | process-wide, not per-identity: counts of what the Phase-1 harvesters hold, and whether a given widget coordinate is held, whatever the caller's RBAC (an existence oracle). |
> | `GET /debug/store` | **yes**: an object's existence, resourceVersion and uid from the snowplow SA's informer store, whatever the caller's RBAC. |
> | `GET`/`POST /debug/shadow-parity` | no: one process-local boolean. POST flips it. |
> | `GET /debug/deps` | **yes**: dependency edges and freshness of every identity's cells, by key hash. |

The probe endpoints:

| Path | Handler | Returns | Meaning |
|---|---|---|---|
| `GET /health` | `internal/handlers/health.go` | always `200 {"status":"alive"}` — a static pre-encoded body, zero allocation, no apiserver read | liveness only — process is up; a still-warming pod is alive and must NOT be restarted |
| `GET /readyz` | `internal/handlers/readyz.go` | `200 {"status":"ready","phase1Done":true,"rbacSnapshotComplete":true,"outcome":…,"elapsed_ms":…}` once `cache.IsPhase1Done()` and the RBAC snapshot is complete (#1231), else `503 {"status":"warming","phase1Done":…,"rbacSnapshotComplete":…,"reason":"warming"}`. Everybody gets this body: the kubelet has no sign-in, and a probe depends on nothing but memory. `outcome` = the `prewarm.phase1.readiness_exit` outcome (`latch` / `deadline` / `boot_error` / `seed_panic` / `seed_returned` / `none-configured` / **#401** `boot_aborted` = Phase1Warmup could not start the walk, Ready-degraded with nothing prewarmed); `elapsed_ms` = Phase1Warmup start to flip (**#407**); the times of the single steps are in `snowplow_phase1_readiness_exit`. What a warming pod waits for is in `/debug/vars` (`snowplow_phase1_readiness_exit` until the flip, `snowplow_rbac_snapshot_complete`) and in the log line `readyz.state`, whose phase-1 stages are Info and so absent with `LOG_LEVEL=warn`, the default of the chart | readiness — safe to receive traffic. Since the prewarm-gated-readiness reversal this flips only after the synchronous boot seed (or its fire-regardless backstop) — a pod can be **Ready-degraded** (flipped via backstop with cold cells); `snowplow_readyz_backstop_fired` distinguishes that from a healthy boot |

The chart wires **livenessProbe → `/health`**, **startupProbe → `/health`**
(long `failureThreshold` budget), and **readinessProbe → `/readyz`**
(`helm/snowplow/values.yaml`).

---

## OTel export (default-on since 1.12.4)

`main.go` wires three gated pipelines at boot, all no-ops unless enabled:

| Env | Meaning |
|---|---|
| `OTEL_ENABLED` | master switch (default `false`) |
| `OTEL_TRACING_ENABLED` | gate tracing (defaults to the value of `OTEL_ENABLED`) |
| `OTEL_METRICS_ENABLED` | gate metrics (defaults to the value of `OTEL_ENABLED`) |
| `OTEL_LOGS_ENABLED` | gate the audit records over OTLP (defaults to the value of `OTEL_ENABLED`; the chart sets `false`) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | collector OTLP/HTTP endpoint (standard contract) |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | full URL for the audit records alone, used as it is; not set: the general endpoint plus `/v1/logs`. The general endpoint is the only one traces and metrics read: `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `..._METRICS_ENDPOINT` have no effect while it is set |

- **Traces** (`internal/tracing/tracing.go` `Setup`): registers a global
  TracerProvider + the W3C trace-context/baggage propagators; the whole mux is
  wrapped in `tracing.NewServerHandler` (`internal/tracing/server.go`, over
  `otelhttp`; no-op spans when disabled). **#1013 server-span contract** (the
  platform API SLIs read it): exactly one span per served request with
  `SpanKind='Server'`, `ServiceName='snowplow'`, name `<METHOD> <route>`
  (`GET /call`, `POST /call/read`, `GET /export`, `GET /refreshes`, …; just
  `<METHOD>` for a request no route serves), `http.route` = the templated mux
  pattern (never the raw path; `url.path` is dropped from Server spans at
  export), no address of the caller (`client.address`, `network.peer.address`
  and `network.peer.port` are dropped from Server spans at export; a
  request that writes an audit record has the addresses in that record), `http.request.method`, `http.response.status_code`, status `Error`
  only for 5xx. A response that carries `X-Snowplow-Stage-Outcomes` also puts
  `snowplow.stages.failed` and `snowplow.stages.failure_reasons` on its span
  (#1264, see [Stage outcomes on the Server span](#stage-outcomes-on-the-server-span-1264)). `/health`, `/readyz`, `/debug/*` and the browser RUM upload
  `POST /telemetry/v1/traces` (#1020 D6: telemetry about the portal, not
  platform API; read its health from the `snowplow_rum_ingest_*` counters,
  see `howto/rum-ingest.md`) get no span. The ingest forwards an allowlisted copy of each browser span; on `krateo.widget.fetch` and `krateo.widget.read.loop` that includes `krateo.widget.resource`, `krateo.widget.namespace` and `krateo.widget.name` (the widget's plural, namespace and name, each a DNS-1123 name checked by length and shape AND against snowplow's own informer cache, so the values are bounded by the widgets in the cluster, not by the browser; any other value is dropped and counted in `snowplow_rum_ingest_attributes_dropped_total`; no identity). `krateo.widget.read.loop` (#1913) marks a widget the portal stopped; the portal sends it with status `ERROR` and no HTTP status, so a figure that counts every `krateo-frontend` span as a call must leave it out, as the platform's collector does from otel-collector-daemonset 0.1.60. Sampled at
  100% by the chart's `parentbased_always_on` (see `OTEL_TRACES_SAMPLER` in
  `docs/configuration.md`). **Sampling trade (installer#402, #1013):** the
  platform gateway traces 100% and decides nothing (agentgateway-policies
  ≥ 0.2.19 `tracing.platform.filter: ""`, installer rev 460, 2026-11-09), so
  every request reaches snowplow with `sampled=1` and gets its Server span; the
  one sampling decision is the collectors' tail sampler (observability#118:
  every error, 4xx and JWT trace kept, plus 5% of the rest), and the SLIs stay
  exact because span metrics are computed before it. Orphaned snowplow spans
  on 057 went 92% → 0% (snowplow#849). A gateway that samples at its edge, or a
  snowplow sampler that drops spans itself (`traceidratio`,
  `parentbased_traceidratio`), makes the SLIs estimates again. The full note is
  the SAMPLING comment in `internal/tracing/tracing.go`. The CORS options in
  `main.go` allow the browser to send `traceparent`/`tracestate`/`baggage`.
- **Metrics** (`internal/metrics/metrics.go` `Setup`): an **OTLP mirror of the
  expvar surface** — observable instruments read the same live counter
  snapshots the expvar closures read (families: fallthrough, dispatch L1,
  prewarm/phase-1, refresher, discovery, upstream health, …). The expvar
  surface at `/debug/vars` is unchanged and remains the scrape-free ground
  truth; the OTLP export is additive.
- **Logs + audit** (`internal/logging/logging.go` + `internal/support/audit`):
  an OTLP LogRecord bridge on the shared `otel_logs` plane, plus the audit
  middleware. The audit correlation id (D19a) rides **W3C `baggage`
  (`session.id`)** — minted/accepted by `audit.Middleware()` and serialized
  downstream by the Baggage propagator. It **replaces** the old
  `X-Krateo-Correlation-Id` header entirely; the shortid `X-Krateo-TraceId`
  and the OTel `traceparent` coexist. Which actions emit an AuditEvent, which
  do not, and why: [audit-coverage.md](audit-coverage.md). The record is
  written by the shared writer (`github.com/krateo-platformops/audit`, #1291),
  which never drops one: a record missing a key (its actor included) is
  emitted marked `krateo.audit.incomplete`, and each marker is counted in
  `krateo.audit.records.incomplete{marker}` on OTLP, mirrored at `/debug/vars`
  as `snowplow_audit_incomplete_total{<marker>}`. A record that could not be sent
  is counted in `krateo.audit.queue.not_sent{reason}` on OTLP. A sent RESTAction write stage
  that gets no record, because the apiserver only evaluated it and stored
  nothing (an access review, #1304), is counted in
  `snowplow_audit_stage_skipped_total{reason}` (`nothing_stored`), on OTLP and at
  `/debug/vars`, in either cache mode.
  The Server span of a request that wrote a record carries
  `krateo.audit.recorded=true` (a boolean, never identity).

---

## Cache-off contract (read before interpreting any expvar)

Under `CACHE_ENABLED=false` the cache subsystem does not exist
(transparent-fallback). Almost every `snowplow_*` expvar is registered in an
`init()` guarded by `if cache.Disabled() { return }`, so under cache-off **the
key is absent from `/debug/vars` entirely** — not present-but-zero. An absent
key under cache-off is expected, not a defect.

The exceptions, **registered unconditionally** in `main.go`'s HTTP bootstrap so
a bench probe gets `0` rather than a missing-key error under cache-off:

- `snowplow_rbac_publish_seq` — `cache.RegisterRBACSnapshotExpvar()`
- `snowplow_rbac_subgen_bumps_total`, `snowplow_rbac_subgen_subjects_tracked` —
  `cache.RegisterRBACSubGenExpvar()`
- `snowplow_rbac_binding_noop_updates_total`,
  `snowplow_rbac_binding_semantic_noop_updates_total` —
  `cache.RegisterRBACBindingNoopExpvar()`
- `snowplow_authz_memo_*` — `rbac.RegisterAuthzMemoExpvar()`

Some non-cache surfaces are published from an ungated `init()` and are present
under cache-off too (the CFG-1 probe's `nonCacheInitPublishers` list), among them
`snowplow_customer_serves_total` / `snowplow_customer_serves_cold_total` (#1265) and
their #1725 caller-class twins (`_by_caller_total`, `_cold_by_caller_total`,
`snowplow_customer_serves_declined_total`):
with the cache off every serve reads `cold{cause="cache_off"}`.

---

## expvars at `/debug/vars`

Every value is an `expvar.Func` (or counter) evaluated lazily at scrape time
(zero per-`/call` cost). Names are stable for grep/Prometheus tooling. Grouped
by subsystem.

### Fallthrough meter — "is the cache actually serving, or punting to the apiserver?"
Defined in `internal/cache/fallthrough_meter_expvar.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_apiserver_fallthrough_total` | grand-total `uint64` of read requests that **genuinely reached the live apiserver** (client-build, secret-get, the informer-fallthrough-* gate misses, apistage partial-shape GETs, the discovery hop) | climbs during boot/cold. **Since 1.12.60 (#988) it does not plateau:** the refresher has a scope, so its genuine fall-throughs land under `path="refresher"` and keep adding for as long as it re-resolves. Judge warmth on the customer `call-*` cells of `snowplow_apiserver_fallthrough_cells`: a steadily climbing customer cell on a warm pod = cache not covering the live request mix. **Reclassified in 1.12.4:** in-process cache HITs (`resolver-plurals-hit`, `widget-content-hit`, …) no longer count here — on the krateo-057 corpus the lifetime value drops **936,320 → 107,795** (of which customer-scope **22,015 ≈ 2.9/min**; the rest is prewarm-scope). That drop is the fix, not a regression |
| `snowplow_apiserver_fallthrough_cells` | per-cell `map["path\|gvr\|reason"]→uint64` breakdown of the above. A type that a caller names and snowplow doesn't know counts as `__unlisted__` (`internal/cache/counted_type.go`), here, in `snowplow_cache_diagnostic_cells` and in `snowplow_resolve_collection_lists` | use to attribute fallthrough to a specific path/GVR/reason. `resolver-plurals-hit` and the other diagnostic reasons now live **only** in `snowplow_cache_diagnostic_cells` |
| `snowplow_cache_diagnostic_total` / `snowplow_cache_diagnostic_cells` (`fallthrough_meter.go`, 1.12.4) | the four reasons that reach **no** apiserver (`resolver-plurals-hit`, `resolver-plurals-miss` — double-counted against the discovery hop, `widget-content-hit`, `widget-content-miss-per-user-fallback`), same cell shape | should **dwarf** the fallthrough total ~8:1 on a warm pod — the reclassification visible at a glance. Routing is by enum membership inside the meter; call sites are unchanged |
| `snowplow_resolve_collection_lists` (#988, `internal/credhttp/resolve_lists.go`; OTLP `snowplow_resolve_collection_lists_total{gvr,reason}`) | `map["gvr\|reason"]→uint64`: the collection LISTs (a LIST's first page or a watch-list start) that a **resolve** sent to the apiserver, **counted on the wire** by the RoundTripper `credhttp.Harden` / `credhttp.Client` install on every config and client that carries a snowplow-held credential (in-cluster, per-user, the #574 impersonating copy, the resolver's held endpoint dial, the `/call` passthrough), and that the resolver installs alone (`credhttp.CountResolveListsOn`, no redirect policy) on every other endpoint client: a stage with a named `endpointRef` (a third party's own credential) is counted too, whatever credential a resolve LIST is sent with. Counting is by request shape (an `/api`/`/apis` collection path), not by host. A request counts only when its ctx carries the resolve marker, which `cache.WithFallthroughScope` stamps — so every resolve origin is covered (`/call` routes, the boot prewarm walk and seed, and since 1.12.60 the refresher, scope `refresher`, which therefore also appears as a `path` in the fall-through cells) and reflector, store-verification and store-swap LISTs never are. `gvr` is `schema.GroupVersionResource.String()` (the fall-through cells' spelling); `reason` is the `FallthroughReason` the decision site returned with its ctx, or `unattributed` for a resolve LIST no decision site labelled. Continue pages and plain re-watches are not counted | the decision-site cells above **correlate** with these requests; this **counts** them. #870: **0** for a GVR while its store is swapped. A steady `unattributed` cell names a fall-through path that does not hand its ctx on |
| `snowplow_resolved_cache` (`resolved_cache_expvar.go`, 1.12.4) | L1 store `Stats()` as `map{stat → value}`; per-stat table below. Mirrored to OTLP as `snowplow_resolved_cache{stat}` | previously reachable only through an INFO summary line the chart's `LOG_LEVEL=warn` suppresses |
| `snowplow_informer_servable{state}` (**OTLP only**, no key on `/debug/vars`; `internal/metrics/metrics.go`, `servable.go` `ServableCounts`, 1.12.4) | `{registered, synced, servable, watch_broken, confirmed, watch_quiet}`, and `secrets_watch_broken` (#1959) | the leading indicator for the `informer-fallthrough-not-synced` cell; `watch_broken > 0` = the stale-delete latch. `watch_quiet` is **0**: the number of types that `snowplow_watch_quiet` names. `secrets_watch_broken` is **0**; **1** while the in-memory credential lookup is off because a LIST or a WATCH start on authn's Secrets failed: every signed-in request then reads its Secret from the apiserver. It returns to 0 after the next successful list, or about a minute later if no Secret changed meanwhile, so a lasting 1 means that the apiserver still refuses (that informer is not in the other counts) |
| `snowplow_build_info` (`build_info_expvar.go`, 1.12.4) | `{version}` = `main.build` (the full 40-character git commit the Dockerfile stamps; `unknown` for an unstamped local build) | pins every other metric to a commit. On OTLP the same commit is the resource attribute `vcs.ref.head.revision`; the resource `service.version` is the pod's release label (`app.kubernetes.io/version`, the chart appVersion), the value the collector stamps on its own rows for the pod (#462) |
| `snowplow_go_runtime` (`internal/memlimit`; OTLP `snowplow_go_gc_percent`, `snowplow_go_memory_limit_bytes{source}`) | `{gogc, memory_limit_bytes, memory_limit_source, cgroup_memory_limit_bytes}`: the runtime's **effective** GOGC (`-1` = off) and soft memory limit (`9223372036854775807` = none), read from `runtime/metrics` at each scrape, and where the limit came from: `env` (the operator set `GOMEMLIMIT`), `cgroup_v2` / `cgroup_v1` (7/8 of `cgroup_memory_limit_bytes`, set at startup), `none` (no cgroup limit), `unreadable` (the cgroup limit could not be read; a WARN at boot says why) | on the chart: `gogc` 100, `memory_limit_source` `cgroup_v2`, `memory_limit_bytes` = 7/8 of the container limit (7 GiB under 8Gi). Read this, not the chart, for what a pod runs with. `unreadable` = no soft limit on this pod. With `env`, `cgroup_memory_limit_bytes` is still the container's limit: `memory_limit_bytes` ≥ it is the OOM-kill misconfiguration (also a boot WARN) |
| `snowplow_metrics_series_truncated_total` (OTLP only, 1.12.4) | per-family count of `path\|gvr\|reason` series folded into `gvr="__other__"` by the 5000-series OTLP cap | **0**. Non-zero = a cardinality regression (the cap kept it from becoming an incident); `/debug/vars` keeps the uncapped maps |
| `snowplow_assertion_violations_total` | per-check `map[string]→uint64` of architectural-invariant breaches. Keys: `read_paths_scoped` (a `/call`-class route not wrapped with `FallthroughScopeMiddleware`, asserted at boot by `cache.AssertReadPathsScoped()`), `serve_requires_servable` (an authoritative cache HIT was about to be served from a not-servable informer — asserted per-serve in `internal/cache/serve_assert.go`) | **0** for every key. Non-zero = an invariant is broken in prod (logged ERROR, pod stays up). **`serve_requires_servable` > 0 is P1** — never-serve-from-not-synced is the most load-bearing cache guarantee |

#### `snowplow_resolved_cache` stats

| stat | meaning | healthy range |
|---|---|---|
| `entries`, `bytes` | live L1 entries and their byte footprint | under the ceilings below; a flat line at the ceiling = the budget is binding |
| `max_entries`, `max_bytes` | the two ceilings (`RESOLVED_CACHE_MAX_ENTRIES`, `RESOLVED_CACHE_MAX_BYTES`). **#1884:** `max_bytes` holds the bodies and the dependency records of the entries together: `bytes` + `register_bytes` | configuration echo |
| `register_records`, `register_bytes` | **#1884.** the dependency records of the entries counted in `entries` (those of pinned ones count in no budget), and what they, what is kept about the filters of their lists, and their share of the objects and lists they point at use of `max_bytes`. The weight is computed from the structures it is kept in and checked by a test against the heap (`internal/cache/register_weight.go`) | `bytes` + `register_bytes` under `max_bytes`; many people with small answers make it the larger part |
| `hit_total`, `miss_total`, `store_total` | lifetime `Get` hits / misses and `Put` count | hit rate → 100 % warm (`feedback_l1_hit_invariant_is_100_percent`); a miss after a mutation is a defect, not a cold fill |
| `evict_lru_total` | entries evicted because a ceiling was hit — the budget is the binding constraint | **0** on a right-sized pod; climbing = raise the ceiling or the store is oversubscribed |
| `evict_subscribed_total` | **#1887.** the subset of `evict_lru_total` an open page was watching; its pages were told (`internal/cache/watched_cells.go`). Possible only where at least as many keys are watched as the store holds cells | **0**; climbing = the store is smaller than what people have open |
| `room_refused_total` | **#1887.** writes that were served and not stored because their own cell was the one that had to go: the store holds as many watched cells as it can, or the body alone is larger than `max_bytes` | **0** |
| `evict_ttl_total` | entries evicted at `RESOLVED_CACHE_TTL_SECONDS` (3600 s) on `Get` — staleness, the outer net. **#882:** never an anchored incremental LIST content cell (no TTL applies to it; see `snowplow_list_incremental`) | low; every TTL eviction is a body the pipeline did not refresh in an hour |
| `evict_max_age_total` | **1.12.6 C5.** entries evicted on `Get` because they were born more than `RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS` (86400 s) ago, however many times they were re-Put since. **#882:** never an anchored incremental LIST content cell — the comparator pass replaces the 24 h rebuild for it, and it is in none of the #378 gauges below (`oldest_warm_born_age_seconds`, `warm_past_max_age`, `warm_in_lead_window`) | low and steady (≈ one per resident cell per day) |
| `evict_max_age_warm_customer_total` | **#378 — the owner's P5 trigger.** the subset of `evict_max_age_total` that evicted a WARM cell (`SeededAtBoot`, or read within the TTL) on the CUSTOMER read path (`Get`): a cold navigation of the working set at the C5 cap. Since #378 the refresher terminal re-mints (resets `BornAt` of) a warm cell it refreshes inside the lead window `[maxAge − L, …)`, `L = min(TTL, maxAge/2)`, so a warm cell should never reach the cap under a customer — EXCEPT the #496 residual: the re-mint is gated on warmth, so a cell whose in-window refresh landed BEFORE its first read is not re-minted, and if no further refresh arrives before the cap that read cold-navigates | **0**. Read only on a pod whose `oldest_warm_born_age_seconds` exceeded `maxAge − L` (an exercised pod); on a younger pod a zero is "not exercised", not evidence. **a small non-zero is now EXPECTED** — the #496 late-first-read residual, bounded by the refresh cadence (order 1–5% of in-window first reads). Zero is still the healthy reading; what changed is that a handful is no longer an escalation. **A sustained rise, or a value that scales with traffic, = back to the owner (P5)** |
| `evict_max_age_warm_internal_total` | **#378.** the same warm-cell max-age evict on the INTERNAL read path (`GetNoTouch`: refresher dequeue, seed sweeps) — no customer saw it | low; rising with `remint_total` flat = refreshes are landing after the cap instead of in the window |
| `evict_ttl_warm_customer_total` | **#378.** the subset of `evict_ttl_total` that evicted a WARM cell under a customer `Get`: a warm cell whose BODY lapsed (no refresh within the TTL) | **0**; non-zero = a warm cell missed its refresh (missed dirty-mark and #316) |
| `oldest_warm_born_age_seconds` | **#378.** a GAUGE: the oldest `BornAt` age (whole seconds) over the WARM cells of the last reaper walk, 0 if none. The SCOPE of the three detectors above | saw-tooths below `maxAge` once re-mint runs (each re-mint resets the age). Above `maxAge` = warm cells are crossing the cap un-re-minted (read with `warm_past_max_age`) |
| `dep_events_degraded` | **#1724.** `1` while the dependency event pipeline cannot be trusted to refresh cells: the dep-event worker stayed down past its re-spawn cap, or a GVR's ADD handler found no sync channel. While it is `1` NO cell is tracked, so every cell keeps its TTL and max entry age as before #1724. Set, never cleared (a restart clears it). A GAUGE | **0** healthy. `1` is an incident: dependency events are not reaching the refresher |
| `tracked_resident` | **#1724 (change-driven expiry).** resident cells that NO timer expires: no TTL, no max entry age. A cell is tracked when it carries no bound of its own (`TTLOverride`), is not an external-TTL cell, has a recorded dependency set, and is not refresh-suppressed (`internal/cache/tracked.go`). A GAUGE recomputed on each reaper walk. They leave only through memory eviction (`evict_lru_total`, cold cause `evicted_memory`) or invalidation | ≈ `entries` minus the untracked classes on a healthy pod. Read it with `untracked_incomplete_resident` and `entries`; a pod whose tracked count is 0 while `entries` is large means every cell is untracked and the change is inert |
| `untracked_incomplete_resident` | **#1724.** resident cells that kept the TTL because they read a version their CRD has dropped, which nobody watches (#1921), a GAUGE | **0** healthy. > 0 lasts until these cells reach their TTL |
| `unneeded_list_edge_resident` | **#1883.** resident cells that still hold a dependency edge to a list their body does not depend on: refused to their identity, or never asked for because the stage's iterator was empty. Such a list gets no edge since #1883, but edges are only ever added under a key, so a cell keeps one an earlier resolve recorded (the type's informer could not answer yet, or the iterator had yielded something). A GAUGE | low. Each one costs a refresh that changes nothing per event on that list. A value that stays near `tracked_resident` after a restart means the first resolves ran before the informers could answer |
| `missed_mark_healed_total` | **#1724.** refreshes the reaper walk enqueued for a TRACKED cell whose dependency moved on the dep-event sequence after its body's resolve began, with no dirty window open and the cell not known-stale: a dirty-mark that was missed, found from state, the property the TTL and the #316 body-age refresh used to heal. The walk runs while the pod works: an answer renewed meanwhile, and one whose change is still being handled, are not counted. A walk that finds some writes one WARN `cache.missed_marks.healed` | **0** on a healthy pipeline; a single one can still be an answer stored for the first time, or one whose refresh is still queued. A steady rate means a handler, the queue or a teardown is dropping dirty-marks, or list-edge marks are filtered where they should not be |
| `orphan_drop_total` | **#1724.** cells dropped at a key-rotating RBAC event (the publish-barrier flush after a per-subject sub-generation bump, or the boot-window epoch) because no identity the cell records derives its key any more. Cold cause `evicted`. A page that watches the cell is told that it left | rises with RBAC churn; ≈ the cells under the rotated subjects' old keys. 0 with `rbac_subgen_bumps_total` > 0 and resident identity-bound cells means the drop is not firing |
| `refresh_unread_since_put_total` | **#1724.** refresher dequeues of a cell no customer has read since the Put that wrote its body. The work an unread or orphaned cell costs once no timer removes it (a fresh insert counts as read until its first refresh, #494) | the share it makes of the refresher's dequeues is the orphan/unread refresh load; the paired bench reads it |
| `reconcile_cursor_position` | **#1724.** the reconcile audit's deterministic cursor: how far this pass has walked its snapshot of resident keys. Replaces the random sample, so every cell resident when a pass starts is audited within `ceil(reconcile_cursor_size / DEPS_RECONCILE_SAMPLE)` ticks | climbs to `reconcile_cursor_size`, then a new pass starts |
| `reconcile_cursor_size` | **#1724.** the number of resident keys the current audit pass walks. A pass takes `size / sample × DEPS_RECONCILE_PERIOD_SECONDS` seconds (100K cells at 512 / 30 s: about 98 min), the bound on how long a lost DELETE can strand a tracked cell | tracks residency (`entries`) |
| `reconcile_cursor_cycles_total` | **#1724.** audit passes completed since boot | rises by one per pass; flat for longer than a pass takes means the audit ticker is not running |
| `remint_total` | **#378.** accepted refresher-terminal writes that RE-MINTED (reset `BornAt` under the same key) because the cell was inside the lead window AND (#496) was WARM. The by-class split is the OTLP counter `snowplow_resolved_cache_remint_total{class}` (see the #448 table) | **#496 CHANGED THIS READING — a zero is no longer a FAIL on its own.** Since the re-mint is gated on warmth, 0 is the CORRECT reading on a pod with no customer-warm working set (a lightly-browsed 057, or after boot-seeded cells lose `SeededAtBoot` at their first refresh). Read it as a PAIR with `remint_refused_cold_total`: `remint_total > 0` = the carrier works; both 0 on a pod past `maxAge − L` = **the window is not being reached at all (the real inert case, FAIL)** |
| `remint_refused_cold_total` | **#496.** in-window refreshes the warmth gate REFUSED to re-mint because the cell was COLD. Those cells stay reclaimable by the reaper's cold-evict, which is the 24h bound #259 names and the #191 terminator — before #496 the re-mint extended a cold cell's max-age clock forever and nothing could reclaim it | > 0 on a long-lived pod with churn = the gate is doing its job; read next to `evict_max_age_total`, which RISES by design as those cells are finally reclaimed. Both this and `remint_total` at 0 on a pod past `maxAge − L` = the window is not being reached |
| `remint_deadline_enqueued_total` | **#506/#538.** proactive refreshes enqueued by the reaper's DEADLINE-keyed trigger that the TTL-keyed one would NOT have produced (`deadlineApproaching && !ttlApproaching`). The threshold is `maxEntryAge − remintLead() + jitter`, where jitter is a deterministic per-key offset in `[0, remintLead()/2)` that disperses a boot-seeded cohort across the lead window instead of enqueuing it all on one pass (the mean added load is ~0.03/s and negligible; the burst shape was the risk). Every enqueue stays strictly inside the re-mint window, so none can fire before `ReplaceIfGenRefresh` would accept it, and each cell keeps at least half the lead for retries. The base is the same instant `ReplaceIfGenRefresh`'s re-mint window opens on, so the pass and the predicate cannot drift. It is the MARGINAL contribution by construction — counting every enqueue in the lead window would mostly re-count TTL-driven work and could not answer whether the trigger does anything | **This is an ENQUEUE (intent); `remint_total` is the EFFECT.** `> 0` with `remint_total` rising = the trigger reaches the terminal; `> 0` with `remint_total` FLAT = enqueues are produced but dropped or declined before the re-mint (the refresher's own counters say which). **A zero is only meaningful above the scope threshold**: on a pod whose `oldest_warm_born_age_seconds` has not yet passed `maxEntryAge − remintLead`, no cell has entered its lead window, so 0 means UNMEASURED, not healthy — the same scope rule the warm-evict detectors carry. Expect it non-zero for dep-quiet keepwarm cells (#538), whose young bodies keep `ttlApproaching` false however close to the cap they get |
| `warm_in_lead_window` | **#506/#538.** resident WARM cells whose BIRTH age is inside the re-mint lead window `[maxEntryAge - remintLead(), ...)`, recomputed on each reaper walk. A GAUGE - the population, not a rate - and deliberately jitter-free, since the per-key jitter only decides which pass inside the window a cell fires on | **The DENOMINATOR for `remint_deadline_enqueued_total`.** `oldest_warm_born_age_seconds` is a MAX, so it says at least one warm cell is in the band and never how many; without this count a zero on the enqueue counter cannot be told apart from "nothing was eligible". Read as a pair: **`> 0` with `remint_deadline_enqueued_total` at 0 is a DEFECT** (eligible cells are not being enqueued); `== 0` means UNMEASURED, not healthy. On a pod whose warm population is dominated by cold cells (057 at 1.12.38: 98 re-mints against 133,493 cold refusals) expect this near 0, which is why it is the number that says whether #538 is actually fixed |
| `evict_no_representative_total` | **#444.** identity-bound cells (restactions / widgets / raFullList) the refresher EVICTED because their recorded representative had drifted out of the key's RBAC class and no in-class replacement was found (neither the canonical group representative nor a recent hitter). The cell refills cold and correct on its next request instead of serving stale until the TTL, and a page that watches it is told that it left. Replacement outcomes per source are on `snowplow_l1_representative_repick_total` (`group` / `hitter` / `evicted`) | low; tracks personal (User-subject) RBAC changes on representatives of classes no group representative can stand in for |
| `evict_unstorable_total` | **#1255.** cells EVICTED because a later resolve of their key was declined PERMANENTLY — a permanent Put-gate verdict (declared write, the requester's identity in the body, genuine external touch, stage error beside one) or a sensitive read / identity-free UAF body — so no writer could ever replace the old body. Without it the pre-change body was served until the TTL (the 057 PageHeader after its RESTAction gained a named-endpoint stage is the reported case). Only a body resolved before the declining resolve began is evicted (#375 epoch guard), never by a resolve whose identity class moved mid-resolve (#424); an external-TTL cell is kept under its own TTL, including on a transient failure of its own endpoint. Each eviction publishes the refresh frame to armed tabs and logs `cache.unstorable_evicted` at INFO — which does NOT ship at the chart's `LOG_LEVEL=warn`; the per-reason split is `snowplow_l1_evict_unstorable_total{reason}` | low; one per edit that makes a cached RESTAction/widget unstorable. Never moves `evict_delete_total` |
| `evict_delete_total` | entries evicted by invalidation (the dep tracker's DELETE route) — the store-side twin of `snowplow_deps.evict_delete_total` | tracks object deletions |
| `suppressed_resident` | **#345 / #248.** a GAUGE (current count, up/down — not a total) of resident cells the refresher has permanently refresh-SUPPRESSED (an unsupported kind, or an external-TTL cell, #1262). #248's own validation signal: the reaper reads it every summary tick and evicts the past-`maxEntryAge` members; the number was previously computed and discarded into the `LOG_LEVEL=warn`-suppressed INFO line. Distinguishes decline-FROZEN cells from never-yet-refreshed ones | **0** in steady state; a persistent non-zero plateau = suppressed cells that only the reaper (past maxEntryAge), their TTL or a real `Put` will clear — read next to `evict_max_age_total` (the reaper draining them) |
| `warm_past_max_age` | **#315 C4.** a GAUGE of resident WARM cells (read within TTL or `SeededAtBoot`) that are ALSO past `maxEntryAge`. The read-independent pass deliberately does NOT cold-evict these (evicting a warm cell manufactures a cold nav — C3); it keeps them body-fresh via `proactive_refresh_total` and (#378) re-mints their key when a refresh lands inside the lead window, so a cell is counted here only if no refresh was accepted in its window. The AT-RISK population (structural proxy, not a leak count) | **0** on a fast-roll pod (nothing outlives a day); a non-zero plateau on a long-lived pod = warm cells past the cap that no in-window refresh re-minted — read next to `evict_max_age_total` (the cold ones being reaped) |
| `warm_seeded` | **#376.** a GAUGE of resident WARM cells that are warm because they were `SeededAtBoot` (the boot-prewarm set), recomputed on the same reaper walk as `warm_past_max_age`. Together with `warm_lastread` it decomposes the warm working set by SOURCE so `GetNoTouch`'s effect is observable | holds at the boot-prewarm set on an unbrowsed pod; read next to `warm_lastread` — if the lastRead bucket collapses toward 0 while this holds, internal reads are no longer faking warmth (the #376 fix is working) |
| `warm_lastread` | **#376.** a GAUGE of resident WARM cells that are warm via a read-within-TTL `lastRead` and are NOT `SeededAtBoot` — i.e. kept warm by a genuine customer Get. Before #376, internal cache reads stamped `lastRead` and inflated this; after #376 (internal callers use `GetNoTouch`) only real customer reads keep a cell here | **collapses toward ~0 on an unbrowsed cluster** post-#376 (nothing but customer traffic keeps a cell in it); a healthy non-zero value on a browsed pod = the genuinely-served working set. A high value with no customer traffic = a regression reintroducing warmth-faking internal reads |
| `proactive_refresh_total` | **#316.** a monotonic count of proactive refreshes ENQUEUED by the read-independent pass — warm, approaching-TTL cells (`TTLRemaining < TTL/4`) handed to the existing refresher, the read-independent backstop for a MISSED dirty-mark (fresh indexer, enqueue missed; a stale indexer is #244). Scoped to the warm working set, never refresh-everything | climbs steadily on a busy pod (the working set cycling through 3/4-TTL); read next to `snowplow_refresher.completed_total` (the refresher's dedup/rate-floor collapses these enqueues into far fewer re-resolves). A flat **0** on a pod serving traffic = the pass is inert |
| `lazy_items_parsed_total` | **#578.** LIST-item trees actually BUILT by `ResolvedEntry.EnsureItems` — the apistage LIST content entry's pre-parsed items are now materialised on FIRST SERVE instead of at every refresher Put. Before #578 this work ran once per refresh per cell whether or not anybody read it; on an idle 057 that was `parseListEnvelope` at 27.6% of CPU for cells last read 2,300s earlier | should track cells READ per refresh generation, NOT the refresh rate. Read it against `lazy_items_served_total`: a ratio near 1 means every read is paying a fresh parse (cells rebuilt as fast as they are read, so the memo buys nothing) and a ratio well above 1 is the intended steady state. Rising in lockstep with `snowplow_refresher.completed_total` = the move was undone somewhere |
| `lazy_items_served_total` | **#578.** `EnsureItems` calls answered from an already-published memo — the steady-state hit that replaces Ship #97's per-Put eager parse. One parse per refresh generation is still #97's guarantee; this counts every read after the first that now costs an atomic load | the dominant term of the trio on a pod serving traffic. `served/parsed` IS the reads-per-generation ratio. **0 with `lazy_items_parsed_total` > 0** = every cell is read at most once per generation, so lazy is correct but the memo is never reused |
| `lazy_items_eager_total` | **#578.** `EnsureItems` calls short-circuited by a Put-time `Items` slice. Two legitimate sources: the customer-facing apistage MISS path (which parses eagerly BY DESIGN, because that requester needs the parsed form to run the content gate before it can be served) and, during a rollout, entries written by a pre-#578 binary | should settle at the apistage content MISS rate once a full cache generation has turned over. A pod whose eager count keeps pace with `apistage_store_total` long after a roll is still filling `Items` on a refresher Put somewhere — the #578 change did not take |
| `snowplow_live_refresh_arming` (`arm_stamped_total`, `subscribe_arrived_total`, `subscribe_rejected_total`, `streams_open`; and, apart from them, `sign_in_checks_total`) | **#560.** whether live-refresh subscribers ARRIVE. `GET /refreshes?sub=` carries the subscription set in the query string (~361 encoded bytes per widget), so a 50-widget page sends an 18 KB URL and the ingress answers **431 before snowplow sees it** — no request, no log line, nothing. `POST /refreshes` carries it in the body, up to 512 entries and 512 KiB | **read as a QUARTET.** `arm_stamped_total` climbing while `subscribe_arrived_total` and `streams_open` are both 0 = every subscriber is being rejected upstream, the #560 signature — and it is a POSITIVE signal, because the arm counter keeps rising while the defect holds. `subscribe_arrived_total` > 0 with `subscribe_rejected_total` ~= it = snowplow refusing them itself (a 400, or a 413 for a set over a limit). `arm_stamped_total` >> `subscribe_arrived_total` is EXPECTED when healthy (one stream arms every widget on the page) — do NOT read that ratio as an error rate. All four 0 = nobody is using the product. `sign_in_checks_total` (#1970) is no part of the quartet: another service asked whether a token still counts (`GET /refreshes` without a query, `docs/howto-frontend-live-refresh-sse.md` §12) and it did. It climbs steadily while such a service is configured and has tokens to ask about. Every question about a sign-in, with its outcome, is in `snowplow_sign_in_checks` |
| `known_stale_served_total`; per reason `known_stale_served_declined_total`, `known_stale_served_dropped_total`, `known_stale_served_suppressed_total`, `known_stale_served_not_servable_total` | **#547 — the KNOWN-STALE detector.** customer L1 hits that delivered a body whose latest dirty mark ended WITHOUT an accepted re-Put (the refresh declined, was dropped, or was skipped as suppressed). Counted in `ResolvedCacheStore.Get` by the very hits that deliver the stale body, so it cannot read 0 while a user reloads a frozen card. The reason-labelled OTLP twin is the hand-wired counter `snowplow_resolved_cache_known_stale_served_total{reason}`. Each such hit also starts (or joins) one demand revalidation under the requester | **flat**; a climb names cells the refresher cannot refresh — read with `known_stale_revalidation_failed_total` |
| `known_stale_resident` | **#547.** GAUGE: cells currently KNOWN-STALE (bounded by the resident key set) | ≈0; non-zero between a failed refresh and the next read or change |
| `known_stale_read_through_total` | **#547.** substrate reads (apistage content, RAFullList — never the served widget shell) that took the MISS fall-through instead of serving a known-stale cell as a resolve INPUT — one live call each while the informer is not servable (owner ruling) | ≈0; tracks known-stale substrate cells × reads |
| `known_stale_revalidation_fresh_total`, `known_stale_revalidation_failed_total` | **#547.** demand and background revalidations by outcome: the requester's detached re-run of the cold path (or, for a shared widget shell, the refresher's background re-resolve) wrote an accepted body (fresh; #884: a demand write that #375 remarked is still fresh — the moved input is an ordinary open window the refresher replaces), or did not (failed — the body keeps being served and counted; the next read or change retries) | fresh tracks known-stale serves; failed ≈0 (non-zero = the cohort itself cannot resolve the cell) |
| `known_stale_revalidation_skipped_total` | **#547 (team ruling).** reads of a known-stale cell whose key is suppressed because no refresh can replace it (unsupported kind, external-TTL cell; #1262): no revalidation is started because none could succeed — the cold path declines the Put by the same gate | tracks known-stale serves of permanently-suppressed cells; read with `known_stale_served_suppressed_total` |
| `known_stale_revalidation_rerun_background_total`, `known_stale_revalidation_rerun_demand_total` | **#740 (architect ruling).** reruns earned by a read ABSORBED into a revalidation already in flight: the read found the key's slot held (background: the shared shell's queued refresher revalidation; demand: an identity-bound cell's revalidation under the requester), and the attempt then settled with the cell still known-stale, so one more attempt ran at once with the slot kept. One per settle with an absorbed read, never self-looping. The slot-labelled OTLP twin is the hand-wired counter `snowplow_resolved_cache_known_stale_revalidation_rerun_total{slot}` | low; a climb means attempts keep starting from a state their readers have outgrown — read with `known_stale_revalidation_failed_total` |
| `stale_served_total` | **#354 P3.** customer L1 hits on a cell whose invalidation→fresh window is OPEN (dirty-marked, the refresher's fresh re-Put not landed yet), the in-flight re-resolve included. Counted in `ResolvedCacheStore.Get`, the one funnel every `hit_total` hit goes through, so it shares `hit_total`'s denominator by construction. Scalar: no key, identity or body | read per 1k hits (`Δstale_served_total / Δhit_total × 1000`); ≈0 on a quiet cluster, rises with churn × traffic |
| `stale_served_age_ms_max` | **#354 P3.** GAUGE — the max age (now − the window's first mark, ms) of a stale serve, over roughly the last OTLP export interval (`OTEL_METRIC_EXPORT_INTERVAL`, default 60 s) | under the 1 s fresh north-star; above 10 s = past the AC-98.12 SLA |
| `warm_keyed_page_restactions`, `warm_keyed_page_widgets`, `warm_keyed_page_ra_full_list`, `warm_keyed_extras_restactions`, `warm_keyed_extras_widgets`, `warm_keyed_extras_ra_full_list` | **#354 P3 (B3, sizes #477).** GAUGES recomputed on the reaper walk: WARM cells (same `warm` as `warm_seeded` / `warm_lastread`) of each identity-bound class whose key folds a page (`page > 0` or `perPage > 0`) or request extras. Cold cells are excluded. Denominator: `warm_seeded + warm_lastread` | sizing input, no alert |
| `resident_entries`, `resident_bytes`, `max_resident_bytes` | the pinned resident region (Ship 4a): entries the keep-warm sweep keeps out of LRU, and its own byte ceiling | `resident_bytes` under `max_resident_bytes` |
| `resident_pin_total`, `resident_demote_total` | entries pinned into / demoted out of the resident region | demotions low; a burst = the resident ceiling is binding |
| `apistage_store_total`, `apistage_evict_total` | per-class store / evict for `apistage` cells | evicts ≪ stores |
| `widget_content_store_total`, `widget_content_evict_total` | per-class store / evict for `widgetContent` cells | evicts ≪ stores |
| `ra_full_list_store_total`, `ra_full_list_evict_total` | per-class store / evict for `RAFullList` cells | evicts ≪ stores |
| `put_refused_generation_moved_total` | **#189.** request-path `PutIfGen` writes REFUSED because the key's generation moved between the dispatcher's pre-resolve capture and the tail write — i.e. a DELETE-eviction (or any removal) landed during the in-flight resolve, so the pre-delete body was NOT resurrected. Reads non-zero exactly when the write-side resurrection race is being closed | **0** in steady state; a low rate around object churn is healthy (the guard doing its job). A sustained climb = many resolves are racing evictions — read next to `snowplow_deps.evict_delete_total` |
| `serve_missed_rotation_atrisk_implicit_group` | **#261 case-2 serve-time detector.** restactions serve HITs (hit-gated) of a cell whose serve-time first-permitting binding's WINNING subject matched only through an IMPLICIT group (`system:authenticated`, or a synthetic `system:serviceaccounts[:ns]` group). When the detector was written the key fold read only the requester's PRESENTED groups, so a change through such a binding rotated no key; since #424 (`system:authenticated`) and #1443 (the ServiceAccount groups) the fold reads every subject the evaluator matches with, so such a change now rotates the key and the counter no longer marks a rotation gap: it says how the request was permitted. The class is computed at KEY-MINT (the evaluator's winning-subject fact, surfaced via `WinningSubjectClassOut`) and merely READ at the hit. Measures the **AT-RISK SERVE POPULATION** (structural proxy), NOT a confirmed-leak count | **0** in steady state (none of the 4 implicit-group CRBs on 057 grants `get`). Off-zero => a cell permitted through an implicit group was served; not a leak count, and since #1443 not a rotation-gap signal either |

**A full store says so (#1884).** The walk over the store (every `RESOLVED_CACHE_SUMMARY_EVERY_SECONDS`) writes one WARN `cache.memory.full` while entries were evicted or not stored for lack of room since the last walk, with those numbers (`evicted`, `evicted_watched`, `not_stored`), the settings whose limit was reached (`limits`: `RESOLVED_CACHE_MAX_BYTES`, `RESOLVED_CACHE_MAX_ENTRIES`, `DEPS_MAX_RECORDS`), and the use of the budget (`body_bytes`, `register_bytes`, `max_bytes`); the first walk that finds none writes one INFO `cache.memory.room_again`. The remedy is to raise the settings in `limits`, and the memory limit of the pod with them. Whether what was evicted is missed is `snowplow_customer_serves_cold_total` with the cause `evicted_memory`: cold serves of an answer that had left for memory. If it climbs along with `evict_lru_total`, what people use does not fit.


### RA resolve guard — malformed single-object dials skipped (#288 / #293 / #302)
Defined in `internal/resolvers/restactions/api/malformed_dial_metrics.go`. The
guard runs on **every** RA resolve (cache on or off), so the family is never
cache-mode-gated. A non-zero is a **DETECTOR**: an upstream render/keying/jq fault
was caught before it could be dialed as a garbage single-object apiserver request
(empty/DNS-invalid name, an unrendered `${...}` template, or a jq
path/payload/header error). Each reason has a distinct owner/urgency, so the count
is broken out **per reason** on both surfaces.

| metric | meaning | healthy range |
|---|---|---|
| `snowplow_malformed_dial_skipped_total` (expvar) | `/debug/vars` `map{reason → uint64}` over the fixed reason set `{empty_interp, unrendered_template, jq_path_error, jq_payload_error, jq_header_error, path_not_as_served, path_value_refused}`. Single published KEY (the CFG-1 `nonCacheInitPublishers` exception); the inner reason set grows, the key name never does | **0** in steady state. Non-zero = the guard fired — read the per-reason breakdown: `empty_interp` (#288, #1185 for an expression that left a path segment empty, and #1123 for a template that rendered no path) = a key-minting/interpolation regression; `unrendered_template` (#293) = an RA-authoring/unresolved-template fault; `jq_*_error` (#293/#302) = a jq fault that would otherwise have dialed a garbage path / body / header; `path_not_as_served` (#1137) = an own-cluster path the apiserver would read as a different path (no leading `/`, a percent-escape, an empty or dot segment), refused so no reader decides about a request other than the one served; `path_value_refused` (#1123) = a value that cannot be one segment or one query value, or a percent-escape in an apiserver path: an injection attempt or an undeclared multi-segment value |
| `snowplow_malformed_dial_skipped_total{reason}` (OTLP, **#311**) | the same counter mirrored to ClickStack as one `{reason}` series per enum member, observed in `metrics.go` by ranging `MalformedDialSkippedByReasonSnapshot()`. Previously `/debug/vars`-only (observable-if-you-look); #311 makes it **alertable** | **0**. The `reason` attribute is bounded **by construction** — it is the fixed code-defined `MalformedDialReasonEnum()`, NEVER request-derived (the #260 bounded-attribute discipline), so it cannot blow up OTLP cardinality. Expvar and OTLP read the SAME snapshot, so the two surfaces never diverge (guarded by `metrics_311_malformed_dial_otlp_test.go`: `len(series) == len(enum)` + every emitted reason ∈ enum) |

### Dispatch L1 lookups — resolved-output cache hit rate
Defined in `internal/handlers/dispatchers/l1_lookup_metrics.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_dispatch_l1_lookups` | `map["<handlerKind>\|<gvr>"→{"hit_total","miss_total"}]`; handlerKind ∈ {restactions, widgets, widgetContent} | high hit ratio on a warm pod. Sustained low hit ratio = prewarm not covering the served mix |
| `snowplow_widget_content_skipped_rbac_sensitive_total` / `snowplow_widget_content_skipped_empty_shell_total` (`widget_content_metrics.go`) | widgetContent fast-path skip counters (RBAC-sensitive widget; empty-shell decline) | informational — attribute content-cell misses |
| `snowplow_internal_dispatch_informer_serve_miss_total{reason}` / `snowplow_internal_dispatch_informer_sync_wait_ms_total` (expvar + OTLP, #796) | Internal-dispatch LISTs not served from their informer, by reason (`unregistered`, `list_refused`, `sync_timeout`, `watch_broken`, `type_unconfirmed`, `not_servable`), and the total ms spent in the bounded sync-wait | `list_refused` names informers whose LIST is refused (404/403): the wait now ends at once. Rising `sync_timeout` with `wait_ms` ≈ 5 s per miss is the latency the rule does not cover |
| `snowplow_objects_informer_absence_total{outcome}` (OTLP, #1668) | GETs of an object a synced informer does not hold: `not_found` (the in-process RBAC allows the caller: answered 404 with no apiserver round trip) and `denied_deferred` (it denies the caller: not answered, sent to the apiserver, which may allow it through a webhook authorizer) | `not_found` replaces a live apiserver GET per absent object (e.g. an optional widget CR every shell load). A high `denied_deferred` is callers reading objects their RBAC does not grant; those read the apiserver as before |
| `snowplow_widget_request_extras_stripped_total{kind}` (expvar + OTLP, #1793) | Widget resolves that dropped request extras the widget does not declare in `spec.keyExtras`, by widget apiVersion/Kind (the `kind` attribute carries `apiVersion/Kind`, never a key name, value or identity) | non-zero means a client sends extras the widget author has not declared: the widget never sees them, so declare a key in `spec.keyExtras` if the widget reads it |
| `snowplow_viewer_context_dropped_total` (expvar) | `/debug/vars` `map{key → uint64}` over the viewer-context keys that have a validator (today `{tz}`): values dropped at the request edge because they failed their key's validator (for `tz`, not an IANA zone name). Counts only, never values. Single published KEY; the inner key set grows with the vocabulary, the key name never does | **0**, or a slow trickle from odd clients. A jump means a frontend or portal bug: a browser or the SPA sends names snowplow refuses (the request is served as if it had not sent one) |
| `snowplow_viewer_context_dropped_total{viewer_key}` (OTLP) | the same counter mirrored to ClickStack as one `{viewer_key}` series per key in `viewercontext.DroppedKeyEnum()`, observed in `metrics.go` by ranging `viewercontext.DroppedByKeySnapshot()`; alertable, where `/debug/vars` is authenticated and is not | **0**, or a slow trickle; alert on a jump. The `viewer_key` attribute is bounded **by construction**: the fixed vocabulary key names only, NEVER request-derived and NEVER the dropped value. Expvar and OTLP read the SAME atomics through the one snapshot, so they cannot diverge (guarded by `metrics_viewer_context_dropped_otlp_test.go`: `len(series) == len(enum)` + every emitted `viewer_key` ∈ enum + the closed attribute-key set in `instrument_attrs_test.go`) |

### Customer serves — zero cold navigation (#1265)
Defined in `internal/handlers/dispatchers/customer_serves.go`; on OTLP in `internal/metrics/customer_serves_metrics.go`.

**The definition (Diego, 2026-11-08).** A navigation is cold when at least one widget had nothing cached to show, fresh or stale, so the user waited on live computation. Stale-then-replace (#710) is warm. A widget-cell miss served from a stale apistage input (D2) is cold, cause `stale_input_resolve` (ruling Q6). This counter is the authority; Chrome timings are the user-side confirmation.

**What is counted.** Exactly one outcome per **top-level customer** `/call` to the restactions or widgets handler, decided where snowplow answers it:

| `outcome` | when |
|---|---|
| `fresh` | the body is a resident cell (the per-identity L1 cell, or the identity-free widgetContent shell) with no stale mark |
| `stale` | the body is a resident cell whose inputs moved since its Put (an open invalidation window or known-stale) or that was stored from a stale input (`StaleDerived`): the #1062 stale ledger's predicate |
| `cold` | the body comes from a live resolve run for this request; a resolve that then fails is still cold |
| `refused` | the request was refused before anything was served or read: a bad request (including an inline object at the widgets handler), an unreadable CR, an RBAC denial, or the #1116 reserved-extras 400 |

**What is not counted.** Refresher, seed, prewarm and every other background driver resolve in process and never reach the handler; their self-loopbacks carry the background marker and work class. A #547 demand revalidation, a #710 withdrawn stale serve's re-run (the same request's second pass), an export's per-page re-dispatch and a customer resolve's own nested self-loopback (`X-Snowplow-Nested-Depth` on a trusted hop) are not counted either. Every loopback marker a caller can send (`X-Snowplow-Nested-Depth`, `X-Snowplow-Background`, `X-Snowplow-Work-Class`) excludes a request only when it arrives on a trusted self-loopback: snowplow's own address as the egress itself defines it when it marks a self-call (`api.SameSelfAddress`, one predicate for both sides). That is any of its own Service DNS forms (`name.namespace`, `name.namespace.svc`, `name.namespace.svc.cluster.local` of `URL_SELF`'s Service) on `URL_SELF`'s port, and nothing broader. A request whose Host is anything else (another Service or namespace, another port, a subdomain, an external host) is the caller's own and is counted, so no caller can hide its calls by sending a marker. Every exclusion signal is weighed on its own, so an untrusted background marker cannot hide an export page either. So the population is customer traffic by construction: unlike `resolved_cache.hit_total`/`miss_total` (#376) and `stale_served_total` (#552), no internal read can move it.

| series (expvar and OTLP) | labels | meaning | healthy range |
|---|---|---|---|
| `snowplow_customer_serves_total` | `handler` {restactions, widgets}, `outcome` (above), `class_warm` | one per top-level customer call, except one whose client left before the answer (499, #2024), also when its finished answer was stored (the DEBUG line "the client left after the last read; its answer went through the store rules" says so); expvar `map[handler][outcome][class_warm]` | zero cold navigation reads `cold == 0`. `class_warm` is the requester's sign-in warm state; it reads only `none` until #1265 P3 (the `complete` / `warming` series are absent, not zero, until then) |
| `snowplow_customer_serves_cold_total` | `handler`, `cause` | the cold serves by cause; expvar `map[handler][cause]` | The cell-absent causes are classified at the decision that made them (the store's absence ledger), not inferred: `never_stored`: no cell and no record of one leaving (never stored, or its record was forgotten at the ledger's bound). `declined`: the resolve that would have stored it was refused by a Put gate (UAF narrowing, declared write, sensitive or external read, stage error, identity-class drift), or the cell was evicted as unstorable. `evicted`: the store INVALIDATED the cell (a DELETE of an input, an unrefreshable or stale-derived terminal, or **#1724** a rotated-key orphan drop). `evicted_memory`: **#1724** the LRU capacity sweep removed the cell under memory pressure (the byte or entry cap); it is the only way a tracked cell leaves other than an invalidation, so a dashboard that summed `evicted` for "the store removed it" must add `evicted_memory`. `stale_input_resolve`: the cell was absent and the live resolve was served a stale apistage input (D2); it replaces `never_stored`/`declined`/`evicted`/`evicted_memory` for that serve. `expired_ttl` / `evicted_maxage`: the cell was past its TTL / the max entry age (#378), found by this lookup or removed earlier by an internal read or the reaper. `ineligible_key`: no servable key (a `""` first-match BindingUID, #95, or no identity). `dry_run`: an inert request (#443). `cache_off`: no resolved-output store |

| `snowplow_customer_serves_total`, `snowplow_customer_serves_cold_total` (OTLP label) | `caller_class` {browser, machine, unknown} | **who** the serve was for (#1725): the verified token's signed `principal` claim (`ActorPrincipal()`, the outermost actor on a delegated token), nothing else. `human` reads `browser`; `agent`, `controller` and `service` read `machine`; no claim (a token from before authn 0.39.0, an unknown kind) or no verified user reads `unknown`, **never folded into either side**. Not the User-Agent, not a header, not a group name (a group is configurable), not a list of resource names. A machine caller presenting a human credential reads `browser`; one with no claim reads `unknown`: the fix is its credential owner's, and the series shows it. Measurement only: it keys nothing and no read or write decision reads it. Also the span attribute `snowplow.serve.caller_class` on every counted, non-refused serve. **The existing expvar maps above keep their shape and sum every caller** (the bench parses them); the dimension is the new expvar keys `snowplow_customer_serves_by_caller_total` (`map[handler][outcome][caller_class]`) and `snowplow_customer_serves_cold_by_caller_total` (`map[handler][cause][caller_class]`) | `unknown` should be near zero once every token carries a claim; a large `machine` share of cold serves is expected on a Krateo provider's observe calls |
| `snowplow_customer_serves_declined_total` | `handler`, `caller_class`, `decline_reason` {declared_write, external, requester_identity, stage_error, sensitive, class_drift, uaf_identity_free, access_identity_free, reads_clock, refresher_or_seed, unobserved, other}; expvar `map[handler][caller_class][decline_reason]` | the cold serves whose resolve was refused a Put (#1725). The reason is this request's own Put-chain decline (so the very first serve names it), else, for a `cold{declined}`, the **absence ledger's record** of the decline that left the key empty, so a customer cold serve after a refresher or seed decline still names it. Also the span attribute `snowplow.serve.decline_reason`. `declared_write`, `sensitive` and `reads_clock` are the **live list** the bench report names per RESTAction or widget (joined on the trace to the `restaction.resolve` span's name and namespace) and excludes from the cached-share target; every other reason counts as a miss. `requester_identity` (#1795): the answer holds the caller's own username or groups, because a `resolve: true` stage reaches a widget that declares `identityContext`, and the cell is shared by every caller with the same permissions; by design on every call of such a RESTAction or of a widget built on it. `reads_clock` is **reserved**: nothing declines on the clock today (a time-window resolve is stored); #1704's `PutReasonReadsClock` must map onto it (a census test fails until it does). `refresher_or_seed` is a decline by a non-customer writer with no attributable base reason. The ledger record is read only to name a cold cause: nothing else reads it | `declared_write` and `sensitive` grow with calls to write and Secret-reading resources; anything else growing is a miss to explain |

Every cell is pre-populated: a `0` is a reading. `no_cell` is retired (#1265): it lumped four causes. Bound of the ledger: it remembers at most as many departures as the store holds cells (`maxEntries`), oldest forgotten first, so a cell that left long ago under heavy churn reads `never_stored`; the ledger cannot tell a never-stored key from a forgotten one. A key that already has a record is updated in place, so the bound is on distinct keys and a storm of declines of one key forgets nobody. Worst case at the default 100,000 entries is about 160 B per record, about 16 MB. Every record forgotten for room counts on `absence_ledger_overwrites_total` (`snowplow_resolved_cache{stat=absence_ledger_overwrites_total}`): a `never_stored` reading while it climbs may be a forgotten key; at 0 the ledger never filled. A re-Put of the key clears its record.

| `snowplow_customer_serves_cold_age_at_expiry_ms` | `cause` {expired_ttl, evicted_maxage}, `ttl_class` {store, other_override} | histogram (OTLP) / bucket counts (expvar) of the expired cell's age when the store found it expired, by the TTL class that governed it. `store` = the 3600 s store TTL (userAccessFilter-narrowed cells included since #1651), `other_override` = a shorter per-entry TTL (catalog-unservable backstop, external-TTL widget). Fixed buckets, no key or identity | a TTL expiry reads near its class's TTL; a long tail past it is the reaper or lookup arriving late (it counts serves, not distinct expiries: one expired key served cold twice before a re-store adds two samples) |

**The response header and the span.** A counted response that reached the serve decision carries `X-Snowplow-Serve-Outcome: fresh|stale|cold`, set before the first byte (exposed through CORS like `X-Snowplow-Refresh-Key`; the SPA does not go by it, but by the ending `.old` of `X-Snowplow-Refresh-Digest`; the bench reads it per navigation). A COLD response also carries `X-Snowplow-Serve-Cause: <cause>` (the closed token above; also exposed through CORS; its format is a single token and `X-Snowplow-Serve-Outcome`'s words are unchanged). It is set exactly when the outcome is `cold`: a fresh or stale serve has no cause (it was served a cell), and a refused or uncounted response has neither header. Its server span carries `snowplow.serve.outcome` and, on a cold serve, `snowplow.serve.cold_cause` (distinct from #1264's `snowplow.stages.*`), plus `snowplow.serve.age_at_expiry_ms` and `snowplow.serve.ttl_class` on an `expired_ttl` / `evicted_maxage` serve. `first_for_identity` is not provided: knowing it needs a set of the identity classes seen since boot, which grows with the number of identities and so is not bounded; the wire and the span would also carry a per-identity bit. Neither carries identity, a key, a resource name or a body. A refused response and an uncounted one carry neither, so the header and the counter describe the same population.

### Stage outcomes on the Server span (#1264)
Defined in `internal/handlers/dispatchers/stage_outcomes_span.go` (the wrapper `main.go` `newServerHandler` puts around the route table) and `internal/resolvers/restactions/api/stage_outcomes_summary.go` (the parser).

A RESTAction resolve whose stages failed is answered **HTTP 200**: the failure is in the body (under each stage's `errorKey`) and in `X-Snowplow-Stage-Outcomes`. Its Server span keeps status **Unset** (semconv: a 200 is not an error), and usually has no failing child span, so a tail sampler that keeps error traces would miss it. The span therefore carries what the header says:

| attribute | type | value |
|---|---|---|
| `snowplow.stages.failed` | int | the number of entries the header lists that **failed** (#1288): a stage that failed, one `Skipped` after a failure, one `NotRun`, plus the resolve-level `Aborted` row. A stage snowplow deliberately did not execute is **not** counted (`not_executed` below). **`0`** when no listed stage failed: set, not omitted, so a 0 reads "no stage failed" and absence reads "this response had no stage outcomes". For the truncated summary `{"truncated":true,"failed":N}` it is N, which counts every listed stage: the summary no longer says which were deliberate, so it errs on keeping the trace. Observability's sampler keeps a trace on `snowplow.stages.failed > 0` |
| `snowplow.stages.not_executed` | int | (#1288) the number of entries the header lists that snowplow **deliberately did not execute**, by what the request is: a dry run's refused write (`StageNotExecuted`, #443) and an export's or background work's refused write (`WriteRefused`, #903/#970). Set whenever `failed` is, `0` included; not set for the truncated summary, which cannot tell |
| `snowplow.stages.failure_reasons` | string[] | the distinct reason codes of the **failed** entries, sorted (byte order), from the header's closed set of failure codes: `Aborted`, `DestinationRefused`, `Error`, `Forbidden`, `InvalidPath`, `NotFound`, `NotRun`, `NotSent`, `Skipped`, `TemplateError`, `Timeout`, `Unauthorized`, `UserAccessFilterOnNonReadVerb` (#1281, a misconfigured stage). `StageNotExecuted` and `WriteRefused` never appear (they are not failures). Any other value is folded to **`other`** (and counted as failed), never passed on raw. Not set when `failed` is 0, nor for the truncated summary, which no longer names its reasons |

**Failed versus not executed (#1288).** The header lists every stage that did not succeed (its #904 meaning, which callers rely on), and it is unchanged. The span splits that list by the class of each row's reason, decided by one classifier (`stageNotExecutedByDesign`, `internal/resolvers/restactions/api/stage_outcomes.go`): a property of the reason code, never of the route, the RESTAction or the widget. Two codes are deliberate non-executions, `StageNotExecuted` and `WriteRefused`; every other code is a failure. `Skipped` is counted as failed on purpose: a write is skipped only when the stage it depends on failed (the #904 rule never blocks on a deliberate non-execution: the dependent write is then refused for the same reason and reports that reason, or, when it iterates the refused stage's output, yields zero items and succeeds), so a skip is a consequence of a real failure that the same trace already carries. Both deliberate codes rank below every failure code (#1347: a stage's reason is chosen by group first, cut / failed > denied > by design), so a write stage with one item the plan refused (`InvalidPath`, `TemplateError`) and other items an export or a dry run refused reads that failure and counts in `failed`; its dependent writes read `Skipped`. Before #1288 every dry-run preview with a write stage and every export of a RESTAction with a write stage read `failed > 0`, and the export refusal read the generic `Error`.

**Which responses.** Exactly those whose header carries the outcomes: a RESTAction `/call` (GET, `POST /call/read`, an inline draft), cold or an L1 hit, and an `/export` (the outcomes its pages merged into its own header). The values are read from the response's final header when the handler returns, so they always match what the client was sent; a withdrawn stale pass (#710) reports its re-run's. A response without the header gets neither attribute: a widgets `/call`, every other route, a request refused before its resolve. An export's per-page re-dispatch and a #547 demand revalidation write into their own recorders, never through the wrapper, so they cannot overwrite the span.

**Cache hits.** A hit answers with the header the resolve that stored the cell produced, which every restactions-class Put keeps on the entry (`cache.ResolvedEntry.StageOutcomes`, #904), so the span of a hit carries those stored outcomes. Nothing is invented for a hit: a cell stored all-success reads `0`.

**Not covered: widgets.** A widget's `apiRef` resolve runs in process; the widget response carries no `X-Snowplow-Stage-Outcomes`, and a widget cell stores none, so a widgets span carries neither attribute.

**No identity.** The parser drops the header's stage names: no stage, RESTAction or target name, user, message or body reaches the span. Distinct from #1265's `snowplow.serve.*`.

### RESTAction resolve and stage spans
Defined in `internal/resolvers/restactions/api/stage_trace.go`; started in `api.ResolveWithFailure` (the one function every resolve path goes through) and in the stage loop. Gated by `tracing.Active()` (set by `tracing.Setup` when the trace pipeline is on): with tracing off the cost is one atomic load and no allocation (`BenchmarkStageTraceOff`: 0 allocs/op; the paired `BenchmarkResolveThreeStages` is 710 allocs/op before and after).

| Span | One per | Parent | Attributes |
|---|---|---|---|
| `restaction.resolve` | RESTAction resolve | the request's Server span on a customer `/call`; a background resolve is traced only inside an existing recording trace | `snowplow.restaction.source` (`customer` \| `refresher` \| `prewarm` \| `background` \| `unknown`), `.namespace`, `.name`, `.stage_count`, `.outcome` (`ok` \| `failed`) |
| `restaction.stage` | stage the loop reached, in order (stages run one after another) | the resolve span | `snowplow.restaction.namespace`, `.name`, `snowplow.restaction.stage` (the stage's name), `.stage.target` (`in_cluster` \| `external`), `.stage.shape` (`single` \| `iterator`), `.stage.items` (calls planned), `.stage.outcome` (`ok` \| `item_errors` \| `failed` \| `not_executed`), `.stage.budget_cause` (`not_sent` \| `exhausted_connect` \| `exhausted_answer`, only when the page budget cut an exchange of the stage) |

**Background resolves are traced only inside an existing trace.** A refresher or prewarm resolve emits these spans only when its context already carries a recording span; with none it emits nothing. Under `parentbased_always_on` each background resolve would otherwise be a new 100%-sampled root: about 150 spans/s against about 0.01/s today, sharing the 2048-span export queue with the customer Server spans the SLIs count. Background cost has its own counters; these spans measure the stage time a customer sees. The rule is a property of the context (is there a recording parent), so no background path can opt in by forgetting a marker. `source` is positive: `customer` is set by the /call dispatchers (`api.WithCustomerResolve`), and an unmarked resolve reads `unknown`. `budget_cause` is read from the stage's item errors, which a stage with `continueOnError` does not keep, so it appears on stages without it.

A stage's dial and client spans (`HTTP GET`, `HTTP POST`) are children of its stage span, so a trace shows the stage tree. On a call to a named endpoint, `url.full` is the endpoint's scheme, host and port. `failed` is a truncating exit; `item_errors` a stage that ran and recorded a failure (the resolve went on); `not_executed` a stage snowplow did not run (a write behind a failed stage, a refused write, a dry run). Status stays Unset, as for #1264. **No identity:** namespace, name and stage are author config; a span never carries a username, group, token, CN, Secret name, URL, query value or response content. The key set is closed (`TestF8_AttributeHygiene` in `internal/metrics`, `TestStageTrace_AttributesAreAClosedSet`).

Per-stage p50/p95/max for one RESTAction, from `otel_traces` (ClickHouse, durations in ms):

```sql
SELECT
    SpanAttributes['snowplow.restaction.stage']         AS stage,
    SpanAttributes['snowplow.restaction.source']        AS source,
    count()                                             AS n,
    quantile(0.5)(Duration)  / 1e6                      AS p50_ms,
    quantile(0.95)(Duration) / 1e6                      AS p95_ms,
    max(Duration) / 1e6                                 AS max_ms
FROM otel_traces
WHERE ServiceName = 'snowplow'
  AND SpanName = 'restaction.stage'
  AND SpanAttributes['snowplow.restaction.namespace'] = 'krateo-system'
  AND SpanAttributes['snowplow.restaction.name']      = 'dashboard-inbox'
  AND Timestamp > now() - INTERVAL 1 HOUR
GROUP BY stage, source
ORDER BY p95_ms DESC
```

The `source` split matters: a refresher or prewarm stage runs on a different clock than a customer's. Traces are tail-sampled at the collectors (every error trace, 5% of the rest), so read these as a sample of the distribution, not a count.

### Self-loopback recursion guard — cycle and depth stops (#1274)
Defined in `internal/cache/nested_loopback_guard_metrics.go`; on OTLP in `internal/metrics/nested_loopback_guard_metrics.go`.

A RESTAction stage that calls snowplow's own `/call` (a trusted self-loopback, by any of snowplow's own Service DNS forms on `URL_SELF`'s port) carries its descent path and depth. The HTTP edge of the next hop stops a recursion before it resolves. Since #1274 the ingest trusts the short Service-name forms the portal's `snowplow-endpoint` uses, so these stops now also fire for chains through that endpoint.

| series (expvar and OTLP) | labels | meaning | healthy range |
|---|---|---|---|
| `snowplow_nested_loopback_guard_stops_total` | `kind` {cycle, depth}; expvar `map[kind]` | `cycle`: the hop's own node was already on its descent path, so the raw CR was served instead of recursing. This is the designed stop for a self-referential RESTAction; it is logged at INFO, `http-edge nested resolve cycle-stop`, metadata only. `depth`: the depth-8 backstop answered 508 for a non-cyclic chain that went too deep; it is logged at WARN | `cycle` tracks the self-referential RESTActions being resolved and is not an alert. `depth` should stay **0**; a non-zero value is a chain the ancestor set could not see, and needs investigating. Both cells are present at 0 from process start; with the cache off the key is absent (CFG-1) |

### Types of which nothing is heard
Defined in `internal/cache/watch_signs_expvar.go`; on OTLP their number is the state `watch_quiet` of `snowplow_informer_servable`.

| series (expvar) | value | meaning | healthy range |
|---|---|---|---|
| `snowplow_watch_quiet` | `{types, seconds_since_last_sign: {<gvr>: s}}` | the types whose watch has sent periodic signs before and on which nothing at all has come for more than 75 s, or whose end of that is not through yet. A type that never sent one is here only when nothing has come on its own watch for that long and that watch is not open. A watch that was opened counts only as long as it is open. While a list is streamed anew nothing counts as come before it is whole. Answers made from them say `X-Snowplow-Serve-Outcome: stale`. With the cache off the key is absent (CFG-1) | **0** types. All types at once: the API server does not answer. One type: its watch does not |

### Requests whose sign-in could not be judged
Defined in `internal/cache/sign_in_unknown.go`; on OTLP in `internal/metrics/sign_in_unknown_metrics.go`.

| series (expvar and OTLP) | labels | meaning | healthy range |
|---|---|---|---|
| `snowplow_sign_in_checks` (expvar only) | expvar `map{stands, ended, cannot_tell, blocked, no_secret}` | the questions whether a sign-in still stands (`GET /refreshes` without a query, `docs/howto-frontend-live-refresh-sse.md` §12), by outcome. Only tokens without another fault than their audience are counted | `stands` and `ended` as people sign in and out. `cannot_tell` stays flat; a climb means that the Secrets in `AUTHN_NAMESPACE` are not being followed and the apiserver doesn't answer within a second either. `blocked` rises for moments only; if it climbs steadily, look at the log of authn. `no_secret`: people without a credential Secret of their own, or one that was deleted |
| `snowplow_sign_in_check_reads` (expvar only) | expvar `map{read, failed}` | the reads of one person's Secrets from the apiserver for those questions, when memory wasn't sure; `failed` is part of `read` | single ones, when people sign in and after a break of the watch. A steady climb of `read` means that the Secrets are not being followed, or that somebody keeps asking about a person without a Secret |
| `snowplow_sign_in_unknown_total` | none | requests to `/refreshes` (without the questions in the row above), the browser telemetry intake and `/debug/*` answered `503` with `Retry-After` because snowplow could not tell at the moment whether the sign-in still stands. The first one of a pod logs WARN `auth.sign_in_unknown`; neither names anybody | **0**. While it climbs, pages of this pod don't update by themselves; see `howto/operating.md`, "The debug surface is authenticated AND authorized". Present at 0 from process start; with the cache off the key is absent (CFG-1) |

### Exchanges for a token made out to a target
Defined in `internal/authn/target_token.go`; on OTLP in `internal/metrics/target_token_metrics.go`. The setting: `howto/target-tokens.md`.

| series | labels | meaning | healthy range |
|---|---|---|---|
| `snowplow_target_token_exchanges_total` (expvar and OTLP) | `outcome` = `issued` \| `refused` \| `rate_limited` \| `unavailable` \| `timeout` \| `unusable` \| `deferred` | exchanges with authn for a token made out to a service in the chart value `targetTokens` | `issued` only. Present at 0 from process start, with the cache off too |
| `snowplow_target_token_exchange_ms` (OTLP) | `outcome`, without `deferred` | how long each exchange that was sent took | under 2000 ms, where an exchange ends |
| `snowplow_caller_token_calls_total` (expvar and OTLP) | none | calls of RESTAction stages that carry the caller's own token to a server that is neither a configured target nor snowplow itself, while `targetTokens` is not empty | 0, when every service that gets a token is listed (`howto/target-tokens.md`) |

### RAFullList serve path — the cheap Go-slice serve for big LISTs
Defined in `internal/cache/bindings_by_gvr_metrics.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_ra_full_list_serve` | `map{hit, repopulate, verified_slice, fallback}` serve-outcome counters for the RAFullList cell | admin's first compositions `/call` should drive `hit`+1 over a warm prewarm-pinned cell; rising `fallback` = the cheap path is not engaging |
| `snowplow_ra_full_list_memo` | per-(RA × sliceShape) sliceability verdict snapshot | diagnostic for the RAFullList failure modes |
| `snowplow_sliceability_reverify` | async sliceability-reverify worker counters | evidence the stuck-false reverify path is firing (informer event → re-verify) |
| `snowplow_bindings_by_gvr_delta_skipped_non_typed` | `uint64` — delta-event objects neither typed nor convertible, and DROPPED | **0**. Non-zero = an RBAC object the typed conversion refuses: the bindings-by-GVR index drops its events and the RBAC snapshot leaves it out, until an event delivers it convertible (nothing rebuilds the index, #1458) |
| `snowplow_informer_unrenderable_store_items_total` / `_cells` (**#624**; OTLP twin `snowplow_informer_unrenderable_store_items_total{site,gvr}`, hand-wired) | `uint64` total, plus a `"site\|gvr"` map, with `site` = `list_decoded` / `list_raw` / `get`. Counts informer serve reads that were failed **CLOSED** (served=false, so the read fell through to the apiserver) because a store slot could not be rendered by the shared converter (`store_item.go`) | **0**. Non-zero = a store holds a shape that the serve paths cannot render, for example a new typed transform or a metadata-only slot. The reads stay correct, because they go to the apiserver, but the cache is bypassed for that GVR. Before #624 these slots were silently DROPPED, which is how every RBAC LIST served `items: []`. Zero is health only alongside a non-zero served-LIST count for the same GVR |
| `snowplow_prewarm_resident_units_dropped_total` (**#647**; OTLP twin `snowplow_prewarm_resident_units_dropped_total{reason}`, hand-wired) | map `reason` → `uint64`, closed set `get_failed` / `decode_failed` / `no_static_target`, all emitted. Counts RESTAction units that the resident enumeration (RBAC-shift reseed, learned-class seed, #258 rotated filter) DROPPED because it could not derive the RESTAction's target GVR. A dropped unit is reseeded for nobody, so its cells for the rotated or newly learned identities stay cold until a customer read refills them | `get_failed` and `decode_failed` are **0**. `get_failed` is the #647 signature: one per RESTAction per run while the lookup ran with no identity (98/run on 057). `no_static_target` is non-zero and stable per cluster (a RESTAction with no static userAccessFilter target; the boot seed seeds it for nobody either) |

### Apistage content fill: which list a burst rebuilds, and why (#710)
Defined in `internal/resolvers/restactions/api/apistage_fill_metrics.go`. A **fill** is one reader taking the content-cell MISS branch of `apistageContentServe`: it builds the whole-list envelope (`dispatchViaInformer`), decodes it (`parseListEnvelope`) and Puts it. #710's OOM was N concurrent fills of the same few lists. `reason` is a closed set: `absent` (a plain miss), `known_stale` (a #547 read-through), `refresh_forced` (a refresher re-resolve triggered by the cell's GVR), `reanchor` (#854: the stored cell is an incremental list cell that stopped trusting itself — servability epoch, lost event, type-level event or comparator divergence — so a full fill re-anchors it), `changed` (#1928: the stored copy is a plain one and its object or list has changed since it was read). The closed-label series also go to OTLP, hand-wired in `metrics.go` under the same names. `by_gvr` and `by_ra` stay expvar-only, because their keys come from the cluster's data.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_apistage_content_fill_total` | map `reason` → fills started | tracks cold first loads and dirty lists; read it with the duplicates |
| `snowplow_list_incremental` (**#854**, `internal/cache/list_cell_expvar.go`) | map — the incremental LIST content cells: `live`, `anchors` / `anchor_skipped`, `reads`, `generations` (bodies built from informer deltas), `restamps` (a stamp advanced with no change), `applied_keys`, `decodes` (objects re-decoded — only changed ones), `rebinds` (byte-equal re-deliveries moved to the indexer's current slice), `items_built`, `rawjson_built` (envelopes built on demand), `pending_recorded`, `passes` / `suspects` (shadow comparator; readers' reads make a pass due, the refresher's own read of the list does not, so `passes` stands still when nobody reads; a new suspect is followed by one more pass at once), `pass_ns_total` (**#1719**: the wall time of the passes; OTLP `snowplow_list_compare_pass_total{stat=passes\|ns}`. The rate of `ns` divided by 1e9 is the number of cores the passes keep busy; it reads higher when they wait for a core), `refresh_skipped` (refresher re-dispatches of a content key the cell made unnecessary), `gen_alloc_bytes_total` / `_max` / `gen_alloc_count` (bytes each generation copied), `anchor_settling_keys` (**#882 F2**: keys an anchor took from the informer because an edit landed while the fill ran — pending or in flight — instead of aborting), `unanchors` (map reason → count: `servability_epoch`, `not_servable`, `lost_event`, `type_event`, `divergence`, `evicted`, `deleted`, `replaced`, `anchor_raced` — since #882 only a key whose bytes differ with no pending or in-flight edit to explain it, `anchor_abandoned` (a fill that ended before its anchor: not servable, malformed envelope), `anchor_unreadable`, …), `divergences` (map reason → count: `key_mismatch`, `obj_src`, `mutated`) and `divergence_total` | `divergence_total` **must be 0** — any other value is a bug (the cell was dropped and re-filled). Steady state: `refresh_skipped` and `generations` climb with object events while `snowplow_apistage_content_fill_total` stays flat; `rawjson_built` stays ~0 (only debug surfaces build an envelope); `gen_alloc_bytes_max` ≈ one chunk (√N slots), not the table |
| `snowplow_apistage_content_fill_duplicate_total` | map `reason` → fills started while another fill of the **same** content key was already in flight: the herd, counted directly | **= `join_refused_total`** since #710 PR-1 coalesced fills: a duplicate now happens only when the epoch rule refuses a join. Before PR-1, 64 concurrent readers of one known-stale list gave 63; after, 0 |
| `snowplow_apistage_content_fill_bytes_total` | map `reason` → raw envelope bytes produced | the memory driver; decoded trees are about 10× this |
| `snowplow_apistage_content_fill_joined_total` (**#710 PR-1**) | map `reason` → readers that **joined** an in-flight fill of their content key instead of filling (single-flight, `apistage_fill_flight.go`) | under a burst, ≈ readers − fills. The share joined / (joined + fills) is the coalescing win |
| `snowplow_apistage_content_fill_join_refused_total` (**#710 PR-1**) | map `reason` → readers that found an in-flight fill but did **not** join it: the cell's coordinate moved after the flight started (epoch-at-entry rule, so nobody gets a body older than its own fill would). They lead the next flight, so each is also a fill and a duplicate | low; tracks writes to a list during its fill |
| `snowplow_apistage_content_fill_join_waiting` (**#710 PR-1**) | gauge: readers waiting on an in-flight fill now | transient; returns to 0 |
| `snowplow_apistage_content_fill_not_servable_total` | `uint64`, fills whose dispatch the informer could not serve (no bytes; the call falls through) | low |
| `snowplow_apistage_content_fill_inflight` / `_inflight_bytes` | gauges: fills and raw bytes in flight **now**. A fill's bytes are held from the envelope's build to the end of its serve | bounded by the admission ceiling once #710 PR-2 lands |
| `snowplow_apistage_content_fill_inflight_peak` / `_inflight_bytes_peak` | high-water marks since boot, so a poll cannot miss a burst | the burst's real peak |
| `snowplow_apistage_content_fill_duration_ms` | histogram of one fill, from dispatch start to the end of parse and Put: cumulative `le_10`…`le_10000`, `le_inf`, `count`, `sum_ms`, `max_ms` (OTLP: a real histogram, same bounds) | the input to PR-2's predicted admission wait |
| `snowplow_apistage_content_fill_admission_wait_ms` (**#710 PR-2a**; OTLP histogram `{class}`) | map `class` → one flight's wait for memory admission (`apistage_fill_admission.go`): cumulative `le_*` buckets, `count`, `sum_ms`, `max_ms`. **Users never queue** (owner ruling 2026-10-15): a flight led or joined by a customer is admitted at once (`customer` samples are 0 ms); only `background` (refresher, refresh_forced, prewarm) queues, FIFO, admission taken BEFORE the dispatch (a queued flight holds a ticket, not an envelope) | `customer` ≡ 0. `background` grows under memory pressure and while users are active (they squeeze it; no aging): its cost to freshness shows on `snowplow_refresher_dirty_to_fresh_ms` |
| `snowplow_apistage_content_fill_admission_queued` (**#710 PR-2a**; OTLP gauge `{class}`) | map `class` → flights waiting for admission now. Only `background` ever queues; a customer that joins a queued background flight admits it at once | `customer` ≡ 0; `background` 0 at rest |
| `snowplow_apistage_content_fill_admission_timeout_total` (**#710 PR-2a**; OTLP `{class}`) | map `class` → BACKGROUND flights not admitted before the write deadline: their refresher/prewarm readers got a **503** stage error, the refresh Put was declined and the existing cell keeps serving (D1: no fall-through to the apiserver). No customer request receives it | `customer` ≡ 0; `background` 0 at rest — a rate means the refresher is being starved |
| `snowplow_apistage_content_fill_admission_inflight_weight` / `_peak` (**#710 PR-2a**; OTLP gauge for the first) | estimated bytes of the fills admitted now (raw envelope × the GVR's decode expansion) and its high-water mark. The gate admits only while this fits under the shared `cache.AdmissionCeiling` ((GOMEMLIMIT − live heap) − GOMEMLIMIT/8); a lone fill always runs | ≤ the ceiling, except one fill alone on an empty gate |
| `snowplow_apistage_content_fill_admission_over_ceiling_bytes` / `_over_ceiling_bytes_peak` (**#710 PR-2a**; OTLP gauges) | how far the admitted weight sits past the ceiling now, and its high-water mark: customer (and, with PR-2b, debt) fills never queue but still count, so this is the excursion users cause. The early warning for the memory residual the owner accepted (ruling 2, decided on bench run 8) | **0** when users fit; the peak under a first-load burst is the run-8 datum |
| `snowplow_apistage_content_fill_by_gvr` | map GVR → `{fills, duplicates, joined, bytes, items_total, max_bytes, max_items, duration_ms_ewma, duration_ms_max, decode_expansion, admission_predict_ratio}`. `decode_expansion` (**#710 PR-2a**) is the admission gate's calibrated live-heap growth per raw byte (0 = still on the 16× seed; the first measured fill replaces it, then it rises at once and decays slowly). `admission_predict_ratio` is exact ÷ predicted raw size of the envelope the gate admitted before the dispatch (the key's resident cell, else the partition's item count × bytes per item, …) | names **which list**; expansion ~10–15× under a soft limit; predict ratio ≈ 1 |
| `snowplow_apistage_content_fill_by_ra` | map RESTAction `ns/name` → `{fills, duplicates, bytes, max_items}`; `(unattributed)` = a fill no Resolve attributed | names **which RESTAction** from the same sample (LOG_LEVEL=warn ships no Debug line) |

CPU profiles carry the pprof labels `apistage_fill_gvr`, `apistage_fill_reason` and `apistage_fill_ra` on the fill's dispatch and parse. Heap profiles do not record labels. The Debug line `apistage.content_fill` is rate-limited to 1/s and carries a `suppressed` count. It never names the object or the requester.

### Apistage stale serve (D2): show stale, refill at once, push (#710 PR-2b)
Defined in `internal/resolvers/restactions/api/apistage_stale_debt.go`, with the write point in `internal/handlers/dispatchers/stale_write_point.go` and the owed-push marks in `internal/cache/stale_serve.go`. Owner ruling: a customer read inside an **armable** resolve (restactions, widgets) that finds its identity-free content cell **known-stale** (#547) is served that cell **at once**. In the same locked step, the content key opens (or joins) a **debt**:
- an immediate refill at the `debt` admission class, which never queues;
- the refill is non-droppable: on failure it retries with backoff (10 ms doubling to 5 s) until a fill whose epoch is at or after the stale mark commits;
- on commit, each **committed** dependent customer cell is re-resolved at once through its refresh handler, outside the refresher queue, and its `/refreshes` signal is published. Why a re-resolve did not replace the cell decides its fate:
  - it **completed but its Put was declined**: the stale-derived cell is evicted (compare-and-evict, never a newer entry), so the pushed refetch is a fresh fill;
  - it **failed** (transport, timeout, a resolve error): the cell is **kept** (#547: never evicted on failure), and the replace retries on the same backoff, non-droppable, counted overdue once past 10 s.

**The write-point guarantee** (Diego: "serving stale data is correct only if the updated value will be served later in few seconds"). Whether a response can be corrected is exactly known only at the dispatcher's write point, after the whole Put-gate chain:
- **accepted Put** (the refresh header is armed): the dependent is *committed*. Its key gets an **owed-push mark**, and the stale body is written;
- **No other Put site may store a stale-derived body.** The widgets external-TTL Put is never armed, so on a stale-derived pass it stores nothing (it would bake stale into a fresh-looking cell for up to the TTL); the re-run stores the fresh body.
- **declined Put** (stage error, external, UAF, sensitive, ext-TTL, a refused `PutIfGen`): the dependent is *withdrawn*. The stale body is **never written**: the request re-runs once with D2 disabled (its content reads read through, never queued) and serves that fresh body. The re-run is counted as the same request: like a demand revalidation it skips the L1 lookups, the customer-in-flight mark and the live-caller observation, and its `dispatcher.call.complete` record carries `l1_hit="stale_rerun"`.

`/refreshes` has no replay. The owed mark therefore carries the push to a tab that arms **after** the replacement was published: on arm, a key whose mark is set and whose cell is no longer stale-derived (replaced **or evicted**) gets `event: refresh` at once. The mark is cleared when a refresh reaches an armed tab. It survives the cell's eviction, and the set is bounded by the L1 store's own entry budget (oldest dropped first).

**Customer-triggered refresh is never queued.** A debt's dependent re-resolve runs through the refresher's resolve, which stamps the refresher origin, and a #547 demand revalidation is started by a user's hit. Both carry `cache.WithCustomerTriggeredRefresh`, which the content-fill gate (bypass class, labelled `debt`) and the nested-resolve gate (a customer tree) check **before** the origin rule. Every content input of the re-resolve is therefore dispatched at once, ahead of background work.

Substrate fills (a nested resolve that re-scopes the L1 key, such as the RAFullList) are out of the sink's scope and read through, so a stale body is never baked into a cell that later resolves read as input. Non-armable readers (no push path) keep #547's read-through. The bar is `stale_to_push` p95 ≤ 3 s and max ≤ 10 s, with 1 s as the target. Every series below is on expvar and on OTLP, and only `stale_serve_total{reason}` and `stale_serve_withdrawn_total{reason}` are labelled.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_apistage_stale_serve_total` | map `reason` (`known_stale`) → customer reads served a known-stale content cell at once | the stale-serve share of hits, reported by the bench |
| `snowplow_apistage_stale_to_push_ms` | the apistage series of the every-layer `snowplow_stale_to_push_ms` (below, #1062): the **same samples** as `{layer="apistage"}`, kept under its #710 name for the bench. Since #1062 a sample ends when the replacing frame is **written** to a stream (not at the publish), including the owed-push frame of a tab that armed later | **p95 ≤ 3000, max ≤ 10000**, target 1000 |
| `snowplow_apistage_stale_serve_age_ms` | histogram: the age of the body served stale (since its known-stale window opened) | diagnostic |
| `snowplow_apistage_stale_debt_open` / `_debt_oldest_age_ms` | gauges: ACTIVE debts and the age of the oldest, from its current viewed episode (parked debts excluded, #740) | **0** at rest; back to 0 within 10 s after a burst |
| `snowplow_apistage_stale_debt_parked` | gauge: debts PARKED because their refill failed and nobody views a dependent (the cell is kept and served; not retried, not overdue). An arm of a dependent or a new stale serve resumes one and restarts its overdue clock; any accepted fill of the content at or after its mark retires it (#740) | informational, **not** an alert |
| `snowplow_apistage_stale_debt_retries_total` | failed refill attempts. Since #740 a failed refill joins the content cell's viewer-gated retry chain (`snowplow_stale_retry_*`, source `debt`): a refused fill is retried at once, any other failure at 1 s doubling to 60 s, **only while a dependent's tab is armed** | low |
| `snowplow_apistage_stale_overdue_total` | debts open past 10 s, and dependent replaces still failing past 10 s from the serve, counted **once** each, with one WARN `apistage.stale_debt_overdue` / `apistage.stale_replace_overdue` (metadata only). Both keep retrying while viewed (#740); there is no breaker | **0**. Alert on rate > 0 |
| `snowplow_apistage_stale_replace_retries_total` | failed dependent re-resolves (the cell is kept); retried on the dependent cell's viewer-gated chain (#740) | low |
| `snowplow_apistage_stale_replace_identical_total` | **#1321.** done dependent replaces whose cell then held exactly the body the stale-derived response was written with: the client already has those bytes, so no frame was published (the ledger closed the serve `close="identical"`) | informational |
| `snowplow_apistage_stale_serve_withdrawn_total` | map `reason` (`unarmable`) → stale serves withdrawn at the write point because the Put was declined; the response re-ran fresh | low; each costs one extra resolve |
| `snowplow_apistage_stale_push_total` | replacement publishes that found an armed tab | ≈ committed stale-served dependents |
| `snowplow_apistage_stale_push_unarmed_total` | replacement publishes that found no armed tab yet; the owed mark announces the key when a tab arms | informational, **not** a guarantee failure (a tab that never arms has nobody looking at stale data) |
| `snowplow_apistage_stale_owed_open` | gauge: keys written stale whose fresh value has not yet reached an armed tab | small; drains as tabs arm |
| `snowplow_apistage_stale_owed_arm_emits_total` | refresh events emitted at `/refreshes` arm time for a key whose replacement was published before the tab armed | tracks `stale_push_unarmed_total` |
| `snowplow_apistage_stale_owed_dropped_total` | owed marks dropped by the L1-capacity bound before reaching a tab: **a guarantee failure** | **0**. A bench gate |
| `snowplow_apistage_stale_owed_settled_total` | **#1321.** owed marks cleared because the replacement's bytes equal every stale-derived body written under the mark: no push is owed. A mark two different bodies were written under is never settled (it still owes a frame) | informational |
| `snowplow_apistage_stale_dependent_unresolved_total` | debt-lane re-resolves that completed but whose Put was declined; the stale-derived cell is evicted and the push still goes out | low |

### Stale serve → push, for every layer (#1062)
Defined in `internal/cache/stale_push.go`. The #710 goal times **every** stale page a customer is given, whichever layer served it, with one mechanism:
- **A stale serve** is an armed customer response (it stamped `X-Snowplow-Refresh-Key`) written with bytes snowplow knows may be stale. It is labelled with `layer`:
  - `l1`: an L1 hit on a cell with an open invalidation→fresh window or a known-stale stamp (the restactions, widgets and widgetContent hit sites);
  - `apistage`: a stale-derived body, either the D2 cold serve that committed, or a hit on such a cell before its replace landed.
  An unarmed response (external-TTL widget) is not counted: nothing can push to it. A nested cell read inside a resolve is not a response. `resolved_cache.stale_served_total` therefore counts more: every Get hit on a dirty cell.
- **Replaced**: the key's cell stops holding the stale bytes. Either an accepted Put of a non-stale-derived body whose resolve began at or after the serve's latest dirty mark (a Put that began earlier carries the pre-change state), or the key leaves the store.
- **Pushed**: the `/refreshes` handler **wrote** a frame for the key (a write, not an offer) after the replacement, or wrote a resync frame to a stream armed for it. The sample is `stale_to_push_ms{layer}` = push − serve.
- **Identical (#1321)**: a frame is published only for a Put that changed the stored bytes. A replacing Put whose bytes **equal the bytes the client was served** corrects nothing on the client and no frame follows it, so it closes the serve itself at the Put (`close="identical"`; the sample is Put − serve, and past 10 s it counts unreplaced like a late push). Per client, like a frame: when the replacing bytes equal the user's **newest** serve of the key, every replaced serve of that user closes. A Put that began before the serve's mark proves nothing, even with equal bytes.
- **The client is the requester, not the key.** An L1 key is shared by a whole RBAC class, and a widgetContent key by every user. So each serve carries its requester's subject digest (`cache.StaleSubject`: the process-keyed digest of the username, in memory only, never logged), and each `/refreshes` stream carries its authenticated user's. A frame written on a stream closes only that user's serves of the key. One user's frame never closes another user's stale serve, so a stranded client (#1081) shows as unreplaced. The grain is the user, not the tab: two tabs of one user are one client, so a strand on the second tab is hidden while the first is pushed (the server cannot tell tabs apart without client coordination). The unit is a serve, not a viewing episode: a tab that refetches stale twice before the replacement yields two samples.
- **A client without a stream** cannot be pushed. Its serve is **not** counted unreplaced while no stream **of its user** is armed for its key (nobody is viewing a live page, #740). It stays open: a stream that arms later and is written a frame records the full delay (#710 F2). Serves never pushed leave only through the L1-capacity bound (`close="dropped"`). `stale_serves_open` shows them.
- **#740 resume**: a parked D2 debt that resumes restarts its dependents' apistage clocks at the resume.

| expvar (map by `layer`) | meaning | healthy range |
|---|---|---|
| `snowplow_stale_to_push_ms` | histogram per layer (cumulative `le_*`, buckets at exactly **1000 / 3000 / 10000**, plus `count`, `sum_ms`, `max_ms`): stale serve → the replacing frame written | **p95 ≤ 3000, max ≤ 10000**, target 1000 |
| `snowplow_stale_unreplaced_total` | stale serves not replaced within the 10 s max, counted **once** each: pushed after > 10 s, or still unpushed 10 s after the serve while a stream of the serve's user is armed for the key (one WARN `cache.stale_push_unreplaced` per layer per scan, metadata only) | **0**. Alert on rate > 0 |
| `snowplow_stale_serves_total` | stale serves timed | the stale share of armed responses |
| `snowplow_stale_serve_closes_total` | map `layer` → `close` (`pushed`, `dropped`, `identical`) | `dropped` is serves no stream ever pushed; `identical` (#1321) is serves whose replacing bytes equalled the served ones (no frame needed) |
| `snowplow_stale_serves_open` | gauge: serves waiting for their replacing frame, including those no stream has armed | small; drains as frames are written |

On OTLP the same five series carry the attribute `layer` (and `close`), read from the same snapshot.

**Viewer-gated retry (#740).** After a known-stale cell's refresh fails, it keeps being served (#547). It is retried **only while a `/refreshes` tab views it**: an armed key in its dependent set, which is the cell itself for a failed refresh or revalidation and the dependents' keys for a D2 debt. A refresh that has failed for good (its budget used up, a refusal, a declined store) opens the chain itself, without a read; its attempts run beside the refresher's workers. An attempt waits until a core is free after people, refreshes and running attempts, but at most 5 s once it is at the head of the line. No refresh of another answer waits for an attempt, however long it hangs; a change to the same answer waits until its running attempt ends (up to 5 minutes by default). There is one chain per cell for a person's request or a debt, and beside it the refresher's own, which alone waits in that line. A refused Put (the generation moved) is *transient* and retried at once, then on #690's 10 ms → 5 s backoff. Every other failure is *genuine* and backs off from max(1 s, the failed attempt's own duration), doubling to a 60 s cap. A suppressed key opens no chain. When nobody views the cell, the chain is abandoned; an arm resumes it with an immediate attempt. When the refresher's retry has failed and no person has tried, each open stream is told once to read, and when a person's request has failed too (not awaited for the shared shell of a widget, which no person's request renews) the answer is marked as one that may be old (`failed_renewal.go`): its digest ends in `.old`, and the page is told. Every series below is on expvar and on OTLP; the labels are closed sets.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_stale_retry_total` | map `kind` (`transient`, `genuine`) → `source` (`background`, `demand`, `debt`) → retries scheduled | low; tracks failing upstreams that someone is viewing |
| `snowplow_stale_retry_chains_active` | gauge: chains scheduled or running, at most two for each cell (`background`, and `demand` or `debt`) | **0** at rest |
| `snowplow_stale_retry_viewers` | gauge: armed dependent keys across the active chains | ≈ the tabs looking at failing cells, twice for a cell with two chains |
| `snowplow_stale_retry_abandoned_total` | map `reason` (`no_viewer`, `evicted`) → chains stopped | informational: nobody was looking |
| `snowplow_stale_retry_resumed_total` | abandoned chains resumed by an arm | informational |
| `snowplow_stale_retry_backoff_ms` | gauge: the longest pending wait | **60000** sustained = a persistent upstream failure someone is viewing; alert |

The customer cell a stale serve fed is stored with `ResolvedEntry.StaleDerived` (metadata only). A HIT on such a cell before its replacement lands is armed and refreshes the key's owed mark.

### Prewarm — boot warm-up completion + walk coverage

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_prewarm_complete` (`internal/cache/prewarm_complete_metric.go`) | `map{done:0/1, elapsed_ms}` — `done=1` once `Phase1Done` flips (Phase 1's half of `/readyz`; since #1231 Ready also needs `snowplow_rbac_snapshot_complete`); `elapsed_ms` = process-start→done, `-1` until flip | `done` reaches `1`; `elapsed_ms` is the cold-start-to-ready time |
| `snowplow_readyz_backstop_fired` (`internal/handlers/dispatchers/readiness_backstop_metrics.go`) | `int` — readiness flipped via a backstop arm instead of the first-nav happy path. **#402: exactly ONE per readiness release** (recorded only by the Step 7.6 exit recorder, from the same classification as the `prewarm.phase1.readiness_exit` outcome), with ONE `readyz.backstop.fired` ERROR carrying the most specific `reason`: `phase1_timeout` / `pip_global_timeout` / `canceled` (deadline release, = the `deadline_cause`), `boot_error`, `seed_panic` (also when the latch had fired: the seed aborted mid-flight), and **#401** `no_sa_endpoint` / `no_dyn_client` (Phase1Warmup could not start the walk; outcome `boot_aborted`). `seed_incomplete` is **retired** (it was the second count of a deadline / boot error) | **0** on a healthy boot; any non-zero = a FAILED-but-serving (Ready-degraded) boot — alert |
| `snowplow_phase1_readiness_exit` (`internal/handlers/dispatchers/phase1_readiness_exit.go`, **#407**; expvar only, no OTLP mirror) | JSON object, **set once per process** at the readiness flip, from the same record (same sync.Once, same values) as the `prewarm.phase1.readiness_exit` line: `outcome`, `deadline_cause`, `abort_cause` (**#401** enum, set only for `outcome=boot_aborted`: `no_sa_endpoint` / `no_dyn_client`; `deadline_cause` is then empty, and `abort_cause` is empty on every other outcome), `latch_fired`, `elapsed_ms`, `since_process_start_ms`, `nav_latch_armed`, `nav_boot_passes`, `nav_units_total` / `nav_units_seeded` / `nav_units_remaining`, `cohorts`, the bounded failure counts `nav_units_expected_deny` / `nav_units_operational_failure` / `nav_units_aborted`, `nav_units_external` (**#594**: how many of `nav_units_total` are external-backed — their apiRef RESTAction declares an `endpointRef`. Those units are seeded LAST, so this is what makes a cut READABLE: `nav_units_aborted <= nav_units_external` means the deadline fell only on cells that have no dep edges and can never publish; `nav_units_aborted > nav_units_external` means it reached the internal population and the budget is genuinely short), and per-step `walk_ms` / `sync_wait_ms` / `content_prewarm_ms` / `seed_ms` (`-1` = step not run). **Before the exit it says where phase 1 is**: `reason` (the stage, as in the line `readyz.state`), `unsynced_rbac_informers` and `since_process_start_ms`, and no other key, so "not yet exited" = no `outcome` key. Ungated on `CACHE_ENABLED` (a readiness surface; the cache-off exit is `none-configured`). Exists because the line is INFO on a latch exit and production runs `LOG_LEVEL=warn`: on the normal path this map is the only place the per-step timings and nav counts can be read. Counts, ms and code-defined enums only, never an identity or widget name. `nav_units_seeded` here is the BOOT pass's count frozen at the flip; it is not the cumulative keepwarm `units_seeded` | healthy = `outcome=latch`, `nav_units_remaining=0`. A pod that stays NotReady: `reason` names the stage it is in. Read `*_ms` to see where boot time went |
| `snowplow_phase1_deadline_released_total` (`internal/handlers/dispatchers/phase1_readiness_exit.go`; OTLP mirror `snowplow_phase1_deadline_released_total`, hand-wired in `internal/metrics/metrics.go`, **#397**) | `int`, **0 or 1 per process**: 1 iff readiness was released by the boot-seed ctx (`pipGlobalTimeout`) or the `PHASE1_TIMEOUT_SECONDS` parent expiring BEFORE the first-nav latch fired (`prewarm.phase1.readiness_exit` `outcome=deadline`). Narrower than `snowplow_readyz_backstop_fired`, which also counts seed errors / panics (one per readiness release, #402). This one answers exactly "was Ready time-released?". **Caveat:** a shutdown mid-boot (SIGTERM cancelling the seed / PHASE1 ctx before the latch, `deadline_cause=canceled`) is also recorded as `outcome=deadline` and ALSO sets this to 1. Check `deadline_cause` before reading a 1 as a slow boot: only `phase1_timeout` / `pip_global_timeout` mean the budget ran out | **0**. A 1 = the pod went Ready with nav-widget units still unseeded. Read the `prewarm.phase1.readiness_exit` WARN for `nav_units_remaining`, the failure-class counts and the per-step `*_ms` |
| `snowplow_phase1_readiness_exit_total` (`internal/handlers/dispatchers/phase1_readiness_exit.go`; OTLP mirror `snowplow_phase1_readiness_exit_total{outcome}`, hand-wired in `internal/metrics/metrics.go`, **#736**) | map `outcome` → `int`, one key per outcome of the **closed** set `latch` / `deadline` / `boot_error` / `seed_panic` / `seed_returned` / `boot_aborted` / `none-configured`: **1** at the outcome that released this process's readiness, **0** at every other (all 0 before the exit). It names EVERY release: the #397 detector above is deadline-only, and `snowplow_readyz_backstop_fired` counts `deadline` / `boot_error` / `seed_panic` / `boot_aborted` but carries no outcome, while `seed_returned` and `none-configured` moved neither. A seed that panics AFTER the latch fired reads `latch` here (every nav unit was processed) but still bumps the backstop (#402) | **`latch` = 1**. **Alert: once Ready, when `latch` ≠ 1** — any other outcome released readiness (and an outcome recorded outside the set would read all-zero, which this also catches). `none-configured` means nothing was warmed: alert on it only when the cache is on (with the cache off it is the expected outcome) |
| `snowplow_phase1_units_planned` / `snowplow_phase1_units_seeded` / `snowplow_phase1_apiref_pages_total` / `snowplow_phase1_eligible_no_continue_total` (`phase1_walk_pagination_metrics.go`) | apiRef-pagination walk planning/seeding counters (widgetContent cells planned, seeded, extra pages resolved, single-page widgets) | `units_seeded` reconciles with `units_planned` minus skips; pages ≫ page-cap × widget-count confirms the backstop raise |
| `snowplow_phase1_walk_children` / `snowplow_phase1_walk_zero_children_total` / `snowplow_phase1_walk_observations_total` (`phase1_walk_metrics.go`) | per-root boot-walk fan-out + zero-children observations | high zero-children ratio = roots resolving empty (RBAC/data gap, or the pre-barrier pass — the engine re-walk covers it) |
| `snowplow_phase1_configvars_skipped_total` (`phase1_configvars_watch.go`) | config-vars watch events skipped by the data-change gate (metadata-only churn, e.g. CDC traceparent re-stamps) | climbs harmlessly under CR churn; a boot re-drive fires only on real `config.json` change |

### Prewarm engine — the unified walk/seed worker
Defined in `internal/handlers/dispatchers/prewarm_engine_metrics.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_prewarm_engine_enqueued_total` | `uint64` — cumulative `enqueueScope` calls (every enqueue, even dedup-coalesced) | climbs during boot/re-walk/keepwarm |
| `snowplow_prewarm_engine_processed_total` | `uint64` — scopes fully processed by the worker | `processed ≈ enqueued − dedups` means the queue drained |
| `snowplow_prewarm_engine_requeued_total` | `uint64` — engine-owned boot-scope requeues (the F.4 deadline-cut resume) | small; unbounded climb = the resume bound regressed |
| `snowplow_prewarm_engine_yield_total` | `uint64` — worker parked because a customer `/call` was in flight (customer-priority yield) | >0 under customer load = the yield hook is working |
| `snowplow_prewarm_engine_pending_depth` | live queue depth | **0** once the worker drains; sustained non-zero across many scrapes = worker dead |
| `snowplow_prewarm_resolve_skipped_total` (**#1477**, `internal/handlers/dispatchers/background_resolve_skip.go`; OTLP twin `snowplow_prewarm_resolve_skipped_total{site,reason}`, hand-wired) | map `site` → `reason` → `uint64`: background resolves skipped BEFORE they ran. `site` is the closed set `restaction_seed` / `widget_seed` / `walk` / `content_prewarm`; `reason` the closed set `needs_request_extras`: a templated api-step `endpointRef.name` reads a dict key the background resolve does not carry (no request extras; a widget's apiRef RESTAction carries the widget's `spec.apiRef.extras` and declared identity) and the resolver does not write itself (a stage name, an errorKey, `slice`), or reads its input in a way the analysis cannot follow. Rendered with the key missing, the name selects a Secret no customer's request would, the stage misses its endpoint, and no customer key can match the cell (customer keys fold the extras the request carries). The one predicate is `restactionsapi.NeedsRequestExtras` (the generalisation of #113, whose RESTAction-seed skip is the `restaction_seed` cell). Every cell is published, so `0` is a reading. A skipped walk widget is not descended: its subtree is reached by the navigation that carries the extras | on a cluster whose RESTActions select their endpoint from a request extra (hub-spoke): grows by about the same amount every pass (one count per such unit per pass), while the background `unable to resolve api endpoint reference` ERROR lines for those units stay at 0; `0` on a cluster without such RESTActions |

### Phase-1 seed — per-target seed outcomes
Defined in `internal/handlers/dispatchers/phase1_pip_metrics.go` (+ siblings).

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_phase1_bindingset_seed_resolves_total` | `uint64` — seed UNITS resolved + written to per-binding L1 | climbs during seed; `0` after boot means no seed unit was written |
| `snowplow_phase1_bindingset_seed_failures_total` | `uint64` — grand-total seed failures (= rbac_deny + operational; back-compat) | interpret via the split below |
| `snowplow_phase1_seed_rbac_deny_total` | `uint64` — EXPECTED narrow-RBAC denies; cohort genuinely can't read the target | non-zero is **normal**; not re-enqueued |
| `snowplow_phase1_seed_operational_fail_total` | `uint64` — UNEXPECTED failures (ctx timeout/cancel, 5xx, transport, panic) | **0**. Non-zero = a real hole; these ARE re-enqueued |
| `snowplow_phase1_seed_fresh_skip_total` | `uint64` — seed units skipped because the cell is still fresh (boot-resume / keepwarm passes) | evidence the resume/sweep is incremental, not redundant |
| `snowplow_phase1_keepwarm_age_skip_total` | `uint64` — keepwarm sweep age-skips (cell young enough) | climbs with sweeps over a warm store |
| `snowplow_phase1_seed_skipped_stage_error_total` | `uint64` — seed Puts declined by the error-aware Put-gate: a stage error, or a genuine external touch | low; a climb = a systematically-degraded seed target |
| `snowplow_phase1_seed_skipped_declared_write_total` | `uint64` — seed Puts declined because the RESTAction DECLARES a write stage (#903 F1: never stored; the key is marked declined-external, so later passes skip it) | one per write RESTAction per cohort on the first pass, then flat; it is not a degradation signal |
| `snowplow_phase1_seed_skipped_requester_identity_total` | `uint64` — seed Puts declined because the body holds the identity it was resolved for: a `resolve: true` stage reaches a widget that declares `identityContext` (#1795: never stored in a shared cell; the key is marked, so later passes skip it) | one per such RESTAction or widget per cohort on the first pass, then flat; it is not a degradation signal |
| ~~`snowplow_phase1_seed_widget_uaf_preresolve_skip_total`~~ | **RETIRED in 1.12.42 (#561).** It counted #403's widget-seed units skipped BEFORE the resolve, because the widgets cell that followed was certain to be UAF-declined for every identity. #561 scoped the decline to identity-FREE classes and `widgets` is identity-BOUND, so nothing is declined there and there is nothing to skip — the pre-check, its counter and its OTLP instrument are deleted. Those widgets (the composition data grids) are now seeded like any other. | **The series stops; it does not go to zero.** On `/debug/vars` the key is simply absent from the document — the endpoint still returns 200 — and the OTLP counter stops being exported, so a query returns no rows rather than a 0. A consumer that keys on the name sees a missing key, NOT a 404. |
| ~~`snowplow_ra_full_list_uaf_bypass_total`~~ → **`snowplow_ra_full_list_uaf_cached_total`** | **INVERTED in #592, not renamed.** The old counter measured the 1.12.3 A-1 bypass: raFullList serves refused because the apiRef'd RESTAction declared a `userAccessFilter`. #592 removed that bypass (the key folds the #423 binding-set digest, so the class is identity-BOUND and the #561 argument applies), which would have pinned the old series at 0 forever — and a counter whose zero reads as health is not a detector, because an operator cannot tell "the bypass is gone" from "the bypass never fired". The replacement counts the opposite thing: raFullList cells **STORED** holding a narrowed body, ACCEPTED writes only (a generation-refused `PutIfGen` stored nothing and does not count) | **The old series stops; it does not go to zero** — same shape as the retired row above: the `/debug/vars` key is absent, the OTLP counter stops exporting, a consumer keyed on the name sees a missing key. **The new one is #592's acceptance number:** on 057, 31 RESTActions declare a `userAccessFilter` and the old counter recorded 35,328 bypasses, so after the roll this should move in their place. **0 here with UAF RESTActions live means the carrier is not caching and #592 has regressed** |
| `prewarm.coverage` | map — `{reached, lost, completed_passes_total, last_completed_pass_unix, reuse_passes_total, no_roots_passes_total, regressed_total, harvested_widgets, harvested_restactions, walked_roots}` (#220). **`reached` is the measure**: DISTINCT widgets the last COMPLETED walk pass actually reached — an absolute gauge, independent of pod uptime, so it is comparable across pods, restarts and versions. **`harvested_widgets` is NOT the measure and must never be read as coverage**: it is the harvester's cumulative UNION across every pass this pod ever ran, monotonic by design (it drops only on a confirmed deletion), so it **cannot fall when reachability collapses** — during the original #220 it read a healthy 177 throughout. It is published only for continuity with `/debug/harvest`. A pass that did not walk records NOTHING (so `walked_roots` is always the last REAL walk) and bumps one of two counters, kept apart on purpose: `reuse_passes_total` is an F.4 resume deliberately reusing the snapshot (**healthy**), `no_roots_passes_total` is a driver that meant to walk and found no roots (**a pod covering nothing**) | **`reached` is the row to watch.** The alarm is a set difference between adjacent COMPLETED passes — `lost = reached(t-1) − reached(t) − forgotten_recent` — and it is a **TRANSITION** alarm: it fires ONCE, on the pass that lost the widgets, then goes quiet while the loss persists. So **`lost = 0` means "no change since the previous pass", NOT "healthy"** — read `reached` for the standing level and `regressed_total` (which latches at ≥ 1 for the life of the process) for whether this pod ever observed a collapse; the `prewarm.coverage.regressed` WARN carries both levels and up to 5 example coordinates. Only a COMPLETED pass is evaluated and only a COMPLETED pass moves the baseline, so a partial pass and a no-roots pass can neither alarm nor become the thing the next pass is compared against. A legitimately DELETED widget is discounted by the gone-forget set and does not alarm. **TWO BLIND SPOTS, both by construction:** (1) a pod that **BOOTED already collapsed never alarms** — the alarm compares this process's own passes, so with `completed_passes_total` ≥ 1 and `regressed_total` = 0 the walk has been stable *since this pod started*, which says nothing about whether it started at the right level; (2) a **sustained run of PARTIAL passes means the alarm never evaluates at all** — `completed_passes_total` stops advancing while `reached` and `last_completed_pass_unix` go stale, so **watch `completed_passes_total` for movement**, a flat one with `walked_roots` > 0 is an alarm that has gone blind rather than quiet. Neither is solved in-process and neither should be: that comparison lives in the SLI dashboard, against the published `reached` gauge for the current version vs the prior version on the same cluster (correlated with the deletion rate to separate CRUD shrinkage from a reachability collapse). **Cost:** the forget sets are TWO generations, each bounded by the navigation widget set (tens) and replaced wholesale at each completed evaluation — deliberately **no cap and no timer**. A cap would silently drop explanations and manufacture false alarms on ordinary deletes; a timer is the started-once-never-stopped goroutine pattern this release has two open issues about |
| `snowplow_phase1_harvest_forgotten_total` | map keyed by harvester (`nav_widget` / `apiref`), plus `gone_verdicts` — harvested ENTRIES DROPPED because the object was confirmed gone (1.12.7 F6b/F6c), and the count of gone verdicts DELIVERED to the harvesters whether or not anything was held | `0` on a cluster where nothing is deleted. Climbs only when a deletion actually stopped a replay; counts removals, **not** hook firings, so it does not climb for gone objects that were never harvested. `nav_widget` can move by more than 1 per object (one entry per pagination tuple). **Read the forget counts against `gone_verdicts`:** both zero is a quiet cluster with nothing deleted; `gone_verdicts` climbing while the forget counts stay flat means deletions ARE arriving and none is being forgotten — the mechanism or the instrument is dead |
| `snowplow_phase1_widget_seed_failure_total` / `snowplow_phase1_restaction_seed_failure_total` | per-cohort×object failure maps | pinpoint which widget/RA broke which cohort |
| `snowplow_resolved_cache_hits_seed_attributable` | hits on cells the seed wrote (seed attribution) | the seed-is-actually-useful signal |
| `snowplow_prewarm_ref_denied_total` | `uint64` — #214: resourceRef RBAC denials observed on the PREWARM path (the content-prewarm walk resolves write-verb refs the identity may not hold) | non-zero is **normal** and expected. It is the `prewarm-path` cell of the map below, kept as its own key for continuity with what #214 published |
| `snowplow_ref_denied_by_origin` | map keyed by the DRIVER of the resolve that saw the denial (#563): `refresher`, `cohort-seed`, `prewarm-engine-boot`, `prewarm-path`, `background-unattributed`, `serve`. All six cells are always present, so a `0` is a reading and not a missing instrument | The five non-`serve` cells are **expected to be non-zero** — background walks resolve write-verb refs their identity does not hold, and those denials are Debug-logged, not WARN'd. **`serve` is the one to watch**: it counts denials hit by a real customer `/call`, each of which also WARNs with the requester's redact label, so `serve` climbing is a real access problem with an identity attached to it. **`background-unattributed` must stay 0** — it means a background driver reached the resolver without declaring itself, i.e. the attribution has a hole; the static census in `internal/handlers/dispatchers/background_origin_census_563_test.go` is what keeps that cell's zero meaningful |
| `snowplow_l1_put_declined_rbac_incomplete` | map keyed `<writer>/<class>`, plus `total` (#1233): store writes refused because the RBAC snapshot was not complete, at the write or when the write's resolve began. The writer is the driver `snowplow_ref_denied_by_origin` names (`serve` for a user's /call, `refresher`, `cohort-seed`, `prewarm-engine-boot`, `prewarm-path` for the content prewarm, `background-unattributed`); the class is the cell's (`restactions`, `widgets`, `widgetContent`, `apistage`, `raFullList`). A cell appears on its first refusal | `total` reads **0** on a healthy boot: the prewarm and the seeds wait for the initial RBAC publish (the one readiness waits for, #1231) before they resolve, and no customer call is served before Ready. Non-zero means a write whose resolve began before the complete snapshot reached the store, and was served uncached: read it with the RBAC readiness state (`snowplow_rbac_snapshot_complete`) |

### Refresher — background re-resolve worker pool
Defined in `internal/cache/refresher_metrics.go`.

All keys below are derived from the `stat` tags on `refresherStats` /
`RefreshTerminalStats` (1.12.6 C7): counters are `snowplow_refresher_<stat>_total`,
gauges `snowplow_refresher_<stat>`; the OTLP mirror publishes the counters as
`snowplow_refresher{stat=<stat>}` and the gauges under their expvar name. None of them
constructs the refresher: before the first enqueue, and on a cache-off pod, every value is 0
(#203). The refresher's real-resolve p95 (#386 M1) is published SEPARATELY as
`snowplow_resolve_latency_p95_ms` — a standalone expvar scalar kept OUTSIDE this
`snowplow_refresher_` family ON PURPOSE: a C7-tagged stat would auto-mirror it to OTLP
(the ruling excludes that), and a `snowplow_refresher_`-prefixed literal fails the C7 parity
guard. So it stays expvar-only; see its row below.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_refresher_enqueue_total`, `snowplow_refresher_completed_total`, `snowplow_refresher_failed_total`, `snowplow_refresher_retried_total`, `snowplow_refresher_dropped_total` | task lifecycle counters. **#547:** `dropped` is terminal for the background loop — a key dropped after its requeue budget stays resident and KNOWN-STALE (served, counted on `snowplow_resolved_cache_known_stale_served_total{reason=dropped|not_servable}`, revalidated on the next read) or, for a confirmed 404, is evicted via `evict_self_gone_total` | completed tracks enqueue under steady state; failed/retried/dropped low |
| `snowplow_refresher_skipped_no_entry_total`, `snowplow_refresher_skipped_no_handler_total`, `snowplow_refresher_skipped_stage_error_total` | skip reasons | informational |
| `snowplow_refresher_queue_depth` | live workqueue `Len()` (gauge) | near 0; climbing depth with stagnant `completed_total` = workers stuck (back-pressure) |
| `snowplow_refresher_yielded_total` | a dequeued refresh waited for a core (**#1571**: admitted when customer `/call`s in flight + refreshes running < GOMAXPROCS; woken by a customer request's end or a refresh's release, never polled; a viewed refresh first). Once per wait; the wait's wall time is `parked_ms_total`. Running refreshes count against the cores too, so with GOMAXPROCS below the refresher's 4 workers refresh concurrency is capped at GOMAXPROCS even with no customer in flight (the chart's CPU limit of 4 gives GOMAXPROCS 4: no cap) | >0 when customers hold every core (a burst), or when GOMAXPROCS < 4 caps the pool; 0 while customers leave a core free |
| `snowplow_refresher_capped_total` | the 5 s leak guard fired: a refresh waited `refresherYieldMaxParked` for a core and proceeded anyway. An attempt of a retry chain (#740) that waited as long at the head of its line counts here too, as it does in `yielded_total` and `parked_ms_total` | **near 0**; a climb = a customer-inflight counter leaking, customers holding every core for 5 s, or attempts of retry chains that wait behind refreshes or behind attempts that hang (compare `snowplow_stale_retry_total` for the source `background`) |
| `snowplow_refresher_floored_total` | dequeue rate-floor deferred a key: its entry is younger than its floor (**#1570**: `RefreshCost × max(1, K/S)` — `ResolvedEntry.RefreshCost` is the cell's own last refresh, worker start to accepted Put; S the workers its side of the pool may hold, parallelism−1; K the keys that side is serving now. No fixed floor and no env knob; a cell with no recorded cost is never floored) | >0 under a re-mark storm or a backlog = expensive cells backing off in proportion to the cells waiting behind them; cheap cells' floors stay at their own few ms |
| `snowplow_refresher_viewed_enqueue_total`, `snowplow_refresher_viewed_enqueue_route_dirty_total`, `snowplow_refresher_viewed_enqueue_reroute_in_flight_total`, `snowplow_refresher_viewed_promoted_total`, `snowplow_refresher_viewed_dequeued_total`, `snowplow_refresher_viewed_queue_depth` (gauge) | **#765 viewed tier.** A dirty-marked key with an armed `/refreshes` subscription (a cell open on a page) is queued on a third tier drained before the cluster_list and normal tiers. `viewed_enqueue` counts keys queued there and has three sources that add up to it (**#1719**): `viewed_enqueue_route_dirty` (a change of an open cell), `viewed_promoted` and `viewed_enqueue_reroute_in_flight` (a change that landed while the cell was being refreshed). They count queue entries, not changes: a change during a refresh counts under `route_dirty` when it arrives, and again under `reroute_in_flight` when the running refresh ends. A retry and a rate-floor release re-enter the tier without being counted; `viewed_promoted` the keys a tab armed while they already waited dirty in another tier; `viewed_dequeued` the viewed-tier dequeues; `viewed_queue_depth` the live tier depth. The rate floor and the customer yield apply to it unchanged | depth bounded by the cells on open pages, near 0 at rest; `viewed_enqueue` > 0 whenever a viewed cell's data changes |
| `snowplow_refresher_deferred_in_flight_total` | **#799 B2.** dequeues NOT run because a worker on another tier was re-resolving the same key at that moment (one re-resolve per key at a time, across tiers). The dequeue keeps its trigger set and the finishing worker re-adds the key (viewed tier if still armed) | low; it moves only when a key sits in two tiers (a promoted key, or a mark that routed viewed while the key ran on another tier) |
| `snowplow_refresher_normal_completed_total`, `snowplow_refresher_viewed_completed_total` | successful dequeues of the normal tier and of the viewed tier: with the cluster_list tier's (not published) they split `completed_total` by tier. Counting only | under churn, `normal_completed` moves in every 60 s interval; a paired run compares it between arms |
| `snowplow_refresher_viewed_reserve_parks_total` | **#1069.** parks of the RESERVED worker: a worker that may take neither a viewed slot (none queued, or the viewed cap is full) nor an unviewed one (normal + cluster_list already hold `parallelism − 1`) waits on a condition until viewed work is announced, an unviewed slot is left for it, or shutdown. A park is one wait, never a poll | its rate is bounded by the work (about one park per viewed job, plus role hand-overs), never by elapsed time: a rate far above `viewed_completed` + `normal_completed` means a spin. 0 at `parallelism = 1` (nothing is reserved; the tiers alternate) |
| `snowplow_refresher_viewed_dirty_age_ms_p95`, `snowplow_refresher_viewed_dirty_age_ms_max`, `snowplow_refresher_unviewed_dirty_age_ms_p95`, `snowplow_refresher_unviewed_dirty_age_ms_max` (gauges) | the age of the change a dequeue is about to refresh: its dirty window's first mark to the dequeue that runs it, split by side (viewed tier; normal + cluster_list), p95 (P²) and max over roughly the last OTLP export interval. Read at EVERY dequeue that runs inside a window, whatever its outcome, so a window that a remark or a retry keeps open is measured at each attempt (unlike `dirty_to_fresh`, which samples only windows that close fresh). It excludes the re-resolve itself and includes the rate floor and any customer-yield park | `viewed_*` is the server-side view of a viewer's wait for a worker (it includes the rate floor when one applies); `unviewed_*` is the unviewed age a paired run compares between arms (a ratio of the same instrument, not an absolute bar). A key evicted before its dequeue is not in either: read with `dirty_ended_unfresh_evicted` |
| `snowplow_refresher_viewed_customer_triggered_total`, `snowplow_refresher_viewed_unsubscribed_total`, `snowplow_refresher_viewed_skipped_consumed_total` | **#765.** At the viewed-tier dequeue the subscription is re-checked: `customer_triggered` = still viewed, re-resolved with the admission-cap bypass (like K5 / #740); `unsubscribed` = the tab closed meanwhile, re-resolved as background. `skipped_consumed` = a dequeue skipped because another tier's dequeue of the same (promoted) key already consumed its trigger set (the exactly-once rule) | `customer_triggered` + `unsubscribed` ≤ `dequeued` (a viewed dequeue that is skipped, rate-floor deferred, or already a K5 revalidation is in neither); `skipped_consumed` > `promoted` would mean a skip of a key that was never in two tiers — investigate |
| `snowplow_refresher_suppressed_set_total` | **1.12.6 C4 / #191, #547.** keys marked refresh-by-traffic-only by a STRUCTURALLY PERMANENT decline of a cell no refresh can ever replace (unsupported kind, external-TTL cell). Any other permanent decline evicts the cell or leaves it to its next change, without a mark (#1262). A stage-error / empty-full decline never suppresses since #547 (it leaves the cell known-stale) | low |
| `snowplow_refresher_suppressed_skips_total` | **1.12.6 C4 — ALERT pair.** refresh ticks skipped on a suppressed key (the #191 cure working) | proportional to suppressed keys × keep-warm ticks |
| `snowplow_refresher_suppressed_keys` | live count of suppressed keys (gauge; cleared by the next real Put or eviction) | bounded by the store |
| `snowplow_refresher_residency_cheapen` (map, expvar only; diagnostics, not a C7-tagged family) | two residency counters. `pickup_noop_no_park` (**#374 Part B**): dequeues where the worker found the key not resident and skipped the customer-priority yield park, since processing it is a no-op. `enqueue_dropped_non_resident` (**#383**): dirty-marks whose queue slot and trigger GVRs were DROPPED at the refresher hook because the key was not resident in L1 at the mark. `SubmitSliceabilityInvalidate` still fired for each of them (#91 Lever C), #375/#408 remark the key once its in-flight Put lands, and widgets that were cut from the key while it was a stored full list are marked instead. Before #383 those marks were enqueued and later counted in `snowplow_refresher_skipped_no_entry_total` | both are load-dependent. `enqueue_dropped_non_resident` per mark is the non-resident share of churn, which swings roughly 39–97% across load (#386-M2), so always quote it with the load. Zero `enqueue_dropped_non_resident` under churn with non-zero `skipped_no_entry_total` means the drop gate is not running |
| `snowplow_resolve_latency_p95_ms` (**#386 M1** — standalone scalar OUTSIDE the `snowplow_refresher_` C7 family) | p95 of the REAL resolve latency (the handler re-resolve+Put in `processOne`), a P² streaming estimate sampled ONLY on the ok=true path AFTER `yieldToCustomer` returns — so it EXCLUDES the dequeue, the customer-priority park, the `skipped_no_entry`/`skipped_no_handler` skips and the rate-floor defer | a DIAGNOSTIC sizing input for #384/#365 (≈≲31ms observed). **expvar-only by design** — a sizing input read on demand, not an alert (the backlog `queue_depth`/`completed` is the alert), so deliberately NOT OTLP-mirrored and kept out of the auto-mirrored C7 family |
| `snowplow_refresh_rebuild` (**#604 instrument** — a MAP, kept OUTSIDE the `snowplow_refresher_` C7 family for the same reason as the row above) | `identical_total` / `changed_total` / `no_prior_total` / `identical_share`. On every refresher re-resolve, the freshly rebuilt bytes are compared to the entry they are about to replace (`GetNoTouch`, so it cannot stamp `lastRead` or contaminate `warm_lastread`). `no_prior_total` is its own bucket so `identical_share` has a denominator of comparisons ACTUALLY MADE, and so a zero in the other two cannot read as health | the number **#604** turns on: a HIGH identical share is sound evidence that list_dep invalidation is over-broad (#603) and that precision — not refreshing less — is the fix; a LOW share is **AMBIGUOUS**, meaning either genuine churn OR residual non-determinism in some rebuild. The comparison is over BYTES, so **identical is a LOWER BOUND**. #579 (`8073e959`) removed the one known non-determinism source (Go map iteration in the indexer read); others may exist and must be ruled out before reading a low share as churn. **Observes only** — no Put is skipped, pinned by an arm so that stays true |
| `snowplow_refresh_cycle_put_total` (**#1070**; expvar map `class\|tier\|content`, OTLP counter `{class, tier, content}`) | every ACCEPTED refresh terminal Put (`ReplaceIfGenRefresh`), `identical` or `changed`, by entry class (`restactions`, `widgets`, `apistage`, `widgetContent`, `raFullList`, `other`) and tier (`viewed`, `normal`, `cluster_list`, `direct` = the D2 `RunRefreshNow` refill). One `bytes.Equal` against the resident prior, off the store lock, which is also #406's compare for an RA full-list body. `identical` only if that prior is still the one replaced under the lock; otherwise it counts as `changed`. Unlike `snowplow_refresh_rebuild` it counts accepted Puts only, split by class and tier, on OTLP too | the identical share per class is how much refresh work changed nothing (same lower-bound caveat as the row above). An identical Put still costs its resolve and its Put, but since #1321 no frame (`snowplow_refresh_broadcaster.withheld_identical`) |
| `snowplow_refresh_cycle_put_by_trigger` (**#1883**; expvar list of `{gvr, identical, changed}`, OTLP counter `snowplow_refresh_cycle_put_by_trigger_total{gvr, content}`) | the same accepted refresh Puts, by the kind of object whose event asked for the refresh. Every Put is in exactly one row, so the rows add up to `put_total`. `__several__`: more than one kind asked. `__none__`: no event did (a direct refresh, a keep-warm enqueue). `__other__`: a kind this process does not watch | the row with the largest `identical` names what refreshes cells for nothing. In bench run 35e it was a list the bench's users may not read |
| `snowplow_list_dependency_total` (**#1883**; expvar map `outcome[/reason]`, OTLP counter `{outcome, reason}`) | the lists a RESTAction stage names, at the two places where the cell may get no edge on them. `refused`: snowplow refused the list to the requester from the RBAC rules, so the answer is in the cache key (`IdentityClass`) and no change of the list can change it. `empty_plan`: the stage's iterator yielded nothing, no request was sent, and every read of the resolve can refresh the cell. Only a target the path names literally is counted. `kept_for_gap`: no request was sent and the target's edge was kept, because one of the resolve's reads cannot refresh the cell, and the iterator may come from it: `no_dependency` (a discovery document, another cluster), `no_informer` (no informer for its type), `apiserver_refused` (a 403 of the apiserver that snowplow's own RBAC evaluation does not explain), `nested` (an object resolved in process) | `kept_for_gap/*` is the over-refresh that remains; a reason that dominates names the kind of read to give an edge of its own |
| `snowplow_refresh_cycle_wait_ms`, `snowplow_refresh_cycle_duration_ms`, `snowplow_refresh_broadcaster_put_to_frame_ms` (**#1070**; expvar map tier → cumulative `le_*` buckets + `count`, `sum_ms`, `max_ms`; OTLP histograms `{tier}`, bounds 10/25/50/100/250/500/1000/2000/3000/5000/10000/30000/60000 ms) | the refresh cycle in stages, on the dirty-window clock. **wait**: the key's latest insert into the tier it was dequeued from until the worker starts the refresh (after the customer yield, the suppression check and the rate floor, so a yield park counts as waiting; a rate-floor deferral does not, since the key re-enters its tier at expiry; a key re-added while processing is timed from the re-add). Queued tiers only. **duration**: the worker's start until the accepted refresh Put (no sample without a Put). **put_to_frame**: the refresh Put until the first refresh frame for that key WRITTEN (the #870 `Wrote` point) on each open stream it was offered to. Only a Put that changed the bytes publishes a frame (#1321), so only changed Puts are sampled. A coalesced publish keeps the earliest Put it absorbed; a resync frame and an absent stream record nothing | the viewer's change→frame time is roughly wait + duration + put_to_frame, plus whatever came before the insert (the dirty-mark fan-out). Read p95 against the 1 s / 3 s / 10 s marks per tier. `viewed` wait growing means the viewed reservation is starved |
| `snowplow_resolve_memo` lookups and would-join (expvar map keys `hits_total`, `misses_total` (stale included), `stale_misses_total`, `would_join_total`; OTLP `snowplow_resolve_memo_lookups_total{outcome}` {hit, miss, stale_miss}, disjoint, and `snowplow_resolve_memo_would_join_total`, no attributes) | the refresher's resolve memo (#598): its Loads, hit or miss (a stale miss — an object it was built from changed (#411), or the full list it was cut from is no longer the stored one — counts as both a miss and a stale miss in expvar; on OTLP the outcomes are disjoint), and, **measurement only**, the misses an in-flight join on the memo key would have saved: a produce that starts while a produce of the SAME memo key (its leader) is in flight counts only when that leader hands over a body the memo would serve it — the leader reached the memo Store and its body passes the memo's #411 freshness rule when the leader ends, so a dependency that moved after the leader started refuses it, exactly as the memo does. Nothing joins. The memo key folds the identity, so a would-join is always same-identity work. All present at 0 from process start; with the cache off the key is absent (CFG-1) | hit share = hits / (hits + misses). `would_join_total` / `misses_total` is the share of produces an in-flight join would remove (always ≤ 1: a lookup whose stored body cannot be decoded counts as a miss); read it against the refresher's CPU, not as a health signal |
| `snowplow_deps_dirty_mark_by_entry_class_total{class}` (OTLP; `/debug/vars` `snowplow_deps_dirty_mark_attribution.by_entry_class`) | **#479 1b / #603 PR-0.** The same dirty-marks as `dirty_mark_total`, split by the **entry class of the marked key**: `restactions` / `widgets` / `widgetContent` / `apistage` / `raFullList`, plus `unknown` and `unregistered`. Closed, pre-registered label set; recordDirtyMarks is the single writer, so the classes sum to `dirty_mark_total`. The class is read off the dep edge (no store read on the mark path). **`unknown` is NOT a class**: it means the class had not been learned yet when the key was marked (its edges were created after its last store and the create-time try-lock peek found the store busy, or the cell was never stored / already gone) | **read the `unknown` share FIRST** — the split is only as good as `1 - unknown/total`. `unregistered` is a **GUARD: alert on > 0** (a CacheEntryClass outside RemintClasses). The consumer share (widgets + widgetContent vs restactions/raFullList/apistage) is the #479 Q2 input |
| `snowplow_deps_list_narrow.interest_all_by_reason` (`/debug/vars`; OTLP `snowplow_deps_list_narrow_interest_all_total{reason}`) | **#1719.** Why an event on a list refreshes a cell whatever field changed: the marks `kept{interest_all}`, by the reason the cell's list edge reads everything. They add up to that counter. A mark with two such edges is counted once, under the edge of the object's namespace. `plain_record`: the edge was recorded without a read set (another recorder, or a replay of an edge that was one, was still pending or was gone). A replay of an edge with another reason carries that reason along, so a widget that takes its RESTAction's result from a stored one shows the RESTAction's reason. An edge that reads everything stays so until its cell is removed: after a RESTAction is corrected, its widgets can go on showing the old reason for a while. `no_edge`: the edge was gone when the mark was classified. `jq:<construct>`: the analysis cannot follow the jq, for example `jq:now` for a filter that reads the clock. The others are the reasons of `snowplow_deps_interest_verdict_total`. The set is closed and names nothing out of a template | the largest row says what to change first so that events which touch no field the cell reads can be recognised |
| `snowplow_deps_list_narrow.jq_unprovable_by_reason` (`/debug/vars`; OTLP `snowplow_deps_interest_jq_unprovable_total{reason}`) | **#1719.** The verdicts `all` / `jq_unprovable` by construct (`jq:now`, `jq:unknown_function`, …). They add up to that verdict, whose name and value stay | `jq:other` stays 0 |
| `snowplow_marks_by_rights` (`/debug/vars` only) | **A counter; it leaves no mark out.** `marks_total_by_reason`: every mark of an object event, by `leave_out` (the person the stored part is for may not see the object, so the mark could be left out) or the first reason to make it; `marks_by_kind` splits them by `create` / `change` / `delete` / `unknown`. `check` says what came of the refreshes that had at least one `leave_out` mark (`refreshes_total`); each has exactly one outcome. It looks at every answer that is stored, whoever computed it: the refresher, its retry after a failure, a person's request, the replacement of an answer from an old copy. The first one that began after the marks decides about them. `same`: no other cause, the same answer, and the change came after the old one. `wrong`: no other cause, another answer, and nothing explains it. `wrong_after_failed`: the same, and a refresh for these marks had stored nothing before; the mark that somebody waiting for that refresh then gets, and a retry, are no other cause. `changed_by_time`, `changed_by_outside_data`: another answer, and the new one reads the clock, or something no event covers. `undecided_other_mark` (it would have run anyway), `undecided_older_copy` (the answer was cut from a stored full list that may not hold the change yet, directly, through a cut that another page made, or through a list that was itself cut from an older one; or an answer made from an old copy came just before it and was another one than before), `undecided_already_in` (the old answer may have held the change), `undecided_on_its_way` (another mark or event came meanwhile), `no_earlier_answer`, `not_stored`: they prove nothing. `check_different`: how many refreshes of ALL outcomes had another answer than before, with and without another mark; those with one are ordinary, and `check_by_type` has them by type and kind. `check_marks`: the marks behind each outcome. `check_by_type`: the same by type of object (one row, `__other__`, for all that are not watched) and kind of change; a refresh that waited for several counts once in each row. `check_events`: how many DIFFERENT changes of objects made such marks, in all and by kind; one change can mark thousands of parts, and that is one try of the decision, not thousands. In `check_by_type`, `events` are those of the row, `marks_made` the marks they made and `marks_of_largest_event` those of the largest one. An object that changes again is another event, and an event counts when its marks are made, whatever comes of them. `check_events_compared`: how many of these changes an answer was compared for (`same`, `wrong`, `wrong_after_failed`), in all and by kind, and `events_compared` in each row of `check_by_type`. Each change counts at most once, however many answers it had, and not at all when all its marks ended undecided. When one answer was for several changes of one type and kind, only the last of them counts, so the number is never too high. `control`, `control_different`, `control_marks`, `control_events`, `control_events_compared`, `control_by_type`: the same for the marks of people who MAY see the object (`allowed`), where another answer is no fault and is called `different` or `different_after_failed`: how often it comes is how often a wrong `leave_out` would be seen. `counting_since` is the start of the process: another value means that every number began again at 0. `questions_total` and `decide_ns_total` are what the decision costs the event worker; `count_ns_total` is all it does for the count BEFORE the first mark of an event, and `longest_event_ns` the longest of these. It is not all that the count costs: what it adds to each mark while the mark is made, and to each store of an answer, is not in it. The shares to read are in [the table below](#which-share-says-what-snowplow_marks_by_rights) | `wrong` **0** and `wrong_after_failed` **0**, `check_different.without_other_mark` 0 or each one explained, and `no_identity_stored` and `events_not_counted` 0. Each answer counted in `check_different.without_other_mark` has one `deps.marks_by_rights.different` WARN line with its `outcome`; the ones with another mark write none. `same` of a type and kind proves little where `control_by_type` never differs |
| `snowplow_deps_update_same_rv_by_gvr` (`/debug/vars`: a list of `{gvr, replayed, changed}`; OTLP `snowplow_deps_update_same_rv_by_gvr_total{gvr, content}`, content `identical` or `changed`) | **#1719.** The `update_same_rv_*` counters of `snowplow_deps` by the type of the object. The columns add up to them. A type appears with its first such UPDATE; only a watched type can | names the type behind a relist flood (`replayed`), or behind marks with no write (`changed`) |
| `snowplow_deps_dirty_mark_events_by_gvr_total{gvr}` and `snowplow_deps_dirty_mark_marks_by_gvr_total{gvr}` (OTLP; `/debug/vars` `snowplow_deps_dirty_mark_attribution.by_gvr`: a list of `{gvr, events, marks}`) | **#1659.** Which resource's change caused the dirty-marks. `events` counts the watch events (object events and CRD type events) that dirty-marked at least one key, by the GVR of the changed object; `marks` counts the keys they marked. Counted in `recordDirtyMarks`, the single point where an event becomes marks, so `Σ events == dirty_mark_events_total` and `Σ marks == dirty_mark_total`. `marks / events` for one `gvr` is that GVR's fan-out: one event marking many cells is 1 event and N marks. The label is `GroupVersionResource.String()`; never a name, namespace or user. **Cardinality:** one series per GVR the watcher has an informer for (the watched-GVR set, no numeric cap), plus ONE closed bucket `gvr=__other__` for an unwatched or unknown (zero) GVR; a stream of distinct unwatched GVRs cannot add series. An event that marked nothing is in neither counter (it is not a dirty-mark source). **Not counted per GVR, because they are not `dirty_mark_total` marks either:** the #375 put-then-remark path (`enqueueRemark`, `deps.go`) and the direct `EnqueueRefresh` calls (`list_cell.go`, `resolved.go`, `ra_full_list_slice.go`). They open refresh work without going through `recordDirtyMarks`, so the per-GVR sums equal `dirty_mark_events_total` and `dirty_mark_total` exactly, and refresh load from those paths must be read from the refresher series, not from this one. Hot path: a lock-free `sync.Map` load and two atomic adds; the watcher's read lock is taken once per new GVR | read the **rate by `gvr`** against `dirty_mark_total`'s rate to name the source of a refresh-load change (an Alert-like GVR going quiet shows as its `events` rate falling). A high `__other__` share means marks come from GVRs the watcher does not hold an informer for (a type event for a CRD not yet registered); it is not a leak, but it hides the source |
| `snowplow_refresher_dirty_to_fresh_samples_total` | **#354 P3.** invalidation→fresh windows CLOSED FRESH: a resident cell's first dirty-mark (an informer event fanned out to the key, or a #375 remark) to the refresher's accepted, un-remarked re-Put. Each sample is also one observation of the OTLP histogram `snowplow_refresher_dirty_to_fresh_ms` (synchronous `Int64Histogram`, no attributes, bounds 50/100/250/500/750/1000/2000/5000/10000/30000/60000 ms — bracketing the 1 s north-star and the 10 s AC-98.12 SLA). A retried error and a rate-floor deferral stay inside the window | must be > 0 on a stage with churn, or the stage is invalid (no window measured) |
| `snowplow_refresher_dirty_to_fresh_ms_p95`, `snowplow_refresher_dirty_to_fresh_ms_max` | **#354 P3.** GAUGES — p95 (P²) and max of the window (ms) over roughly the last OTLP export interval (two estimators staggered by half an interval, the older read). For `/debug/vars` parity and alerting without a histogram query; the distribution is the histogram | p95 under 1 s (fresh north-star); max under 10 s (AC-98.12) |
| `snowplow_refresher_dirty_ended_unfresh_remarked_total`, `snowplow_refresher_dirty_ended_unfresh_evicted_total`, `snowplow_refresher_dirty_ended_unfresh_declined_total`, `snowplow_refresher_dirty_ended_unfresh_dropped_total` | **#354 P3.** dequeues of a dirty key that did NOT end its window fresh, FLATTENED by reason on the shared counter (OTLP `snowplow_refresher{stat=dirty_ended_unfresh_<reason>}`; closed set). `remarked`: the re-Put was accepted but #375 remarked it (a dep moved mid-resolve) — the window stays open from the ORIGINAL mark and the next clean Put samples it. `evicted`: the cell left the store while dirty (DELETE, TTL/LRU/max-age, #444 no representative, a confirmed 404 of its own object). `declined`: the refresh returned without a Put (stage error, external, UAF, sensitive, empty full, unsupported, suppressed, no handler), or its Put was refused while the cell stayed. `dropped`: the poison-pill bound gave up | `remarked` tracks churn during resolves; `declined` steady = cells the refresher cannot freshen (read with `suppressed_keys`); `dropped` ≈ 0 |
| `snowplow_refresher_dirty_to_fresh_*` / `stale_served_*` — **read with their two CONSERVATIVE biases** (#354 P3; both over-report, never under-report) | (a) only the refresher's terminal write closes a window: a non-refresher replace of a dirty cell (keep-warm sweep, seed, gvr-discovered, #258 reseed) leaves it open, so a window can outlast the moment a fresh body actually landed (a known-stale one closes with the write of any carrier that had read the latest change, `known_stale.go`); (b) `stale_served_total` counts hits on a dirty-marked cell even when its refresh then proves the content unchanged (an unchanged refresh is accepted as FRESH), so it means "served while potentially stale". A driver report must state both | — |
| `snowplow_refresher_parked_ms_total` | **#354 P3 (B2/Q3).** wall time (ms) refresher workers spent parked in the customer-priority yield, first park to release, a capped exit included. OTLP `snowplow_refresher{stat=parked_ms}` | read with `yielded` / `capped`: parked time per window is the yield's share of the dirty→fresh window |

**#386 M2 — real drain rate (reader-computed; NO new metric).** The refresher's real
re-resolve throughput is `Δ(snowplow_refresher_completed_total − snowplow_refresher_skipped_no_entry_total)/interval`,
computed by the reader (the #365 model / the #384 control loop) at its own interval — it is
NOT a stored rate metric (that would hard-code one interval and need a background sampler).
Why the subtraction: `completed_total` increments on **every** non-error dequeue, and a
`skipped_no_entry` dequeue (a non-resident key the refresher picked up) hits the success
branch and bumps `completed_total` too — so raw `completed/s` **over-estimates** real work
(on 057 ~92% of completions are cheap skips → ~12.5× over-estimate). **Source
`skipped_no_entry_total`, NOT the L1 `miss_total`:** post-#376 (GetNoTouch) the refresher's
dequeue read no longer contaminates `miss_total`, so `miss_total` is miss-neutral and the
refresher's own skip counter is the independent, #376-surviving source.

### Which share says what: `snowplow_marks_by_rights`

Read all numbers of one process at one moment (`counting_since` names the process). Every number begins at 0 with the process. A restart loses what was counted since the last reading and the marks that still waited, and nothing else, so read once more before a planned one. The last readings of processes that ran one after the other may be added. Of pods that run at the same time, add the answers and the marks, but NOT the changes (`check_events`, `check_events_compared` and the same of the control): every pod sees each change, so take the pod with the most. L is `marks_total_by_reason.leave_out`. Marks that wait for a refresh at that moment have no outcome yet, so read it in a quiet moment.

| Question | From | What it means |
|---|---|---|
| Was a decision wrong? | `check.wrong` + `check.wrong_after_failed` | each one has a log line; none may be left without an explanation |
| Which other answers came without another mark? | `check_different.without_other_mark` | includes the two above, and each answer that is undecided for another reason than another mark |
| Does the count have gaps? | `no_identity_stored`, `events_not_counted` | what is counted there is in no share below |
| How many marks got no outcome? | (L - the sum of `check_marks`) / L | marks that still wait, or whose part left the store |
| How many refreshes stored nothing? | `check.not_stored` / `check.refreshes_total` | their marks wait for the next refresh |
| How many had nothing to compare with? | `check_marks.no_earlier_answer` / L | |
| How many were answered from an older copy? | `check_marks.undecided_older_copy` / L | |
| How many changes may the old answer have held? | `check_marks.undecided_already_in` / L | |
| How many had another cause too? | `check_marks.undecided_other_mark` / L | the refresh would have run anyway: leaving the mark out would have saved nothing |
| How many marks were really judged? | (`check_marks.same` + `.wrong` + `.wrong_after_failed`) / L | by kind: the same sums over the rows of `check_by_type` with that `kind`, over `marks_by_kind.<kind>.leave_out` |
| How many answers were compared? | `check.same` + `check.wrong` + `check.wrong_after_failed` | |
| How many different changes is that? | `check_events_compared.total`, `.create`, `.change`, `.delete` | many compared answers of few changes are few tries. `check_events` says how many changes made marks at all; it says nothing about how many were compared. Neither says how many different objects there were |
| How often would a mistake show? | d = (`control.different` + `control.different_after_failed`) / (those + `control.same`) | the share of changes that change the answer of somebody who may see the object; by kind from `control_by_type` |
| How many mistakes could have been seen? | `check.same` x d | how many of the refreshes called `same` would have had another answer if every decision had been wrong; where d is 0, `same` proves nothing |

### Egress connections: opened and handed over (#847)
Defined in `internal/credhttp/connections.go`. Cache-gated expvar `snowplow_egress_connections` (`{"<egress>": {"<protocol>": {"opened": n, "handovers": n}}}`), mirrored to OTLP as `snowplow_egress_connections_opened_total` and `snowplow_egress_connection_handovers_total`, both with attributes `egress` and `protocol`, hand-wired in `metrics.go`. All 12 cells exist from the start.

**Read the share `1 - opened / handovers`, per egress and protocol, over a whole phase, not a latency:** a latency moves with load. A new connection costs a TCP connect and, on https, a TLS handshake.

**The share holds still under load only while the requests in flight on one pool stay at or under its idle cap.** The cap is per host: 25 on a kept stage client (client-go's `MaxIdleConnsPerHost`), and `net/http`'s default of 2 on `authn` and `rum_forward`, which are serial. Past the cap, a connection that comes free with the idle slots full is closed and the next request opens another. `opened` counts them all, as it should, but that drop is load and not reuse being lost. A toolchain that changes latency changes what is in flight, so a pair read past the cap can show a change the toolchain's reuse did not cause. Compare phases that stayed under the cap, or say that they did not. Measured on loopback at a cap of 25 with nothing but concurrency changing: 100.00% at up to 24 in flight, about 99.6% at 32, 98.9% at 48 and 96.5–97.4% at 96. With 5% of bodies closed unread, loopback pairs from Go 1.26 to Go 1.27 gained 4.75–7.83 points at up to 24 in flight and 5.16–23.38 past it. Those are readings, not bounds: the gain depends on dial time, and it can exceed the early-close rate even at the cap, because one lost connection can trigger several dials. So a pair read past the cap can overstate the bump as well.

| counter | one count is |
|---|---|
| `opened` | a connection that came up: TCP connected on `http://`, TLS handshake finished on `https://`. It equals what the servers accepted, however concurrent the pool. A dial that fails or is given up before it is up does not count. One that comes up after its request left does, used or not: the cost is paid |
| `handovers` | a request handed a connection, new or pooled. One per HTTP/2 stream. A retry and a redirect hop take one each, and a request `net/http` retries by itself after a pooled connection turned out dead takes two |

**Why not `GotConnInfo.Reused`.** It does not say a connection has carried a request before. A dial whose waiter was served by something else parks its connection in the idle pool, and `net/http` marks it reused there, before its first request. That is how a lost connection is normally replaced on a busy pool, so on a concurrent pool most new connections read as reused. Dials are read at the dial instead.

| label | values | meaning |
|---|---|---|
| `egress` | `stage`, `call` | the RESTAction branch-E fetch and the `/call` passthrough: every request through `credhttp.Send`, a write included. A stage that reads through a `*rest.Config` instead counts under `apiserver` |
| | `apiserver` | every client-go client (every `*rest.Config` `credhttp.Harden` returned) |
| | `authn`, `rum_forward` | the authn login and the browser-span forwarder |
| | `other` | a name outside the set. No caller sends one, so anything here is a bug. It keeps the set closed |
| `protocol` | `http1`, `http2` | what the connection negotiated. One egress can carry both: a stage reaches the apiserver over HTTP/2 and an in-cluster `http://` service over HTTP/1 |

No label carries a host, a path, an identity or a status. The three OTLP exporters (metrics, traces, logs) build their own clients and are not counted. One shape overcounts: an `https://` request through an `https://` proxy does two TLS handshakes on one connection, and each counts as opened, under the protocol that handshake negotiated. So an HTTP/2 target through such a proxy also adds the proxy's handshake to the `http1` cell, with no handover to go with it. Through a forward proxy, `opened` counts snowplow's connections to the proxy, not the proxy's onward ones. An interval can read more `opened` than `handovers`, when dials land after the requests that started them have finished.

Reading it across Go 1.27. From Go 1.27 the transport drains an HTTP/1 body closed before its end, in the background, up to 256 KiB or 50 ms, and keeps the connection, so a cell can only move if something in it closes a body early and then sends again on the same client:

| cell | across the bump | why |
|---|---|---|
| `stage/http1` | **the one that moves**, by as much as its non-2xx answers allow | a retried 5xx or 429 has its body closed unread, and a non-2xx body is read only to 2048 bytes. An all-2xx workload reads every body whole, and this cell stays flat |
| `call/http1` | moves only through a retry inside one call | the early closes are here too (a refused 3xx, a wrong content type, the 2048-byte cap), but `credhttp.Do` builds a client per call, so the next `/call` opens a connection anyway. The share is near 0 on any toolchain, which is the transport's doing |
| `authn/http1` | flat | every body is read whole |
| `rum_forward/http1` | flat unless a collector answers over 64 KiB | bodies are read up to 64 KiB |
| `apiserver/http1` | empty, unless a client-go target is plain `http://` | client-go negotiates HTTP/2 with every apiserver |
| every `http2` cell | flat, so `apiserver/http2` is the control of a paired run | the drain is HTTP/1 only, and HTTP/2 keeps its connection anyway. On Go 1.27 client-go's HTTP/2 runs on a different implementation, so read this control instead of assuming it |
| `other` | always 0 | no caller sends a name outside the set |

A body over 256 KiB, or a request sent before the drain ends, still takes a new connection, so a share below 100% is not by itself a defect.

**A paired run confirms the bump only if `stage/http1` carries early closes:** a retried 5xx or 429 with a body, or a non-2xx body over 2048 bytes. A body read to its end never reaches the drain, so with no early closes the share reads 100.00% whether the drain works or is dead, and a flat reading on an all-2xx run is not evidence either way. Retried answers show in `snowplow_endpoint_retries_total{site="stage",cause=~"status_5xx|status_429"}`, though that counter has no protocol label and also counts retries on HTTP/2, and nothing counts non-2xx bodies over the cap. Check the run has some before reading the cell. No test sees a drain that fails only some of the time: `TestConnections847_DrainKeepsNearlyEveryConnection` catches about half failing, and it only runs on a Go 1.27 toolchain.

### Customer resolve-path in-flight (#386 M3)
Defined in `internal/handlers/dispatchers/customer_inflight_metrics.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_customer_resolve_inflight` | gauge — customer `/call` dispatches currently executing on the **RESOLVE path**: GET `/call` + POST `/call/read` that reached a restactions/widgets handler, where `markCustomerInFlight` brackets `ServeHTTP`. This is the SAME population the refresher's customer-priority yield keys off, so #384 serveReserve sizes against the same customer definition the live yield uses | 0 at idle (no customers in flight = healthy — a correlation signal, not an alarm); rises with concurrent resolve-path load. **SCOPE — NOT "all customer activity":** EXCLUDES the direct-proxy `Call()`/`CallRead()` fallthrough, `GET /list`, and all write verbs (POST/PUT/PATCH/DELETE `/call` route straight to `Call()` with no Dispatcher) — those are I/O-bound apiserver proxies that do not contend for the refresher's resolve-CPU. Counted ONCE per OUTERMOST call — `markCustomerInFlight` is at `ServeHTTP` entry only; a nested resolve runs via the in-process `apiref.Resolve` path and never re-enters `ServeHTTP`, so it does not re-mark. Cache-gated expvar, mirrored to OTLP as the `snowplow_customer_resolve_inflight` `Int64ObservableGauge` (#386 M3 PR2 — hand-wired in `metrics.go` on #311's pattern, no expvar→OTLP bridge, scalars-only) for ClickStack correlation (refresher/cache behavior vs customer load). A correlation gauge, NOT a detector |

### v7 wildcard digest-collision probe (#368)

A dark probe (`internal/handlers/dispatchers/shadow_wildcard_digest_probe.go`)
that certifies the ClassWildcard projection digest before v7 shares cells
across identities. Its three counters are hand-wired OTLP counters (sums).
Before #455 they were observed but never registered with the callback, so the
SDK dropped every observation and none of them reached ClickStack.

| OTLP instrument | meaning | healthy |
|---|---|---|
| `snowplow_v7_shadow_wildcard_digest_collision_total` | **DETECTOR.** Shareable, ungated wildcard cells whose digest failed to tell apart two identities with different evaluator access (a Step-3 share leak) | **0**. Alert on > 0 |
| `snowplow_v7_shadow_wildcard_digest_observed_total` | the denominator: distinct (cell, digest) pairs seen with ≥ 2 identities, shareable and ungated | > 0 once the enumerate projection ungates. 0 means not yet exercised, **not** certified |
| `snowplow_v7_shadow_wildcard_digest_evicted_total` | observations dropped by the probe's caps (LRU, per-entry coordinate or identity cap). A dropped observation can miss a collision | **0**. Any value voids certification for the window: raise the caps and re-measure |

The certification rule is read in ClickStack as step 6 of the
[POST-ROLL CHECKLIST](#post-roll-checklist-clickstack).

### Live refresh (SSE)
Defined in `internal/cache/refresh_broadcaster_expvar.go`; one expvar key,
`snowplow_refresh_broadcaster`, a `map{stat → value}` derived from the `RefreshBroadcasterStats`
tags (1.12.6 C7). The OTLP mirror publishes each stat as
`snowplow_refresh_broadcaster_<stat>` (counters gain `_total`).

| stat | meaning | healthy range |
|---|---|---|
| `published` | live-refresh signals published by the resolver / refresher on an L1 commit that **changed the stored bytes** (#1321) | tracks changed L1 commits under churn; ≈ `snowplow_refresh_cycle_put_total{content="changed"}` plus the cold fills and D2 replaces that changed bytes, minus `coalesced` |
| `withheld_identical` | **#1321.** accepted Puts whose bytes equal the prior they replaced, so **no** signal was published: the refresh and its Put still ran, the subscriber already holds those bytes. Every write of a cell a stream can be armed on goes through this gate (#1321 review B1): the refresher terminal, the cold-dispatch fills, the seed terminal Put (keep-warm / gvr-discovered / rbac-shift / boot), the walker's widgetContent shell Put, the external-TTL widget Put and the raFullList serve-path Put, so a change is always announced by the write that made it. The refresh Put compares against the resident prior off the store lock and confirms under it that the same prior was replaced (a write in between voids the compare and the Put publishes); the other writes compare against the entry they replaced, read in their own critical section. Counted only for an armed key on the non-refresher writes (they consult the gate only when a stream is armed) | for the refresher it equals `snowplow_refresh_cycle_put_total{content="identical"}`; `withheld_identical / (withheld_identical + published)` is the share of frames #1321 removed (~84% on an idle 057 at 1.12.67) |
| `delivered` | signals delivered into a subscriber's sink | tracks published × armed subscribers |
| `dropped` | signals dropped on a full subscriber sink. **Structurally 0 since #484**: a full sink defers the key (`deferred`) instead; nothing increments it | **0**; any value is a regression of the never-drop invariant |
| `deferred` | **#484.** refresher-path signals a full subscriber sink deferred into that subscriber's refresh pending set (dedup'd, ⊆ the armed set, un-paced); delivered as soon as the sink has room | > 0 only while a consumer is behind; sustained growth with `pending_overflow_resync` = wedged consumers |
| `coalesced` | signals suppressed by the per-key 250 ms coalesce window. Since #484 a window that suppressed a signal owes exactly one trailing emit (`trailing_emitted`), so a coalesced signal is deferred to the window end, not lost | informational |
| `trailing_emitted` | **#484.** trailing-edge emits: coalesce windows that suppressed a signal and re-announced the key at the window end | ≤ `coalesced`; > 0 wherever `coalesced` > 0 |
| `pending_coalesced` | **#484.** refresher-path signals absorbed because the key was already queued for that subscriber (refresh- or eviction-pending) — that queued frame delivers it once | informational; moves with `deferred` |
| `pending_overflow_resync` | **#484.** subscribers force-resynced by the pending-drain stall rule: the consumer accepted **no** frame for a full liveness interval (20 s, the heartbeat), so its backlog was released and the stream ended with `event: resync`; the SPA re-validates every armed widget on reconnect (`refreshSse.ts` scheduleRetry → revalidateArmed) | **near 0**; sustained > 0 = clients behind a stalled hop (see G1) |
| `subscribers` | live `/refreshes` connections (gauge) | tracks open tabs |
| `armed_keys` | **1.12.6 C11.** distinct L1 keys with ≥1 armed subscriber — the reverse-index size (gauge) | ≈ subscribers × keys per page; ≈95 MB at 3000 × 93 (0.4 % of the pod) |
| `max_sink_depth` | **1.12.6 C12.** high-water mark of a subscriber sink after a send — consumer lag, 0..64 (gauge) | low; near 64 = a consumer about to drop |
| `evict_published` | **1.12.6 C10.** evictions that reached ≥1 armed subscriber as a `refresh` frame: a deletion (informer DELETE, confirmed self-404), a cell that can no longer be stored, and a watched cell that the store removed (for memory, for its age, or because it could no longer be refreshed). A non-404 drop point evicts nothing and stays silent | moves with deletions on watched pages; without deletions, watched cells whose refresh fails or whose changes are not all tracked |
| `evict_deferred` | **1.12.6 C10.** eviction frames the per-subscriber token bucket (`REFRESH_EVICTION_PUBLISH_RATE_PER_SECOND` 5, `_BURST` 10 — provisional) deferred into the pending set; never dropped, drained at the pace | > 0 only during a bulk delete — the proof the bound engaged |
| `rotation_announced` | **#819.** refresh frames sent on an armed key whose identity class moved (an RBAC change touching the user, its groups or `system:authenticated`): the tab refetches and re-arms under its new key. Once per armed key per connection. For a part sent with `key` the open stream is armed on the new key instead, at every move, and this counts the frame for that. Sent at once (NOT paced: the SPA reconnects ~200 ms after the first frame, and a frame still queued then is lost with the old connection) | > 0 only after an RBAC change that moves an armed user's class; flat across many RBAC publishes = no armed class moved |
| `arm_held` | **#1324.** armed keys whose `/refreshes` arm carried a `held` digest (the `X-Snowplow-Refresh-Digest` of the tab's `/call` answer; docs/howto-frontend-refresh-digest-catch-up.md), or for which what the tab holds is not known: sent with another `key` and without `held` | the denominator of `arm_catch_up`; 0 means no tab sends `held` yet (an SPA without the contract) |
| `arm_catch_up` | **#1324.** refresh frames sent at once on arm because the tab was behind: the digest of what its `/call` would answer NOW for that user differs from its `held`, or the cell is gone. Recovers frames lost between a `/call` and its arm, and while the SPA re-opens its stream on a widget mount/unmount (`/refreshes` keeps no replay) | a small share of `arm_held`; tracks real changes that landed while a tab was not armed |
| `arm_duplicate_absorbed` | **#1325 review m1.** arm-time refresh offers (the #710 owed-push emit, the #870 store-swap ledger arm, the #1324 catch-up) not sent because the same arm had already offered that key, from any source (a publish since subscribe and an eviction frame that was sent included): one arm writes at most one frame per key. The catch-up is the arm's last step and closes it; later publishes are never absorbed | each one is a refetch of the same bytes the tab no longer makes; non-zero where a stale serve's owed push and a stale `held` meet (a D2 serve replaced while the SPA re-opened its stream). A frame absorbed here was already offered, so this never hides a change |
| `gated_view_moved` | **#1328.** refresh frames for an RBAC change that moved what a tab is SERVED from a gated key (an identity-free widgetContent shell, narrowed per requester at serve time) while the stored bytes did not move, so no write announced it. Checked on a connection only when its identity's RBAC class moved (`rbac.IdentityClassOf`), per armed gated key, against the #1324 served digest its tab holds | each is a tab whose actions' `allowed` flags changed with a grant or revoke; 0 while RBAC is quiet. A non-zero rate with no RBAC change would be a defect. Parts sent with `key` are not in it: the stream tells of them at every move of the class |
| `gated_view_gate_runs` | **#1430.** runs of the serve-time gate asked for by a `/refreshes` connection to digest what its tab is served from a gated key (arm, catch-up check, a written frame, a class move). Since #1430 the digest is computed once per (the shell's answer, the identity, the published RBAC snapshot) and reused; nothing is stored or reused while the cache is disabled, no watcher is wired or the snapshot is incomplete | far below the number of arms; rising in step with arms means nothing is reused (read `gated_view_snapshot_moved`) |
| `gated_view_reused` | **#1430.** served digests answered from the one already computed for the same answer, identity and RBAC snapshot: no gate run | `gated_view_reused / (gated_view_reused + gated_view_gate_runs)` is the share of arm-side digests that cost nothing; near 1 while RBAC is quiet |
| `gated_view_call_fills` | **#1430.** served digests stored by a `/call` hit on a gated key: the digest of the bytes it wrote, so the same identity's next arm runs no gate. The `/call` path never reads a stored digest | tracks armed widgetContent hits |
| `gated_view_snapshot_moved` | **#1430.** stored served digests discarded because the RBAC snapshot they were gated under is no longer the published one (counted when the identity next asks, aggregate only) | 0 while RBAC is quiet; a rate close to `gated_view_gate_runs` means RBAC publishes are frequent enough to cancel the saving (every digest is then recomputed, as before #1430) |
| `stream_seconds_total` | **1.12.6 C12.** accumulated `/refreshes` stream lifetime (seconds) | ÷ `streams_closed_total` = mean stream lifetime (live: ≈3,336 s; a collapse means something upstream is cutting streams, see the delivery-failure matrix row G1) |
| `streams_closed_total` | **1.12.6 C12.** streams that ended (client close, hub reset, pod restart) | tracks reconnects |

The key-space mismatch detector (loss modes L7/L8): `delivered == 0` while `subscribers > 0`
and `published > 0` for longer than the coalesce window means the armed keys and the published
keys are not the same keys — an identity drift on a long stream, or an SPA key-derivation
change. No arm pins it (see the matrix); alert on the rule.

### RBAC snapshot + authz memo — subject-index freshness and serve-time eval cache

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_rbac_publish_seq` (`internal/cache/rbac_snapshot_expvar.go`) | `uint64` — incremented once per successful RBAC-snapshot publish (also the point per-subject sub-generation bumps land) | bumps within ~30s of a RoleBinding ADD/DELETE; `0` = no snapshot published (cache-off or pre-readiness) |
| `snowplow_rbac_subgen_bumps_total` (`internal/cache/rbac_subgen_expvar.go`) | `uint64` — cumulative PER-SUBJECT sub-generation bumps (one per subject per bump, so a publish flushing 40 subjects adds 40). This, not `publish_seq`, is the rate at which identity-bound L1 keys rotate | rises with RBAC churn; `0` = no identity-bound key has ever rotated for an RBAC reason. The key is always present, so `0` never means "not instrumented" |
| `snowplow_rbac_subgen_subjects_tracked` (`internal/cache/rbac_subgen_expvar.go`) | `uint64` — distinct subjects that have a sub-generation counter; the blast-radius denominator for `bumps_total`. **HIGH-WATER MARK, NOT A RATE** — entries are never removed, so it ratchets up then saturates | read the RATIO, never a delta: `bumps_total` high with `subjects_tracked` low = churn concentrated on a few subjects (one tenant); both high = fleet-wide rotation. A **flat line means saturation, not quiet** — it reads the same healthy and broken |
| `snowplow_bindings_index_ready_settle` (`internal/cache/rbac_subgen_epoch.go`) | map — **#819, #1458.** the readiness flip gives the bindings index its navigated set (the GVRs registered so far), so its per-GVR buckets exist when the pod becomes Ready: `navigated_set_at_flip` (flips that did), `panics` (a recovered panic; Ready still flipped), `last_ms` (the settle's duration, the delay it added to Ready). The index is never built from the RBAC snapshot (#1458): its membership is the RBAC event hooks' alone, and it becomes ready, with the #682 epoch bump if one is owed, when the RBAC handlers have been delivered their initial lists, which readiness waits for (#1231). Until #1458 this map carried `built_at_flip` and `deferred_at_flip` | `last_ms` is one in-memory pass over the bindings: milliseconds, not seconds |
| `snowplow_rbac_binding_noop_updates_total` (`internal/cache/rbac_binding_noop_counters.go`) | `uint64` — (Cluster)RoleBinding UPDATE events redelivering the SAME per-object `resourceVersion`. A watch re-establishment dispatches a Sync delta as `OnUpdate(old,new)` with old == new, so this isolates RELIST FAN-OUT. Since #253 such an event records **no** sub-generation bump (it is a semantic no-op, below) — this counter still counts it | rising in steps of roughly the binding count = watch churn. **A zero means "no relists", NOT "no label/annotation churn"** — a label/annotation write changes the RV and is counted only by the semantic key below. Both no-op counters are **UPDATE-only and structurally blind to creates/deletes** (`onBindingAdd`/`onBindingDelete` bump unconditionally; an ADD has no old side), so on a cluster whose binding count never grows they say nothing about a create-dominated production workload |
| `snowplow_rbac_binding_semantic_noop_updates_total` (`internal/cache/rbac_binding_noop_counters.go`) | `uint64` — UPDATE events whose subject set (order-insensitive multiset of Kind/Name/Namespace) and roleRef (+ binding namespace) were both unchanged, at the same `metadata.uid`, at any `resourceVersion`. A SUPERSET of the key above (a uid-changed UPDATE is counted by `snowplow_rbac_binding_uid_changed_updates_total` instead, #260). **Since #253 this is exactly the set of binding UPDATEs that record NO sub-generation bump** — the skip and this counter share one predicate (`bindingUpdateSemanticallyUnchanged`) | climbing on label/annotation churn and relists is healthy: each increment is a key rotation #253 avoided. To confirm the skip in production, read it against the `binding_update` bucket of `snowplow_rbac_subgen_bumps_by_source_total` (which must not move for these events), **never** against `snowplow_rbac_subgen_bumps_total`, which also moves on binding ADD/DELETE, the role path (#257) and ServiceAccount churn |
| `snowplow_authz_memo_hits` / `_misses` / `_swaps` / `_refused` / `_entries` (`internal/rbac/snapshot_authz_memo.go` via `RegisterAuthzMemoExpvar`) | memo hit/miss, generation shard swaps, cap-breach refusals, live entry count | hit rate ≥0.85 warm; swaps bump on snapshot generation change; refused low |
| `snowplow_authz_memo_deny_uncached_total` | `uint64` — denies (never cached, by design) | informational; should be > 0 and rising on a live cluster — a flat 0 with denied traffic would suggest the PERMITS-only rule regressed |
| `snowplow_rbac_rebuild_post_release_pickups_total` (expvar + OTLP, **#687**) | `uint64` — snapshot rebuilds the post-release re-check picked up: an RBAC event set dirty while the rebuild loop still held its slot, its scheduler returned, and the loop re-acquired the slot to publish it. Before #687 each of these waited for the NEXT RBAC event (a revoke could stay unpublished) | low and rising with RBAC churn; informational |
| `snowplow_rbac_snapshot_complete` (`internal/cache/rbac_readiness.go`, **#1231**; OTLP mirrors `snowplow_rbac_snapshot_complete` and `snowplow_rbac_snapshot_complete_elapsed_ms`) | `map{complete:0/1, elapsed_ms, unsynced_informers:[resource…], initial_publish_pending}`. `complete=1` while the RBAC snapshot the evaluator reads was built after all four RBAC informers synced and the initial publish is done, or the watcher runs no RBAC informers (cache off, or no watcher). `initial_publish_pending` = every informer synced, the initial publish not done (a rebuild that keeps panicking; see `snowplow_rbac_rebuild_panics_total`). `/readyz` is 503 while it is 0. `elapsed_ms` = process start to the first complete snapshot, `-1` until then. `unsynced_informers` names the RBAC informers still listing. | `complete` reaches 1 at boot and stays 1. Stuck at 0 = an RBAC LIST that does not complete (the pod stays NotReady by design); `unsynced_informers` names it. Boot-to-Ready is the later of this and `snowplow_prewarm_complete` |
| `snowplow_rbac_dangling_roleref` (`internal/cache/rbac_dangling_roleref.go`, **#947**) | map `{"ClusterRole": n, "Role": n}` — bindings in the last synced RBAC snapshot whose roleRef names a role that does not exist, by the kind of the missing role. Such a binding grants nothing; Kubernetes allows it. Keyed by kind only, never by a name. Each binding that enters or leaves the set logs one `cache.rbac.snapshot.dangling_roleref` / `_resolved` line | `0` when every binding's role exists. A non-zero value is a cluster configuration finding (a chart that ships a binding without its role), not a snowplow fault. The WARN lines carry redact labels, not names: list the objects with `kubectl get clusterrolebindings,rolebindings -A -o custom-columns=KIND:.kind,NS:.metadata.namespace,NAME:.metadata.name,ROLEKIND:.roleRef.kind,ROLE:.roleRef.name` and keep the rows whose role `kubectl get clusterrole <ROLE>` (or `kubectl get role -n <NS> <ROLE>`) cannot find |

#### RBAC publish health — "is a revoke stuck unpublished?" (#691)

A rebuild that panics on every attempt (since #687 it is retried on a 10ms→5s backoff) never
republishes: every later revoke stays unpublished and in-process authorization (`EvaluateRBAC`, the
UAF refilter, the sub-gen key rotation) keeps the revoked grant. `snowplow_rbac_publish_seq` simply
stops moving, which also happens on a QUIET cluster — so these three tell *stuck* apart from *quiet*.
All three are on `/debug/vars` and hand-wired OTLP, unlabelled.

| metric | meaning | healthy / alert |
|---|---|---|
| `snowplow_rbac_unpublished_event_age_seconds` (gauge) | age of the OLDEST RBAC event not yet reflected in a completed snapshot rebuild; **0 when everything seen has been rebuilt**. Stamped by `scheduleRBACRebuild`, moved into the running rebuild when it starts (an event arriving mid-rebuild keeps its own newer stamp), cleared when that rebuild completes, put back when it panics | **0** on a healthy or quiet pod (a rebuild takes milliseconds to seconds). **PAGE (security): `> 60` for 5m** — an RBAC change has been pending for over a minute |
| `snowplow_rbac_rebuild_panics_total` (counter) | recovered panics of the snapshot rebuild; each leaves the previous snapshot in force | **0**. **WARN: `increase(…[10m]) > 0`** |
| `snowplow_rbac_last_successful_publish_age_seconds` (gauge) | seconds since the last successful publish; 0 before the first | context only — it grows on a quiet cluster too. **Not an alert on its own**; read it next to the unpublished-event age (stuck = both growing; quiet = this growing, the other 0) |

### Security / verification counters on OTLP (#448)

These counters used to be `/debug/vars`-only, which needs a user JWT, so the
post-roll checks of three security releases went unread. Since #448 each one is
hand-wired in `internal/metrics/metrics.go` (`registerSecurityInstruments`, no
expvar→OTLP bridge) and reads the same typed accessor its expvar closure reads.
Rules the mirror follows:

- **Closed attributes (F8).** Every attribute comes from a code-defined set:
  `site` ∈ {restactions, widgets, seed, refresher}, `reason` ∈ {binding_set,
  rbac_subgen, no_identity}, `outcome` ∈ {group, hitter, evicted}, `class` ∈ {restactions, widgets,
  widgetContent, apistage, raFullList} (#378 re-mint), `stat` ∈
  the learned-capacity inputs, `bound` ∈ {none, memory, engine, probe}. No username,
  group or Secret name is ever an attribute. The drift, re-pick and re-mint
  counters emit their full closed sets (zeros included), so their series sets never grow
  with traffic.
- **Cache-off.** Same CFG-1 rule as the expvar keys: under `CACHE_ENABLED`
  off, none of these series is registered (absent, not zero).
- **Monotonic counters** are `ObservableCounter`s over their own atomics, and
  no series is derived by subtracting two others. Gauges are current-state.

| OTLP instrument | kind | meaning | healthy |
|---|---|---|---|
| `snowplow_l1_identity_class_drift_declined_total{site,reason}` | counter (sum) | L1 Puts / re-Puts the #424 guard declined because the writer's identity no longer belongs to the RBAC class the key was minted for | low, non-zero rate on a cluster with RBAC churn (a grant/revoke landing mid-resolve). `no_identity` should stay 0 |
| `snowplow_l1_representative_repick_total{outcome}` | counter (sum) | #444 refresher outcomes when a cell's recorded representative drifted out of its RBAC class: `group` (re-picked the canonical group representative), `hitter` (re-picked a recent hitter), `evicted` (no in-class representative; the cell was evicted). The evictions are also `snowplow_resolved_cache{stat=evict_no_representative_total}` (a gauge row, already on OTLP through the `snowplow_resolved_cache` mirror) | low; follows personal (User-subject) RBAC changes on representatives. `evicted` should stay well below `group` + `hitter` |
| `snowplow_l1_evict_unstorable_total{reason}` | counter (sum) | #1255 L1 cells evicted because a later resolve of their key was declined PERMANENTLY, so no writer could ever replace the old body: `declared_write`, `external_touched`, `requester_identity` (the body holds the caller's identity and the key does not, #1795), `stage_error` (beside a genuine external touch), `sensitive_resource`, `uaf`, `access` (a caller-specific access verdict in an identity-free body, #1730), `other`. The closed set is emitted in full, zeros included; the sum is `snowplow_resolved_cache{stat=evict_unstorable_total}`. The eviction's `cache.unstorable_evicted` line is INFO (designed work, not a failure) and does not ship at `LOG_LEVEL=warn`, so this counter is the signal that leaves the pod | low; one per edit that makes a cached RESTAction/widget unstorable (a transient endpoint failure never counts here) |
| `snowplow_resolved_cache_remint_total{class}` | counter (sum) | **#378.** refresher-terminal re-mints (BornAt resets under the same key, inside the lead window `[maxAge − L, …)`), by `class` ∈ {restactions, widgets, widgetContent, apistage, raFullList} — the full closed set is emitted (zeros included). Their sum is `snowplow_resolved_cache{stat=remint_total}` | > 0 per class with a **customer-warm** working set once a pod is older than `maxAge − L`; since #496 a zero per class is correct when nothing of that class is warm, so read it with `snowplow_resolved_cache{stat=remint_refused_cold_total}` before calling it inert; `evict_max_age_warm_customer_total` stays 0 apart from the #496 late-first-read residual (see its row above) — a sustained rise is still P5 |
| `snowplow_binding_set_memo_hits` / `_misses` / `_refused` | counter (sum) | subject binding-set digest memo (#424). The memo shard swaps on every RBAC snapshot publish | hit ratio `hits/(hits+misses)` high once warm. `refused` = 0 (cap 4096 per shard) |
| `snowplow_binding_set_memo_entries` | gauge | live entries in the current memo shard | ≈ active identities |
| `snowplow_learned_classes_registered` / `_seeded` / `_unseeded_capacity` / `_nav_only` | gauge | learned identity classes (#262): in the registry, admitted with ≥1 distinct target, left out by the capacity bound, seeded nav-only at boot then dropped | `seeded` ≈ 0 on group-only RBAC clusters (a group-only member is not a distinct target) |
| `snowplow_learned_classes_from_secrets` / `_secrets_unparseable` / `_secrets_stripped`, `snowplow_learned_clientconfig_secrets` | gauge | classes backed by a `*-clientconfig` Secret, Secrets no class could be read from (format drift), Secrets authn stripped of their expired credential (#1801: annotation `authn.krateo.io/credential-stripped-at` and no certificate; never counted unparseable), and every `*-clientconfig` Secret seen | **ALARM: `from_secrets == 0` while `clientconfig_secrets - secrets_stripped > 0`** (authn's certificate format moved); `secrets_stripped` alone is expected, not an alarm |
| `snowplow_learned_classes_capacity{stat}` | gauge | the measured inputs of the last learned-class bound decision (booleans as 0/1) | informational |
| `snowplow_learned_classes_capacity_bound{bound}` | gauge | 1 on the bound that kept out the first class not admitted in the last decision (none: all were admitted; probe: no unit cost was measured yet, one class was admitted alone), 0 on the others; no series before the first decision | informational |

The parity arm is `TestC7_OTLP_EveryDerivedStatLeavesTheProcess` (each series
driven to a distinct value through its production recorder, then read off the
OTLP/HTTP wire). The `metrics_448_security_otlp_test.go` arms pin cache-off
absence, attribute hygiene, the clientconfig alarm, and that the closed sets
match what the producers write.

### Informer / discovery surface

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_plurals_registered_gvrs` (`internal/cache/registered_gvrs_expvar.go`) | `{count, gvrs:[…], last_register_unix_ns}` — live set of GVRs with a registered informer | `count` tracks the cluster's served GVR set; two scrapes with identical `last_register_unix_ns` = informer set quiesced |
| `snowplow_crd_discovery` (`internal/cache/crd_discovery_expvar.go`) | `map{stat → value}` derived from the `CRDDiscoveryStats` tags (1.12.6 C7); mirrored to OTLP as `snowplow_crd_discovery{stat}`. Per-stat table below | `events_dropped`/`*_skipped_ng`/`panics_recovered` should be **0** |
| `snowplow_crd_schema_memo_hits_total` / `_misses_total` / `_stale_dropped_total` / `_invalidations_total` (`internal/resolvers/crds/schema/schema_cache_metrics.go`) | compiled-CRD-schema memo counters | high hit ratio warm; stale-drops expected under concurrent CRD install |
| `snowplow_sa_discovery_builds_total` / `_invalidations_total` / `_fallbacks_total` / `_impersonated_rejected_total` (`internal/dynamic/cached_client_metrics.go`) | SA-discovery client lifecycle; `impersonated_rejected` = an impersonating config refused by the SA singleton (#608) | fallbacks low; climb = discovery degrading; builds ~1 per process and `impersonated_rejected` 0 — non-zero is the #608 signature |
| `snowplow_refresh_failed_by_class` (expvar map `<err_class>/<stage>`, `internal/cache/refresher_metrics.go`) / OTLP `snowplow_refresh_failed{err_class,stage}` | refresh failures by closed-set class (`forbidden`, `unauthorized`, `not_found`, `timeout`, `unavailable`, `schema_invalid`, `discovery`, `jq`, `destination_refused` (#1131), `type_not_installed` (#1414), `redirect_refused` (snowplow refused a redirect the upstream answered, #729), `bad_gateway` (any other 502), `server_error` (a 5xx other than 500, 502, 503 and 504), `unclassified`). A 5xx is classed by its code, never by an InternalError a 502 or another 5xx was given: client-go and plumbing (v1.84.0) give it one, but InternalError is a 500's reason (#1481). Only `forbidden` and `destination_refused` skip the requeue budget. Resolve stage (`apiref`, `widget_data`, `resources_refs`, `validate`, `refetch` (the refresher's re-fetch of the cell's own CR, #630), `none`) (#608) | alert on `unclassified` > 0 and on `forbidden`/`validate` > 0 |
| `snowplow_discovery` (`internal/dynamic/partial_discovery.go`, #517) | `{total, partial_total, fatal_total, failed_groups:[…]}` for `Client.Discover` (the `GET /list` discovery). `partial_total` counts PARTIAL discoveries honoured as degraded (one or more API group/versions failed, the healthy groups were still served); `fatal_total` counts the discoveries with no usable result: `/list` answers them with the apiserver's 401, 403 or 429 when it refused the caller, and with a 500 otherwise; `failed_groups` names the group/versions of the most recent degradation. NOT gated on `CACHE_ENABLED` — `/list` performs discovery either way | `partial_total`/`fatal_total` **0** while `total > 0` = healthy. A climbing `fatal_total` can be callers without the discovery grant: read the status on the `discovery failed` line. `total == 0` means no `/list` traffic, NOT health — always read the pair. A climbing `partial_total` with a group named in `failed_groups` = a stale aggregated APIService: `/list` is serving a SHORTER list than the cluster has |

#### `snowplow_informer_watch` stats

Two 1.12.7 counters for informer failures that previously left no trace anywhere but a log line.
Tag-derived (`InformerWatchStats`), so they reach expvar, OTLP, this doc's guard and the C7 parity
arms from one struct tag each.

| stat | meaning | healthy range |
|---|---|---|
| `watch_errors_total` | reflector `ListAndWatch` errors across **every** informer family (per-GVR, secrets, controller-health). Counts EVERY invocation — our handlers replace client-go's default and each logs only its FIRST failure, so before this a watch failing once and a watch failing every second produced the same single WARN | **0**. A climbing value is the retry RATE, which is the thing the one-shot WARN hides. Read it next to `cache.watch.broken` / `cache.secrets.watch.broken` |
| `confirm_retracted_total` | GVRs whose servability confirmation was retracted **after having been granted**, on a **definite-absent** discovery answer — either a **successful** `ServerResourcesForGroupVersion` whose list omits the resource, or an **authoritative** `NotFound(404)`/`Gone(410)` error (the apiserver stating the group/version is gone). A retracted GVR silently stops serving from the informer and falls through to the apiserver; #217 took a day to characterise because the retraction left no trace. Counted only when a confirmation actually existed, so ordinary teardowns of never-confirmed GVRs do not inflate it. **#217:** a *transient* discovery error (timeout/5xx/throttle/transport/nil list) no longer retracts — it fails open and increments `confirm_retained_unknown_total` instead. An authoritative 404/410 still retracts, so `RefreshDiscovery` stays the reconciling backstop for a genuine removal whose CRD-DELETE event was missed | **0** in steady state. Non-zero is expected around a CRD upgrade or delete — use the by-reason map below to tell which |
| `confirm_retained_unknown_total` | **#217 detector — pairs with `confirm_retracted_total`.** Retain-on-**unknown** decisions: a granted confirmation **held open** because discovery was genuinely uncertain — a *transient* error (timeout/5xx/throttle/transport) or a nil list, where conjunct-4 could not be evaluated — rather than retracted. Fail-open on uncertainty ONLY; an authoritative `NotFound`/`Gone` is definite-absent and **retracts** instead (never held). Mirrors the #119 group pre-check registering when `ServerGroups()` cannot answer. Incremented **per decision** (per group/version per refresh), so it carries the flap RATE. Unlike `confirm_retracted_total`, which reads-as-*health* during flaky discovery (retractions stop once errors stop), this reads **non-zero DURING** the defect, so it is the real detector | **0** in steady state. `retained_unknown` climbing while `retracted` stays **flat** = discovery is blipping and fail-open is holding a healthy GVR (working as designed, **not** an error). Both climbing = a genuine type change amid discovery noise. Use the by-reason map below |
| `confirm_late_absent_total` | #1787: answers of discovery that a type is **not there** which were asked before a newer answer said that it **is**, and so changed nothing. Two questions overlapped, for example right after an install; before #1787 such an answer made the type unready again until the next check, up to 30 s | usually **0**. A few after an install are normal. Not an error at any value |

`snowplow_informer_confirm_retracted_by_reason` is the `{reason}` breakdown, a map keyed by the
code path that retracted: `discovery_refresh` / `scoped_confirm` / `walk_confirm` (a **definite-absent**
successful discovery) and `stale_version_pruned` / `crd_deleted` (the informer
was torn down; #870 deleted `schema_relist` and `store_repair` — a schema change and a repair no
longer tear it down). It rides alongside rather than inside the tagged family because the C7 tag system
has no label facility — a `stat` tag yields exactly one scalar.

`snowplow_informer_confirm_retained_unknown_by_reason` is the matching `{reason}` breakdown for the
retain-on-unknown detector, keyed by the discovery-error **class**: `discovery_error` (a generic
`ServerResourcesForGroupVersion` error), `timeout` (an apiserver timeout / unavailable / throttle /
internal-error class) and `nil_list` (no error but a nil resource list). Same shape and gating as the
retracted map — one scalar per key, published outside the tagged family for the same reason.

#### `snowplow_reflector_path` stats

**#237 A3.** Which path our informers' LISTs and WATCHes take on the wire, per process, plus a
per-GVR breakdown. Before this the question "is this GVR being served from the apiserver watch
cache, or is it paging etcd?" was answerable only from a `slog.Info` — and the chart ships
`LOG_LEVEL=warn`, so the live pod's 20 h log was 217 WARN + 30 ERROR and **zero INFO**. Absence
there was a statement about the instrument, not about the code path. Tag-derived
(`ReflectorPathStats`), so the counters reach expvar, OTLP, this doc's guard and the C7 parity
arms from one struct tag each.

Classification is on the request **path shape**: only GETs to a collection endpoint
(`/apis/<g>/<v>/<r>`, `/api/<v>/<r>`, with or without an interposed `/namespaces/<ns>/`) are
bucketed. Named GETs, subresources, discovery, non-resource paths and every non-GET verb are
**not counted at all** rather than swept into a catch-all — the wrapper rides the shared
`rest.Config`, so a catch-all would mix "the reflector listed" with "a customer request fell
through to the apiserver", which is two regimes in one number.

| stat | meaning | healthy range |
|---|---|---|
| `reflector_transport_requests_total` | every outbound request the wrapper delegated | **DENOMINATOR, not a detector.** `0` means the wrapper is not installed (or the process issues no requests) and makes every zero below meaningless |
| `reflector_collection_requests_total` | collection GETs (LIST or WATCH) classified into the five buckets below | climbing. `transport > 0` with **this at 0** is the alarmable reading: the wrapper sees traffic but recognises no LIST at all — a broken classifier masquerading as a quiet reflector |
| `reflector_watchlist_established_total` | WATCHes carrying `sendInitialEvents`: initial state streamed from the apiserver watch cache | climbing on a server that honours watch-list. **Flat or 0 means nothing on its own** — read it against the two `list_*` counters below; the PAIR is the detector |
| `reflector_watch_plain_total` | WATCHes without `sendInitialEvents` — the ordinary re-watch after a clean timeout | climbs under **both** regimes, so it is not a discriminator; it is the proof the wrapper is wired at all |
| `reflector_list_page_total` | LISTs carrying a `continue` token | a continue page is an etcd read by definition and its page size bounds it — correct traffic, not a bypass |
| `reflector_list_etcd_delegated_total` | LISTs carrying a `limit` **together with** a `resourceVersion` that is neither empty nor `0` — delegated to etcd, **skipping the watch cache** | **non-zero by construction on today's binary** (`listOptionsTweak` sets `Limit` unconditionally, inside the ListFunc, after the pager has already decided). This is the C1 follow-up's only production proof: it must read **0** once the tweak mirrors client-go's rule |
| `reflector_list_cache_eligible_total` | every other LIST (`resourceVersion` empty or `0`, or no `limit`) — the cacher can serve these | climbing at boot, ~0 afterwards |
| `reflector_path_transitions_total` | per-GVR path changes, including each GVR's first observation | one per GVR at boot, then **flat**. A later increment means a GVR flipped between `watchlist` and `list` and is paired with a `cache.reflector.path` WARN naming the GVR and both sides |

`snowplow_reflector_path_by_gvr` is the per-GVR breakdown, a map of GVR → current path
(`watchlist` or `list`). It rides alongside rather than inside the tagged family for the same
reason the retraction breakdown does — a `stat` tag yields exactly one scalar. This map is what
answers "has **this** GVR relisted, and how?", which #237 recorded as unanswerable from outside
the process: `watch_errors_total` is a single global total that cannot separate one GVR failing in
a loop from every GVR recycling normally.

**The map is narrower than the counters, on purpose.** A GVR appears only while it has a
registered informer, and only a request shaped like a reflector establishment updates it —
a watch carrying `sendInitialEvents`, or a LIST carrying a `resourceVersion` (`r.list()` always
sets one; our own passthrough and fallthrough LISTs do not). Without those two rules the map
would record for LISTs no reflector issued: in `CACHE_ENABLED=false` there are **no reflectors at
all**, yet a passthrough LIST would raise a `cache.reflector.path` WARN saying the apiserver
stopped honouring `SendInitialEvents`; and a fallthrough LIST for a registered-but-unservable GVR
would flip an established `watchlist` to `list` and back on the next re-establishment. The
counters are deliberately *not* narrowed — an inflated total is a number you can caveat, an alarm
naming a cause that did not happen is not. The row is dropped when the informer is torn down, so
after a CRD version is retired no path is reported for it; a rebuild logs a fresh first
observation, which is what you want confirmed after a relist.

The log line is `cache.reflector.path`, at **WARN** and **only on a transition** (first
observation, and any change after). Warn because the chart ships at warn and an INFO line would be
invisible exactly when it is needed; transition-only because a per-request line would flood the
log it is meant to be readable in.

#### `snowplow_store_verification` stats

**#237 B.** Does the informer store still agree with the apiserver? Before this, nothing in
snowplow handled *"still there, but different"*: `DepTracker.OnUpdate` fires on the watch UPDATE
event (for a LOST event the signal and the data share one failure), the C2 relist bridge diffs
`ns/name` key SETS (a key present on both sides takes the `continue` no matter how much its
content changed — which is why `relist_bridge_enqueued_total` read 0 across 108 runs, correctly),
and the C3 reconcile audit acts only on `objAbsent` (a present-but-stale object is skipped before
any field is compared, which is why the live capture read `divergent: 0` with the defect active).
Every safety net was a **deletion detector**.

The comparison runs where truth already arrives: every relist fetches the complete authoritative
object set for its GVR, and a decorator on the ListerWatcher diffs it against the store an instant
before `Replace()`. Total coverage per GVR, **zero additional apiserver load**, and it fires on the
event rather than on a cadence. The deadline walker below is the backstop for GVRs whose watch only
ever recycles and therefore never snapshot.

**READ THIS BEFORE READING A ZERO.** The oracle is *the snapshot we just received*, not the
apiserver. These counters answer "does our store match the object set the apiserver last handed
us", **not** "does our store match the apiserver". If the incoming snapshot is itself a stale
watch-cache read — #237's *"the relist happened and did not fix it"* candidate — the comparison
finds equality and **every divergence counter reads 0 with the defect active**. The forced pass is
only partly immune: `ResourceVersionMatch=NotOlderThan` at our own `lastSyncRV` makes the cacher
block until it reaches OUR resourceVersion, which is a guarantee about our store's position, not
about etcd's. This is not closed, because the only thing that would close it is a quorum read per
snapshot — precisely the apiserver load the cache exists to avoid.

**So what this deliverable may be said to have done, with the qualifier attached every time:** it
closes invisibility for every loss class **except a stale cacher**. Root cause on #237 is still
**open** and the stale-cacher candidate is live, so this must not be described as having made #237
detectable — only its other candidate classes.

The four divergence classes carry a **site**. `snapshot` divergences are already repaired by
client-go (`processDeltas` writes the store and *then* calls the handler), so
`store_repairs_fired_total` correctly stays 0 for them; only `forced` divergences need snowplow's
own repair verb. Without the split, "divergence climbing while repairs flat" would fire on every
correctly repaired snapshot divergence — and an alarm that cries wolf gets muted, taking the
signal it exists for with it.

| stat | meaning | healthy range |
|---|---|---|
| `store_verifications_total` | completed comparisons (snapshot plus forced) | **DENOMINATOR, not a detector.** Climbs in both regimes. A zero here makes every zero below meaningless |
| `store_objects_verified_total` | objects compared across all verifications | **DENOMINATOR.** Per forced pass it must advance by the GVR's FULL `indexerCount` — a shortfall means sampling crept in and the coverage guarantee (*the deadline chooses WHEN, never WHAT*) is silently gone |
| `store_verification_forced_lists_total` | `PartialObjectMetadata` LISTs issued by the deadline walker | **DENOMINATOR for the forced path.** At most one per GVR per `maxVerificationAge` (= `ResolvedCacheTTL`, 3600 s default). Above that rate the deadline or the pacing is broken — the failure mode that could pressure the apiserver |
| `store_divergent_lost_update_snapshot_total` | same uid, different `resourceVersion`, found at a snapshot — a lost UPDATE | **0**. Non-zero during #237. Already repaired by client-go when counted here |
| `store_divergent_lost_update_forced_total` | same class, found by the deadline pass | **0**. NOT self-repairing: climbing while `store_repairs_fired_total` stays flat is detection without repair |
| `store_divergent_lost_delete_snapshot_total` | in the store, absent upstream, found at a snapshot | **0**. Repaired by client-go's synthesised `Deleted` delta |
| `store_divergent_lost_delete_forced_total` | same class, found by the deadline pass | **0**. Needs the repair verb |
| `store_divergent_lost_add_snapshot_total` | upstream, absent from the store, found at a snapshot | **0**. NOT counted on a GVR's first sync — an empty store against a full set is the normal case, and that skip is `skipped_by_reason{initial_sync}` |
| `store_divergent_lost_add_forced_total` | same class, found by the deadline pass | **0** |
| `store_divergent_uid_mismatch_snapshot_total` | same `(namespace,name)`, **different uid** — a delete-and-recreate phantom | **0**. The class every existing repair path is structurally blind to: the C2 bridge diffs `ns/name`, and `ResolvedKeyInputs` carries no object uid, so a recreate under the same name reuses the byte-identical L1 cell |
| `store_divergent_uid_mismatch_forced_total` | same class, found by the deadline pass | **0**. Load-bearing rather than defensive — #237's ten-day staleness IS a uid phantom |
| `store_divergence_candidates_total` | RAW divergences: keys on which the store and the read disagreed before the lost-update rule judged them (#918), at either site. Each is then cleared, published as a loss, held pending, or left undecided | ~0 on a quiet cluster. Under churn it climbs with `store_divergence_cleared_total`, not with the divergence counters |
| `store_divergence_cleared_total` | Divergence candidates the lost-update rule cleared, at either site (#918). A candidate is ordered against the read it is held to (the forced LIST's own revisions, or the relist snapshot) with `resourceversion.CompareResourceVersion`, and counts only if the store is behind that read **and** its applied position (`Store.LastStoreSyncResourceVersion`) has reached it | Not a defect counter. Under churn this is what the forced lost-update counters used to report, and repair, as losses (#872, #918) |
| `store_divergence_store_ahead_total` | Of the cleared: the store held a newer state than the read, or deleted or created the object after it | Not a defect counter; it climbs with churn during forced passes |
| `store_divergence_received_total` | Candidates whose store did not hold the read's state but had **received** it (or a newer one) and not applied it yet (#878). Counted only when the store's own state disagreed. On the forced pass such a key is held **pending** until the apply lands, so a delivery the queue drops is still judged; on the snapshot path, where nothing can wait, it is cleared | Not a defect counter. Rising with CPU load means the informer applies what it receives slowly — a different problem from a lost update |
| `store_divergence_undecided_total` | Candidates the rule could not decide and did not publish: a pair of resourceVersions the API does not let a client order (an aggregated API or a malformed version: KEP-5504, `CompareResourceVersion` refuses it), a key a relist tombstone removed, or a pending key on a GVR with no delivery record | **0** for kube-apiserver types. Steady non-zero for an aggregated API is the API contract, not a defect |
| `store_divergence_pending_keys` (gauge) | Forced-pass candidates held **pending** now: the store is behind the read and its applied position has not reached it, it has received the read's state and not applied it, or a relist tombstone removed it during the pass. Each is re-judged on its GVR's next applied add, update or delete, and by the GVR's **next forced pass**, which judges it against its own read before taking its own. A bookmark advances the position with **no callback** in client-go v0.36.5 (`thread_safe_store.go:447-458`, `controller.go:279`), so on a GVR that only receives bookmarks that pass decides it. GVRs holding pending keys and the most overdue GVRs take the walker's turns **alternately**, so neither can starve the other. A key leaves the gauge only **after** its outcome is published (a loss: divergence recorded and repair enqueued), so 0 means every resolved outcome is already visible. Per GVR: expvar `snowplow_store_verification_pending_by_gvr`, OTLP `snowplow_store_divergence_pending_keys_by_gvr` | 0, or briefly non-zero under churn. Steadily non-zero means a watch is not catching up |
| `store_divergence_pending_oldest_age_seconds` (gauge) | How long the oldest pending key, on any GVR, has been pending — across the passes that re-read it, so a key that stays pending pass after pass ages instead of resetting | Below one walker turn plus the watch's lag. Growing without bound means a key no event or pass is deciding |
| `store_position_unavailable` (gauge) | **1** when client-go's AtomicFIFO is off: the store's applied position is then always empty and the forced pass cannot decide a lost update. It does **not run** (`store_verification_skipped{position_unavailable}`), and every GVR reads as **unverifiable** with reason `position_unavailable` — never as verified. Logged once at startup, at ERROR, as `cache.store_verification.position_unavailable` | **0** (AtomicFIFO is on by default from client-go v0.36) |
| `store_divergence_pending_resolved_lost_total` | Pending keys that resolved to a **lost** update once the store's applied position reached their read; published and repaired by the resolver after their pass | **0** |
| `store_divergence_pending_resolved_received_total` | Pending keys that resolved to not lost: the watch caught up | Not a defect counter |
| `store_divergence_pending_superseded_total` | Pending keys still undecided when their GVR's next forced pass began; that pass judges them again against its own newer read | Not a defect counter; on a bookmark-only GVR this is how a pending key is decided |
| `store_divergence_unrecorded_total` | Forced-pass divergences published for a GVR with **no delivery record** (a re-registered shared-factory GVR whose started informer refuses `SetTransform`). The rule still orders the store against the LIST; what the store received and not yet applied, and its applied deletes, are unknown | **0**. `cache.strip.set_transform_failed` in the log names the GVR |
| `store_gvrs_unverified` | servable, synced, reachable GVRs past `maxVerificationAge` | **0**. During #237 with B working this reads **0** — the deadline reached the GVR and found the divergence. It is NOT the detector; it is the DENOMINATOR that makes a zero divergence readable: `(unverified 0, divergent 0)` = *I looked and found nothing*; `(unverified >0, divergent 0)` = **I did not look**. That is exactly the distinction the 1.12.6 audit's `divergent: 0` could not express |
| `store_gvrs_unverifiable` | registered GVRs no mechanism reaches right now — breakdown in `snowplow_store_verification_unverifiable_by_reason` (`retracted` / `not_synced` / `unreachable` / `position_unavailable`: client-go AtomicFIFO off, so the forced pass cannot decide a loss, #918) | **0**. Split from `store_gvrs_unverified` so a retracted GVR cannot be quietly dropped from that gauge's set and produce a zero that reads as health |
| `store_gvrs_undecorated` | registered GVRs whose informer never got the verifying ListerWatcher, so only the deadline pass covers them | **not 0** — the healthy value is the size of the non-streaming class (GVRs whose informer client-go constructs internally, where snowplow cannot decorate the ListerWatcher). Read it as a CLASS, not a list: membership follows from informer routing, which H5 has already changed once. Watch for the JUMP: with `RESOLVER_COMPOSITION_STREAMING_LIST=false` this goes to nearly every GVR while every `*_snapshot_total` silently drops to 0 |
| `store_verification_max_age_seconds` | oldest age-since-last-verified across the `store_gvrs_unverified` set | at or below `maxVerificationAge`. **At boot it reads age-since-REGISTRATION and never 0** — a never-verified GVR excluded from the max would read 0 while nothing had been verified at all |
| `store_verification_skipped_total` | comparisons declined — breakdown in `snowplow_store_verification_skipped_by_reason` | read the **breakdown**, never this total: it deliberately spans expected reasons (`initial_sync`, once per GVR per informer lifetime; `undecorated_informer`, once per undecorated registration) and unexpected ones (`torn_down`, `metaclient_nil`, `list_error`, `no_sync_position` — the last meaning the watcher held no recorded sync position, so the pass could not issue a LIST whose result is provably no older than the store, and **skipped rather than downgrading to** `resourceVersion=0`, which can answer from behind our store and invert every divergence class. A GVR whose pass ends without completing goes to the back of the walker's turn order, so it cannot starve the others, #875). It is what gives *"no divergence found"* its scope — without it, a pass that never ran and a pass that found nothing are the same zero |
| `store_verification_invalidated_total` | verifications ended by a servability retraction | **CONTEXT, NOT A DETECTOR** — it climbs in both regimes (krateo-057 measured 10,011 `discovery_refresh` retractions in 18 h). It is what explains a GVR's age resetting with no verification having run |
| `store_repairs_fired_total` | targeted relists fired to repair a divergence the deadline pass found | **0**. Read it AGAINST `store_divergent_*_forced_total`: divergence climbing while this stays flat is a green counter over a still-wrong store |
| `store_repair_ineffective_total` | repairs after which the NEXT verification still reported divergence | **0, and ALARMABLE.** The only stat here whose non-zero means the **detector** is wrong rather than the store: a full relist that does not clear a divergence does not indicate a lost event |
| `store_repair_unsupported_total` | divergences whose GVR cannot be repaired by a relist at all, because its informer comes from the **shared dynamic factory** — which caches by GVR with no eviction API, so a teardown plus re-register hands back the **stopped** informer and kills the cache for that GVR instead of repairing it | **0** in production, where the streaming path owns the informer for the overwhelming majority of GVRs. Non-zero is the honest statement that this GVR is **detected and never repaired** — a state that would otherwise be indistinguishable from a divergence nobody acted on, and one the permanence bound below does NOT cover. The refused set is a CLASS — *a GVR whose informer is factory-built rather than owned* — determined by construction and recorded at registration, never inferred from the GVR's group. Naming today's members here would make this row wrong the next time informer routing changes |
| `store_repair_suppressed_total` | GVRs the circuit breaker has latched | **0**. Non-zero means the staleness bound no longer holds for that GVR — it is **unbounded** and the alarm is the only mitigation. Detection continues; the breaker never produces silence |
| ~~`store_repairs_pending`~~, ~~`store_repair_queue_age_seconds`~~ | **Deleted in #870 (1.12.60)** with the serialised repair queue they measured. A build's open window is `store_swap_known_stale_window_open_seconds_max` (below) | — |

**Since #870 (1.12.60) a repair BUILDS the replacement beside the live informer and swaps it in.**
The GVR stays servable for the whole build (it keeps its confirmation, and the servability epoch
does not move), the only apiserver LIST per repair is the new copy's own, and the swap delivers
exactly the keys whose bytes changed (M) to every handler, as ordinary per-key events. There is no
queue, no serialisation and no timer: a build ends on an event (its sync installs it; a terminal
LIST refusal, a GVR teardown or a clean verification pass that leaves it without a reason aborts
it). The keys the build will change stay **known-stale** until the swap — served from the live
copy, counted, and pushed at the swap — under the `store_swap_known_stale_*` family below. The log
lines are `cache.store.divergent` at **WARN**, `cache.store.swap.requested` /
`cache.store.swap.installed` / `cache.store.swap.build` at INFO (metadata only), and
`cache.store.repair_ineffective` at **ERROR**.

Two rules of the install (#928 review):
- **The new copy's watch state is judged at the install by the live copy's own recovery rule.** A
  reflector error the copy has since listed past (its position advanced and it is synced) is
  healed and not copied: one retried LIST never leaves the GVR unservable. An error it has not
  recovered from is copied, and because that install is then an exit from servable, it moves the
  servability epoch (owner ruling 1). `cache.store.swap.installed` carries `servable`.
- **The new copy is unmuted in each listener's own order.** A `swapUnmute` notification goes
  through the new informer's handler path; everything a listener received before it stays muted.
  A notification still queued at the unmute therefore never reaches a consumer that already acted
  on a newer version. Nothing waits for the listeners to reach it: M is computed once it is
  enqueued, which no consumer can tell apart (the reasoning is at step 5 in `store_swap.go`).

**What this does and does not close.** Invisibility is closed for every loss class **except a stale
apiserver watch cache** — see the scope limit above; that qualifier travels with every claim made
about this deliverable. Staleness is bounded by `maxVerificationAge` + one build (the new
copy's LIST) for a GVR that is repairable and unsuppressed — the known-stale window, measured by
`store_swap_known_stale_window_seconds_total`. It is **unbounded** for two classes: a GVR the
circuit breaker has latched, and **a GVR whose informer is factory-built rather than owned**, which
is detected, refused out loud, and never repaired. Neither is a bound and neither may be described
as one.

#### `snowplow_first_login_lane` (#1718)

The first-login lane claims a landing key as soon as an answer names it, before it builds it (see
`internal/handlers/dispatchers/first_login_lane_claims.go`); a /call for a claimed key joins the
lane's build or takes the key over, and never resolves it a second time. The counters are a tagged
family (`snowplow_first_login_lane`, OTLP `snowplow_first_login_lane{stat=...}`). The lane's own
scalar counters stay beside it as `snowplow_first_login_lane_*` expvars (`enqueued_total`,
`started_total`, `completed_total`, `handed_back_total`, `rejected_total` = over the memory bound,
`no_units_total` = no declared shell, `home_unresolved_total` = no home page followed,
`nav_boundary_unknown_total` = the reservation of that sign-in misses what is below a widget the walk
never resolved, `units_total`, `running` = people being worked on, `units_in_flight`, `queue_depth` =
units waiting for a slot, `secret_to_first_unit_seconds`,
`secret_to_complete_seconds`). No identity, class, key or resource name is a label.

| stat | meaning | healthy range |
|---|---|---|
| `rejected_not_ready_total` | first logins refused because the pod was booting | small, boot only |
| `rejected_duplicate_total` | first logins of a class already being worked on | small |
| `landing_empty_total` | lane jobs that found no unit the class may build (handed back) | 0 |
| `units_claimed_total` | landing keys registered as claimed before building | tracks the landing-set size per class |
| `units_built_total` | claimed units built by the lane | most of the claims |
| `units_promoted_total` | claimed units a customer /call took over before the lane started them | grows when customers beat the lane |
| `units_released_unbuilt_total` | claimed units released without a build (a skip rule, a failure, an ended lane) | small; every release wakes no one that cannot resolve for itself |
| `call_joined_claim_total` | /calls that waited on a claimed key the lane was building | |
| `call_promoted_total` | /calls that took an unstarted claim over and built it | equals `units_promoted_total` |
| `call_no_claim_total` | single-flight /calls that found no claim on their key | every other /call |
| `shared_computed_total` | RESTAction answers computed for a person while the lane works on them, by its parts or by the person's own /calls | about the number of different RESTActions of a first page, per person; more when the lane queues for memory while the person asks |
| `shared_waited_total` | waits for an answer that another part of the same person's page was computing, counted when the wait ends | |
| `shared_wait_ms_total` | milliseconds that those waits took together; divided by `shared_waited_total`: the mean wait | a mean well below the time of one computation |
| `shared_taken_over_total` | answers taken from another part of the same person's page instead of computed; 0 with `shared_computed_total` rising: the sharing isn't at work | larger than `shared_computed_total` |
| `shared_refused_own_token_total` | computed, not passed on: read with the token of who asks | the RESTActions that do so |
| `shared_refused_outside_total` | the same: data of a third party | the RESTActions that ask one |
| `shared_refused_secret_total` | the same: read from a Secret | the RESTActions that read one |
| `shared_refused_write_total` | the same: the RESTAction writes | the RESTActions that write |
| `shared_refused_identity_total` | the same: a nested widget shows who asks | small |
| `shared_refused_circle_total` | the same, or not taken: a nested resolve in it stops, or would stop, because of the widget that asks | 0, or small where a RESTAction leads back to a widget that reads it |
| `shared_refused_failed_total` | the same: a step failed, or isn't known not to have | 0 |
| `shared_refused_old_total` | the same: built from an answer known to be old | small |
| `shared_refused_uncertain_total` | the same: the cluster's rights were not read completely | 0 after the start |
| `shared_refused_changed_total` | the same: something it was built from changed meanwhile | grows with the changes in the cluster |
| `shared_refused_rights_total` | the same: the person's rights changed meanwhile | small |
| `shared_refused_cut_total` | computations cut before their end; one of the parts that waited computes | small |

#### `snowplow_store_swap` and `snowplow_store_swap_known_stale` (#870)

A store repair (reason `divergence`) and a CRD schema change (reason `schema`) build the
replacement informer beside the live one and swap it in (`store_swap.go`). The scalar counters are
a tagged family (`snowplow_store_swap`, OTLP `snowplow_store_swap{stat=...}`); the known-stale
family carries labels and is hand-wired on OTLP (`internal/metrics/store_swap_metrics.go`) and
published on expvar as `snowplow_store_swap_known_stale` (`<reason>|<outcome>` / `<reason>|<close>`
keys). Every instant reads the dirty-window clock (#930). No key, body or identity reaches any series.

| stat | meaning | healthy range |
|---|---|---|
| `store_swaps_total` | builds installed (swapped in) | tracks repairs + schema changes |
| `store_swap_superseded_total` | installs superseded by a later install during their retiring wait; the later swap delivered for both | 0; small on bursts of schema changes |
| `store_swap_m_keys_total` | Σ\|M\|: keys whose bytes differed between the new copy and what the consumers last acted on | small: the changed keys only |
| `store_swap_deliveries_total` | swap deliveries the dep handler acted on (≤ \|M\|: a key a live event delivered first is skipped, v5.1 C1) | ≤ `store_swap_m_keys_total` |
| `store_swap_reused_objects_total` | objects a new copy shared with the live copy (equal bytes) | ≈ the store size per swap |
| `store_swap_regressed_keys` | deliveries that stepped a consumer back to an older resourceVersion than it had acted on: the new copy synced behind the live one (F8), and the older body came through its swap delivery or through its lagging watch after the unmute. Each converges as that watch catches up. Ordered with the API's resourceVersion order (#918); a pair it does not let us order is not counted | 0; rare |
| `store_swap_schema_unowned_total` | CRD schema changes on a GVR whose informer comes from a shared factory: no copy can be listed under the new schema beside it, so objects listed under the old schema keep being served until that informer re-lists by itself (log `cache.store.swap.schema_unowned`). A divergence there counts `store_repair_unsupported_total` instead | 0 in production, where the streaming path owns nearly every GVR |

| OTLP instrument (expvar key under `snowplow_store_swap_known_stale`) | labels | meaning |
|---|---|---|
| `snowplow_store_swap_known_stale_keys_total` | `reason`, `outcome` | known-stale coordinates per build (`divergence`: the confirmed keys; `schema`: M) |
| `snowplow_store_swap_known_stale_builds_total` | `reason`, `outcome` | builds with ≥ 1 known-stale coordinate |
| `snowplow_store_swap_known_stale_window_seconds_total` | `reason`, `outcome` | detection (or the CRD event) → no observed viewer still owed a frame |
| `snowplow_store_swap_ledger_closes_total` | `reason`, `close` | push-ledger entries closed: `pushed`, `pushed_on_arm`, `pushed_resync` (a frame WRITTEN), `known_stale`, `evicted`, `live_event` |
| `snowplow_store_swap_detect_to_push_ms` (histogram) | `reason`, `close` | per entry, detection → close |
| `snowplow_store_swap_install_to_push_ms` (histogram) | `reason`, `close` | per entry, install → close (the shape of `snowplow_apistage_stale_to_push_ms`) |
| `snowplow_store_swap_known_stale_keys_open` (gauge) | `reason` | known-stale coordinates in open windows |
| `snowplow_store_swap_known_stale_window_open_seconds_max` (gauge) | `reason` | age of the oldest open window — a window that never ends is visible here |
| `snowplow_store_swap_ledger_owed` (gauge) | `reason` | entries refreshed with no subscriber now — an expected outcome, not a detector |
| `snowplow_store_swaps_by_gvr_total` (expvar `snowplow_store_swaps_by_gvr`: `{"<gvr>": {"<outcome>": n}}`) | `gvr`, `outcome` | **which GVR a build swapped**: builds by GVR and outcome `installed` (the GVR was swapped: its new copy delivered M), `superseded` (a later install absorbed it before its step 3 and delivered for both), `abort_clean`, `abort_refused`, `abort_teardown` (no swap). `gvr` is `GroupVersionResource.String()`, the spelling `snowplow_resolve_collection_lists` uses (#991); no identity. A GVR appears once it has had a build, with every outcome present |

`outcome` ∈ `swap`, `abort_clean`, `abort_refused`, `abort_teardown`. The window and the ledger
are defined in `store_swap_ledger.go`; #710's 10 s bar is exceeded by design for a real loss at
50K (the window is at least the new copy's LIST), and these counters are that evidence.

#### `snowplow_crd_discovery` stats

| stat | meaning | healthy range |
|---|---|---|
| `events_enqueued`, `events_processed` | CRD lifecycle events (ADD/UPDATE/DELETE) enqueued to / processed by the single discovery worker | processed tracks enqueued |
| `events_parked` | **1.12.5.** submits that had to wait on a full queue (the worker fell 256 events behind; the informer processor goroutine parks up to 30 s) | 0 on a stable cluster; bursts during a bulk CRD install |
| `events_dropped` | lifecycle events dropped after the park deadline — the last resort. A dropped DELETE means an informer is never torn down and its dependent L1 entries stay resident until TTL | **0** |
| `discovery_invoked` | ADD/UPDATE passes that ran `DiscoverGroupResources` (**#218:** only when the schema OR discovery-identity fingerprint changed — no longer on an idle ~9.5min re-list) | tracks real CRD churn; **flat** across idle re-lists |
| `discovery_skipped_ng` | ADD/UPDATE decode-skip / no-group / no-SA-rc | **0** — a non-zero value is the silent-skip defect class |
| `deletes_processed` | successful DELETE teardowns (informer removed, dependents dirty-marked) | tracks CRD deletions |
| `delete_skipped_ng` | DELETE decode-skip / no-served-versions / no-plural | **0** |
| `panics_recovered` | discovery passes that panicked (recovered; the worker survives) | **0** |
| `schema_relists_fired` | ADD/UPDATE passes that relisted ≥1 GVR on a detected structural-schema change | tracks CRD schema churn |
| `schema_unchanged` | ADD/UPDATE where the schema fingerprint was unchanged (thrash guard; no relist) | informational |
| `crd_discovery_noop` | **#218.** ADD/UPDATE where NEITHER the schema nor the discovery-identity fingerprint (`spec.group`/`names`/`scope`/per-version `served`,`storage`,`deprecated`,status/scale subresource) changed → no discovery memcache wipe, no SA `RESTMapper` rebuild, no schema-memo reset ran (the ~9.5min idle CRD re-list amplifier removed) | climbs ~1 per CRD per reflector re-list at steady state — that rising count IS the healthy signal the amplifier is gone, paired with a flat `discovery_invoked` |
| `stale_version_pruned_total` | **1.12.7 F2 (#219).** per-GVR state (informer, sync channel, confirmation, watch-broken, last-sync RV, dep edges) torn down because the CRD stopped serving that version — the informer is **stopped**, not merely forgotten | non-zero is **normal** on a cluster that upgrades components: every upgrade mints a new API version and retires the previous one. Read it against `watch_broken`, which before 1.12.7 climbed monotonically (measured 4 → 40 over 24 h on krateo-057, zero decreases) because retired versions were never pruned. Since #1921 the answers that depend on such a version are marked for refresh as for a deleted CRD (dirty marks with cause `crd_delete`) |
| `list_refused_checks_total` | **#807.** data-informer LIST/WATCH refusals with 404 that the CRD-lifecycle worker checked against the CRD's served set | moves while a retired version is still registered; flat once the versions are pruned and blocked |
| `list_refused_dropped_total` | **#807.** 404 refusals not queued because the worker queue was full (the reflector reports again on its next retry) | **0** |
| `list_refused_crd_unknown_total` | **#807.** refusals declined because no CRD event has described the group+plural (a built-in or aggregated kind, or no CRD informer) | informational; a 404 alone never prunes |
| `list_refused_still_served_total` | **#807.** refusals declined because the CRD still serves the version (apiserver catching up, or an unsynced informer) | informational; such an informer is never pruned |
| `refused_version_pruned_total` | **#807.** informers stopped and blocked because their LIST was refused with 404 AND the CRD no longer serves the version | non-zero means a resolver touched a retired version (e.g. a RESTAction that hard-codes it); read with `unserved_version_registrations_refused_total` |
| `unserved_version_registrations_refused_total` | **#807.** registrations refused because the version is blocked (pruned by #219 or on a refusal, and not served again since) | climbs with every resolver touch of a retired path — each one is a read that falls through to the apiserver instead of a reflector 404-looping forever |
| ~~`relist_dirtymark_postsync_total`~~, ~~`relist_postsync_timeout_total`~~, ~~`relist_bridge_{runs,enqueued,timeout,aborted}_total`~~ | **Deleted in #870 (1.12.60)** with the 1.12.5 post-sync re-fire and the 1.12.6 C2 relist bridge: a schema change no longer tears the informer down, so there is no teardown window to contain or bridge. See `snowplow_store_swap` above | — |

### Dependency tracker + DELETE eviction bridge — "is invalidation actually happening?" (1.12.5)
Defined in `internal/cache/deps_expvar.go`; counters in `deps.go` (`DepStats`) and
`deps_watch.go` (`DepWatchStats`).

Before 1.12.5 every number below was computed and then emitted **only** into the periodic
`resolved_cache.summary` INFO line, which the chart's `LOG_LEVEL=warn` discards. That is why
issue #187 — a CR deleted and recreated under the same name kept serving its pre-delete
resolved body — could not be diagnosed from the live pod: the eviction counter, the
dirty-mark counter and the DELETE queue depth all existed and none of them were readable.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_deps` | `map{stat → value}`; one gauge keyed by stat, same idiom as `snowplow_resolved_cache` | see the three rows below |

The stats that answer an invalidation question:

| stat | meaning | healthy range |
|---|---|---|
| `coordinates` | **#239.** DISTINCT dependency coordinates — the `(GVR, namespace, name)` tuples the edges point at, counted rather than derived. `records` counts EDGES; the ratio `records / coordinates` is the dirty-mark fan-out multiplier | **not a health signal, and its zero is not a health reading** — zero coordinates with zero `records` is simply an empty tracker, so read the PAIR. #239 measured fan-out at ~250 dirty-marks per object event and *derived* a coordinate count of ~364 from it; the scaling conclusion (fan-out grows **linearly with cohort count**, because coordinates are cluster-scoped while L1 entries are cohort-scoped) had no falsifier until this number existed. Coordinates flat while `records` grows with cohorts CONFIRMS it; coordinates growing with cohorts KILLS it. |
| `records`, `max_records`, `record_total` | live dep records (an L1 key ↔ object edge), the optional limit `DEPS_MAX_RECORDS` on those of stored entries, and the cumulative number recorded. **#1884:** `max_records` is **0 when no limit is set**, the default: the memory of the records counts in the store's `max_bytes` instead (`snowplow_resolved_cache{stat=register_bytes}`) | `max_records` 0. `records` a little above `register_records`: the difference belongs to builds under way, to pinned entries, and to the marks of widgets that call an outside service (`snowplow_prewarm_declined_external_marks`). Compare the difference with the number of marks: growth that neither marks, pinned entries nor running builds explain is a defect |
| `dropped_cap` | **always 0 since #1884**, kept for alerts that read it. When the store is full it evicts whole entries, with all their records | **0** |
| `dropped_no_key` | edge registrations that arrived with an empty L1 key (a caller bug; counted, never stored) | **0** |
| `remove_l1_total` | L1 keys whose dep records were removed (entry evicted or re-Put with a new edge set) | tracks evictions |
| `evict_delete_total` | L1 entries evicted by an **informer DELETE** (`OnDelete` bucket 1). Deliberately does NOT include the refresher's self-404 evictions — one counter, one meaning | moves whenever a CR with a live L1 entry is deleted. **Frozen across a known deletion = DELETE handling is not reaching the store** — the strongest single test, and it only works because this counter is not folded |
| `evict_self_gone_total` | L1 entries evicted because the refresher's re-fetch of their own object returned a confirmed **404** across the **whole** requeue budget — 404 ONLY (a non-404 drop evicts nothing since #547: the cell stays KNOWN-STALE), so this counter keeps meaning "the object is confirmed gone" even during an apiserver outage | non-zero is **normal** on a cluster that deletes CRs |
| `delete_worker_panics_total` | dependency events that panicked while they were handled: an object event, or a type's "now watched" event (#1787). Each one is exactly one LOST action (for a DELETE, one lost eviction); the next event is handled as usual | **0**. Non-zero means that some cells were not told of a change. An answer with dependencies has no TTL since #1724, so it stays old until the next event on what it read, or until the reaper's missed-mark check finds it (`missed_mark_healed_total`; after an object event that check does not judge a list dependency whose interest can be narrowed). The `deps.delete_worker.panic` WARN names the object or the type |
| `dep_event_queue_depth` | coordinates pending on the dep-event workqueue (1.12.6 C1; typed, dedup'd, unbounded — the 1.12.5 `delete_queue_depth`/`_cap`/`_full_total` surface is retired, there is no overflow case) | near 0. Persistently high = the drain is behind |
| `events_submitted_total` | coordinates enqueued by the three informer handlers | tracks cluster churn |
| `probe_exists_total` / `probe_absent_total` | actions derived from an authoritative indexer read: exists → dirty-mark, absent → evict self | track churn; `absent` moves with deletions |
| `probe_unknown_total` | probes where the indexer was **not authoritative** for the GVR (relist teardown window, unsynced informer, broken watch, unconfirmed type) → requeued with backoff | small bursts around CRD schema churn are normal |
| `probe_unknown_degraded_total` | coordinates that stayed unknown for the whole requeue budget and were degraded to a dirty-mark (the refresher then decides against the apiserver) | **0**. Non-zero means an informer is not recovering — alert on it |
| `on_object_event_degraded_no_evict_total` | **1.12.7** — the CONSEQUENCE of the row above, which that counter does not carry: a degraded verdict that reached at least one dependent entry and therefore evicted **nothing**, deferring the eviction decision to the refresher. Counted per event, and only when the match set was non-empty — a degraded verdict naming a coordinate nothing depends on cost nothing | **0**. Read it against `probe_unknown_degraded_total`: that one counts budget exhaustions, this one counts the ones that had something at stake. Non-zero means entries are being held resident on an informer's say-so that the informer could not give |
| `self_notfound_evict_total` | refresher-side count of times the drop-point eviction branch fired. Differs from `evict_self_gone_total` only when the entry had already gone by another route | non-zero is **normal**. It is the healthy replacement for the `refresher.refresh_failed` ×5 + `refresher.refresh_dropped` pair that used to leave the body resident |
| `evict_max_age_total` (under `snowplow_resolved_cache`) | **1.12.6.** entries evicted on `Get` because they were born more than `RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS` ago, however many times they were re-Put since | low and steady (≈ one per resident cell per day at the default). A burst right after a pod's first 24 h is the boot seed's cohort aging out together and is expected |
| `snowplow_refresher_suppressed_set_total` / `_suppressed_keys` / `_suppressed_skips_total` | **1.12.6 (#191).** keys marked refresh-by-traffic-only after a permanent decline of a cell no refresh can replace (#1262), the live count of such keys, and dequeues skipped because of the marker. OTLP twins: `snowplow_refresher{stat="suppressed_set"}` / `{stat="suppressed_skips"}` (counters) and the `snowplow_refresher_suppressed_keys` gauge (it drops on `Put` and eviction, so it cannot ride the cumulative counter) | `suppressed_skips_total` climbing while the stage-error WARN is **flat** is the #191 cure working; `suppressed_keys` is bounded by the store — it drops on `Put` and eviction |
| `dirty_mark_total` / `enqueue_update_total` | stale-while-revalidate marks from ADD/UPDATE and from DELETE buckets 2/3 | tracks cluster churn |
| `add_propagated` / `add_dropped_pre_sync` / `add_nil_syncch` | the ADD initial-replay gate | `add_nil_syncch` should be **0** (a registration path skipped the syncCh allocation, or an event outlived its GVR's teardown). It counts on both ADD paths: on the informer-registered handler it is detection only (the ADD is gated on `isInInitialList`, #688); on the plain-func path the ADD is also dropped |
| `add_initial_list_past_sync` / `add_live_pre_syncch` | #688: informer ADDs are gated on client-go's `isInInitialList`, not on syncCh. These count the two cases where syncCh alone would have been wrong: initial-LIST ADDs received after syncCh closed (dropped; a subset of `add_dropped_pre_sync`) and live ADDs received before syncCh closed (it closes when the type's own event is over, #1787) (propagated; a subset of `add_propagated`) | delivery timing, not a fault. The first one moves at ordinary registrations: since #1787 syncCh closes as soon as the first LIST is in the store and the type's event is over, not up to 50 ms later |
| `update_same_rv_watch_total` / `update_same_rv_store_swap_total` / `update_same_rv_changed_watch_total` / `update_same_rv_changed_store_swap_total` | #1714: an UPDATE whose old and new objects carry the same non-empty `metadata.resourceVersion` AND identical content is a relist or resync replay of an unchanged object and is dropped before submit (the first two counters, by source). The same version with DIFFERENT content (a relist under a widened CRD schema, a same-version swap) is kept and marks its dependents (the `changed` pair). A different or missing version always marks | a burst of the first pair during a control-plane resize is the flood that used to dirty-mark every dependent; the `changed` pair should stay ~0, and a non-zero value is the schema-widen relist, handled and visible |
| `reconcile_divergence_total` | **1.12.6 C3** — coordinates the sampled reconcile audit found whose own object is ABSENT from a synced indexer, that a resident entry still holds a self dep edge for, and that no event had evicted: each one is a DELETE the pipeline lost, re-derived from the indexer and handed to the dep-event worker (`internal/cache/deps_reconcile.go`). Entries the worker could NOT evict (no edge — see `reconcile_skipped_no_edge_total`) are kept out of it | **0** on a healthy cluster. A rate that does not fall back to zero between ticks means a handler, the queue or the relist bridge is dropping events — alert on it. The per-tick `cache.deps_reconcile.divergence` WARN names up to three coordinates |
| `reconcile_sampled_total` / `reconcile_probed_total` / `reconcile_ticks_total` | resident entries visited by the audit / unique self coordinates probed (the divergence denominator — cohort copies of one widget share one probe; LIST entries are visited, not probed) / ticks run. Defaults `DEPS_RECONCILE_SAMPLE=512` every `DEPS_RECONCILE_PERIOD_SECONDS=30` (`"0"` disables the ticker) | `sampled` grows by ≤ 512 per tick, `probed` by ≤ `sampled`; `ticks` grows by 2/min |
| `reconcile_skipped_no_edge_total` | ABSENT entries the audit found that hold **no self dep edge**, so the worker's ABSENT verdict cannot reach them: the worker's match set for their coordinate is empty and submitting it would evict nothing. Counted here rather than as divergence. Before 1.12.7 an eviction racing a re-Put could strip the edges (1.12.7 F6a closed that). **NOT a statement about repairability** — these entries are unreachable by the *current* repair path, which submits through the worker; a repair that deletes from the store directly reaches them, and that is what F1 is for | **0**. Non-zero is the population F1 exists to remove and should be reported |
| `reconcile_unknown_total` | coordinates the audit SKIPPED because the indexer was not authoritative for their GVR (unregistered, unsynced, watch broken, relist window). Never guessed | small; persistently large means entries are resident for GVRs that are not watched |
| `reconcile_panics_total` | audit ticks that panicked (recovered; the ticker survives) | **0** |
| `unguarded_put_total` | **#375 DETECTOR.** accepted gen-guarded L1 Puts (`PutIfGen` / `ReplaceIfGen` / `PutRAFullListIfGen`) whose resolve context carried **no dep-generation sink**, i.e. a resolve entry that went through neither `WithL1KeyContext` nor `WithDepGenSink`/`WithContentDepGenSink`, so the PUT-THEN-REMARK guard could not tell whether a dependency moved during the resolve. Each such Put is remarked once (fail-fresh: one refresh of that key), so the cell still converges, but the path is outside the guard. Also exported as its own OTLP counter `snowplow_deps_unguarded_put_total` | **0**. Any non-zero value is #375 drift (a new or changed resolve entry that does not install the sink); alert on it. The rate equals one extra refresh per drifted Put |
| `moved_remark_total` / `moved_remark_boot_total` | **#408 diagnostic.** PUT-THEN-REMARKs fired because a dependency the resolve recorded moved during it (reasons `moved` and `moved_after_put`; the nil-sink drift is `unguarded_put_total`). Each one is one refresher enqueue, rate-floored and coalesced per key. `moved_remark_boot_total` is the subset from the pre-readyz boot seed plain Put (`PutThenRemark`), the cost #408 added at boot. Under the cold-bucket GVR floor a cell is remarked when *any* object of a GVR it depends on moved during its resolve, so on a busy boot this approaches one per cell that depends on a churning GVR. Also exported as the OTLP counter `snowplow_deps_moved_remark_total{carrier=boot\|guarded}`. Each carrier is its own monotonic counter, and `moved_remark_total` = guarded + boot | tracks churn during resolves; **0** on a quiet cluster, except for what is stored before the first list of a type it reads has arrived (#1787: the type's "now watched" event counts as a move, once per registration; at a boot these are widget shells of the walk). Read `moved_remark_boot_total` across a boot to size the boot remark cost (#419) |

The audit is the safety net UNDER the event pipeline, not a replacement for it: it runs
O(sample) under the store mutex per tick (`RangeMetadataSample`, a random window of the index —
never the LRU head), probes OUTSIDE that lock (the store and watcher locks are never nested),
and evicts only through the worker's own ABSENT verdict, so `evict_delete_total` moves for its
evictions too.

**Coverage — it is a divergence DETECTOR, not a staleness bound.** Each tick visits a random
window of `DEPS_RECONCILE_SAMPLE` entries, so against a residency of N the chance one entry is
still unvisited after T ticks is ≈ (1 − sample/N)^T. At the defaults (512 every 30 s) and
N = 100K entries the expected first visit is ≈ 195 ticks ≈ **1.6 h**, and 99 % coverage needs
≈ 900 ticks ≈ **7.5 h** — longer than the 3600 s TTL. So for most entries the TTL fires first;
the audit is the backstop for entries that keep being re-Put (keep-warm cells, entries C4
suppression keeps alive) and the detector that turns a lost DELETE into
`reconcile_divergence_total > 0`. Do not expect it to catch a lost DELETE "within a tick". A
tighter bound costs `DEPS_RECONCILE_SAMPLE` (O(sample) under the store mutex per tick): at
4096 / 30 s the 99 % figure is ≈ 56 min at 100K. Go's map iteration samples a random *window*
rather than 512 independent draws, so these figures are slightly optimistic.

`GET /debug/reconcile` (JWT-gated and RBAC-authorized like its siblings) runs ONE full walk on demand and returns
the divergent set as metadata only (key hash / class / gvr / namespace / name — never a body).
It is a reconcile, not a dry run: the entries it lists are evicted by the worker right after.
The full walk is **chunked** (`RangeMetadataBatched`): the store mutex is held once for a key
snapshot and then per batch of 512 entries, each batch is probed outside the lock before the
next is collected, and wall time is capped at 60 s (`truncated: true` past it). A customer
`/call` therefore waits at most one batch, never the whole residency; the body reports
`batches`, `snapshotHoldMicros` and `maxBatchHoldMicros` (also on the
`cache.deps_reconcile.full_walk` INFO line) so the number is measured on every call. Measured
under `-race` on a 20K-entry store: see `TestIssue1126_C3_FU4` in the developer report. Still
something to call when a stranded entry is suspected, not something to poll.

All of it is mirrored to OTLP as the `snowplow_deps` observable gauge, labelled by `stat`
(`internal/metrics/metrics.go`).

### Inspecting the Phase-1 harvesters (1.12.7)
`GET /debug/harvest` answers **"does the harvester still hold this coordinate?"** — the question
the 1.12.7 acceptance step has to settle and that no surface could answer.

    GET /debug/harvest
        counts only: navEntries (harvested ENTRIES, one per pagination tuple, not per widget)
        and apiRefs (distinct RESTActions).
    GET /debug/harvest?group=&version=&resource=&namespace=&name=
        the same counts plus heldByNavHarvester / heldByApiRefHarvester for that coordinate.

`available:false` means **no harvester has been published** — prewarm is off, boot has not
reached the engine, or only one of the two harvesters exists (the surface publishes both or
neither, so a half-configured pod refuses to answer rather than reporting an absent harvester as
an empty one). It is deliberately distinct from "the harvesters are empty", which is a
healthy post-forget state; conflating them would let a misconfigured pod read as a successful
forget.

Why it exists: 1.12.7 F6b/F6c drop a confirmed-gone object from both harvesters, which is what
stops a deleted widget being re-resolved into L1 on every seed pass. Until this endpoint that
state was verifiable in tests and nowhere else.
`snowplow_phase1_harvest_forgotten_total` says a forget HAPPENED; this says what is held NOW.

**Metadata only, structurally.** Every field is an int or a bool. The harvested value is a whole
widget CR and what the seed makes of it is per-identity resolved output, so the same boundary
that keeps bodies off `/debug/apistage` applies here — and the response type has no field that
could carry one.

### Inspecting the informer store for ONE object (#237)
`GET /debug/store` answers **"is the STORE stale, or is the L1 cell stale?"** — the question
#237 spent two sessions failing to answer, because every other surface is DOWNSTREAM of the
informer store and renders the two states identically. `/debug/apistage` reports L1 entry
metadata; `/debug/reconcile` probes L1 against the informer's **own** indexer, i.e. against the
layer under suspicion, and its `probeObjectState` oracle answers `objExists` for a present object
whatever its `resourceVersion`.

    GET /debug/store?gvr=<group>/<version>/<resource>&namespace=<ns>&name=<name>
        gvr takes 2 segments for the core group (v1/configmaps) or 3 otherwise.
        namespace is omitted for a cluster-scoped object.

The answer is the store's own `resourceVersion`, `uid`, `generation` and `creationTimestamp` for
that coordinate, a `bodySHA256` of the stored bytes, the stored `representation`
(`bytesObject` / `unstructured` / `partialObjectMetadata`), the GVR's four servability conjuncts,
its `indexerCount`, `gvrLastSyncResourceVersion` and `gvrLastEventAgeSeconds`. Compare the
`resourceVersion` against `kubectl get <resource> <name> -o jsonpath='{.metadata.resourceVersion}'`
and the divergence IS the staleness — no inference.

**It does NOT read the apiserver, and that is deliberate.** Serving the comparison here would
read as the snowplow ServiceAccount, telling any holder of the /debug grant the existence and
`resourceVersion` of objects their own RBAC forbids. The operator runs that half themselves, under
their own identity.

**It does NOT gate on servability.** The four conjuncts are reported as fields and gate nothing —
a retracted or watch-broken GVR is exactly when the store needs reading, and `confirm_retracted_total`
was **10158** on the pod #237 was filed from. This is the one behaviour that separates it from
`probeObjectState`, which returns `objUnknown` in that state by design.

**Status codes.** `400` for a missing or malformed `gvr`/`name`. `200` for everything else,
including a coordinate the store does not hold (`found:false`) and a GVR with no informer
(`registered:false`) — never `404`, because `404` is what an unregistered route looks like.

**`bodySHA256` is comparable only between two snowplow reads** — never against
`kubectl get -o json | sha256sum`. The informer's `SetTransform` has already stripped
`managedFields` and the last-applied-configuration annotation, so a kubectl comparison reports a
divergence that is not one.

**Metadata only, structurally.** Every field is a string, bool or number; the response type has
no `[]byte`, map or slice, so it cannot carry an object body. Same boundary as `/debug/apistage`.

There is deliberately **no per-object "last seen"**: tracking one would be a 50K-entry map per GVR
written on the informer's processor goroutine. The per-object `resourceVersion` answers "is this
object stale"; `gvrLastEventAgeSeconds` answers "is this GVR receiving events at all", which is
what the #237 capture actually needed.

### Inspecting ONE resolved entry (1.12.5)
`GET /debug/apistage?key_hash=<hex>` returns the metadata row for a single resident entry
instead of the full walk, with two fields populated only on that path: `bodySha256` and the
opaque `bindingUID`. It is how you answer "how old is this entry, and is its body the same one
as before?" in one request — the question #187 had to infer from the client's subsequent child
fetches because no surface could answer it directly.

**`lifetimeSeconds` vs `ageSeconds` (1.12.7).** `ageSeconds` is the age of the BODY, measured
from `CreatedAt` and reset by every refresh re-Put — so a cell the refresher keeps warm reports a
small `ageSeconds` forever, however long it has been resident. `lifetimeSeconds` is the age of the
KEY, measured from `BornAt`, which a re-Put inherits and never resets. It is the value
`RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS` bounds, **and that bound is enforced ON READ** — the check
lives in `Get`, so the entry is evicted by the request that hits it. An entry that is never read
therefore sits past the bound indefinitely without breaching anything. Before this field an
operator could see that an entry was past its TTL but not whether it was past the age the bound
would enforce on its next read.

**It returns a hash, never the body, and that is a security boundary rather than a size
choice.** L1 cells are per-identity: the key folds `BindingUID`, so on krateo-057 one widget
was resident under `admin`, `system:gke-common-webhooks` and `system:kubestore-collector`.
Returning a body to whoever holds the debug JWT would be a cross-identity read of rows that
requester's own RBAC would have filtered. The hash still discriminates "re-resolved" from
"unchanged".

The lookup does NOT route through `Get`: that would enforce TTL, bump the hit counters and move
the entry to the LRU front, so inspecting an entry would change it.

### Informer freshness — "is this indexer still current?" (1.12.5)
Per-GVR on `/debug/servable` (`ServableGVRStatus`); aggregated to OTLP as
`snowplow_informer_freshness`, labelled by stat.

The four servability conjuncts say whether an informer is ALLOWED to serve. None of them says
whether what it holds is CURRENT — `hasSynced` latches true the moment the initial LIST
completes and never goes back. During #187 the central question, "does this indexer still hold
the object the apiserver says is deleted?", had no field on any surface.

| field (per GVR) | meaning | healthy range |
|---|---|---|
| `indexerCount` | objects the informer's store holds right now | compare against `kubectl get <resource> -A`; a divergence **is** the staleness, no inference needed |
| `lastSyncResourceVersion` | RV the most recent discovery refresh observed. Tracked internally since 0.30.x to clear `watchBroken` on a successful relist; never published until 1.12.5 | advances across relists |
| `lastEventAgeSeconds` | seconds since the bridge last delivered ANY event for this GVR; **-1 means never** | a GVR whose objects churn but whose age keeps climbing has a dead watch `watchBroken` did not catch |

The OTLP mirror is **aggregate, not per-GVR** — a production cluster carries ~169 registered
informers, so three per-GVR gauges would add ~500 series per collection interval, the same
cardinality class 1.12.4 had to cap. Stats: `indexer_objects`, `gvrs_never_event`,
`max_event_age_seconds`, `gvrs_stale_over_hour`. The dashboard says *something* is stale; the
JWT-gated, RBAC-authorized `/debug/servable` route says which.

### Upstream controller health — "is snowplow broken, or is an upstream controller crash-looping?"
Defined in `internal/cache/controller_health_expvar.go` / `controller_health.go`.

| expvar | meaning | healthy range |
|---|---|---|
| `snowplow_upstream_controller_health` | `map["<ns>/<name>"→{Healthy, Reason, PodRestartCount, EndpointReadyCount, …}]` for auto-discovered controllers | every entry `Healthy=1`, `Reason=""`. `Reason` enum: `pod-restart-within-window`, `endpoints-zero-ready`, `both`, `unwired` |
| `snowplow_upstream_webhook_failurepolicy` | `map["<webhookName>"→{Policy:"Fail"/"Ignore", Configuration, Type}]` | a `Fail`-policy webhook on a crash-looping controller explains apiserver pressure / write hangs |

---

## POST-ROLL CHECKLIST (ClickStack)

Run after every snowplow roll. It needs no user credential: everything below is
on OTLP in ClickHouse (ClickStack default schema: `otel_metrics_sum` for
counters, `otel_metrics_gauge` for gauges). The only parameter is `{since}`, the
roll time (for example `toDateTime64('2026-10-04 09:00:00', 9)`). Which pods and
which `service.version` to read is DERIVED, never typed: every query starts
from the `roster` CTE, the pods whose first `snowplow_build_info` row is at or
after `{since}`, each with the `service.version` and build commit it reports
(#462). A typed version can silently select the wrong row set: before #462 one
pod exported two `service.version` values (the SDK's 40-character commit, and
the chart release on the rows the collector's kubeletstats and filelog
receivers produce for the pod), and typing the release selected rows without
`snowplow_build_info`, so step 0 returned nothing and read as a pass. Since
#462 both carry the release, and the commit is `vcs.ref.head.revision` and
`snowplow_build_info{version}`.

> **Rollout note (1.12.36, #462).** From 1.12.36 on, `service.version` on
> snowplow's own OTLP rows (metrics, traces, logs) is the **release** (the pod's
> `app.kubernetes.io/version`, e.g. `1.12.36`), no longer the git commit. A
> saved query, alert or dashboard that filters `service.version` on a commit
> SHA matches nothing for 1.12.36+ pods. Filter on the resource attribute
> `vcs.ref.head.revision`, or on the `snowplow_build_info{version}` metric
> attribute, instead. Both carry the full 40-character commit.

Counters are cumulative per pod, so a window delta is `max(Value) - min(Value)`
per pod-and-attribute series (a restarted pod is a new `k8s.pod.name`, so a
reset never produces a negative delta). The delta omits what a pod counted
before its first export (one export interval); for a pod that started after
`{since}`, `max(Value)` alone is its lifetime total.

**0. The series exist on the rolled pods, in the right table.** Every check
below passes vacuously when its series is missing, and a counter exported as a
gauge (or the reverse) lands in the other table, where checks 2-5 would match
nothing. So run this first. **Pass = zero rows.** Each row names a rolled pod
(the roster is `snowplow_build_info`, which is always exported) that is missing
one of the 16 (table, metric) pairs, or that has fewer than the full 4×3 drift,
3 repick or 5 re-mint class series, or fewer than the 5 #378 P1 store stats. `missing` lists what is absent. Step 0 is the single
presence gate for every later step, including the three #368 counters step 6
reads.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  ),
  ['sum:snowplow_l1_identity_class_drift_declined_total',
   'sum:snowplow_l1_representative_repick_total',
   'sum:snowplow_binding_set_memo_hits',
   'sum:snowplow_binding_set_memo_misses',
   'sum:snowplow_binding_set_memo_refused',
   'sum:snowplow_deps_unguarded_put_total',
   'sum:snowplow_v7_shadow_wildcard_digest_collision_total',
   'sum:snowplow_v7_shadow_wildcard_digest_observed_total',
   'sum:snowplow_v7_shadow_wildcard_digest_evicted_total',
   'sum:snowplow_resolved_cache_remint_total',
   'gauge:snowplow_resolved_cache',
   'gauge:snowplow_learned_classes_registered',
   'gauge:snowplow_learned_classes_seeded',
   'gauge:snowplow_learned_classes_from_secrets',
   'gauge:snowplow_learned_classes_secrets_unparseable',
   'gauge:snowplow_learned_classes_secrets_stripped',
   'gauge:snowplow_learned_clientconfig_secrets'] AS expected
SELECT r.pod,
       arrayFilter(x -> NOT has(s.present, x), expected) AS missing,
       s.drift_series, s.repick_series, s.remint_series, s.p1_stats
FROM roster AS r
LEFT JOIN (
  SELECT pod,
         groupUniqArray(concat(tbl, ':', MetricName)) AS present,
         uniqExactIf(toString(Attributes), MetricName = 'snowplow_l1_identity_class_drift_declined_total') AS drift_series,
         uniqExactIf(toString(Attributes), MetricName = 'snowplow_l1_representative_repick_total') AS repick_series,
         -- #378 P1: the 5-class re-mint counter and the five store stats.
         uniqExactIf(toString(Attributes), MetricName = 'snowplow_resolved_cache_remint_total') AS remint_series,
         uniqExactIf(Attributes['stat'], MetricName = 'snowplow_resolved_cache' AND Attributes['stat'] IN
           ('evict_max_age_warm_customer_total', 'evict_max_age_warm_internal_total',
            'evict_ttl_warm_customer_total', 'oldest_warm_born_age_seconds', 'remint_total',
            'remint_refused_cold_total')) AS p1_stats
  FROM (
    SELECT 'sum' AS tbl, ResourceAttributes['k8s.pod.name'] AS pod, MetricName, Attributes
    FROM otel_metrics_sum
    WHERE ServiceName = 'snowplow'
      AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
      AND TimeUnix >= {since}
    UNION ALL
    SELECT 'gauge' AS tbl, ResourceAttributes['k8s.pod.name'] AS pod, MetricName, Attributes
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
      AND TimeUnix >= {since}
  )
  WHERE has(expected, concat(tbl, ':', MetricName))
  GROUP BY pod
) AS s ON s.pod = r.pod
WHERE length(arrayFilter(x -> NOT has(s.present, x), expected)) > 0
   OR s.drift_series < 12
   OR s.repick_series < 3
   OR s.remint_series < 5
   OR s.p1_stats < 5
UNION ALL
-- An empty roster is a FAILURE row, never a silent pass: no pod has exported
-- snowplow_build_info since {since} (nothing rolled, wrong {since}, or
-- metrics export off).
SELECT concat('NO ROLLED POD since ', toString({since})) AS pod, expected AS missing,
       toUInt64(0) AS drift_series, toUInt64(0) AS repick_series,
       toUInt64(0) AS remint_series, toUInt64(0) AS p1_stats
WHERE (SELECT count() FROM roster) = 0
```

`SELECT pod, version, build FROM roster` (the CTE alone) shows which pods the
checklist is reading, the `service.version` each reports and its commit.

**1. Learned classes seeded ≈ 0 on group-only clusters.** On a cluster whose
RBAC is bound to groups only, no learned class has a distinct target, so
`seeded` stays ≈ 0 while `registered` tracks logins. A sizable `seeded` there
means distinct-target detection regressed. On a cluster with per-user bindings,
`seeded` > 0 is expected.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT ResourceAttributes['k8s.pod.name'] AS pod, MetricName,
       argMax(Value, TimeUnix) AS latest
FROM otel_metrics_gauge
WHERE ServiceName = 'snowplow'
  AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
  AND TimeUnix >= {since}
  AND MetricName IN ('snowplow_learned_classes_registered', 'snowplow_learned_classes_seeded',
                     'snowplow_learned_classes_unseeded_capacity', 'snowplow_learned_classes_nav_only')
GROUP BY pod, MetricName
ORDER BY pod, MetricName
```

**2. The clientconfig alarm.** `from_secrets == 0` while
`clientconfig_secrets - stripped > 0` means authn's certificate format moved and
no class is learned from Secrets. `stripped` (#1801) counts the Secrets authn
stripped of an expired credential: they hold no certificate by design, so they
are left out of the denominator. Expect **zero rows**.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT pod, from_secrets, clientconfig_secrets, unparseable, stripped
FROM (
  SELECT ResourceAttributes['k8s.pod.name'] AS pod,
         argMaxIf(Value, TimeUnix, MetricName = 'snowplow_learned_classes_from_secrets') AS from_secrets,
         argMaxIf(Value, TimeUnix, MetricName = 'snowplow_learned_clientconfig_secrets') AS clientconfig_secrets,
         argMaxIf(Value, TimeUnix, MetricName = 'snowplow_learned_classes_secrets_unparseable') AS unparseable,
         argMaxIf(Value, TimeUnix, MetricName = 'snowplow_learned_classes_secrets_stripped') AS stripped
  FROM otel_metrics_gauge
  WHERE ServiceName = 'snowplow'
    AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
    AND TimeUnix >= {since}
    AND MetricName IN ('snowplow_learned_classes_from_secrets', 'snowplow_learned_clientconfig_secrets',
                       'snowplow_learned_classes_secrets_unparseable', 'snowplow_learned_classes_secrets_stripped')
  GROUP BY pod
)
-- #1801: a Secret authn stripped of its expired credential holds no
-- certificate by design; only the others can show a format move.
WHERE from_secrets = 0 AND clientconfig_secrets - stripped > 0
```

**3. `unguarded_put == 0`.** A non-zero value is #375 drift (a resolve entry
that does not install the dep-generation sink). Expect **zero rows**.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT ResourceAttributes['k8s.pod.name'] AS pod, argMax(Value, TimeUnix) AS unguarded_put
FROM otel_metrics_sum
WHERE ServiceName = 'snowplow'
  AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
  AND TimeUnix >= {since}
  AND MetricName = 'snowplow_deps_unguarded_put_total'
GROUP BY pod
HAVING unguarded_put > 0
```

**4. Drift-decline rate.** Declines per minute by site and reason. Expect a low
rate that follows RBAC churn, and `reason = 'no_identity'` at 0. A rate that
climbs without RBAC churn means keys and identities disagree outside a
grant/revoke race.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT site, reason,
       sum(delta) AS declines,
       round(sum(delta) / greatest(dateDiff('minute', {since}, now()), 1), 3) AS per_minute
FROM (
  SELECT ResourceAttributes['k8s.pod.name'] AS pod,
         Attributes['site'] AS site, Attributes['reason'] AS reason,
         max(Value) - min(Value) AS delta
  FROM otel_metrics_sum
  WHERE ServiceName = 'snowplow'
    AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
    AND TimeUnix >= {since}
    AND MetricName = 'snowplow_l1_identity_class_drift_declined_total'
  GROUP BY pod, site, reason
)
GROUP BY site, reason
ORDER BY declines DESC
```

**5. Binding-set memo hit ratio.** Every RBAC snapshot publish swaps the memo
shard, so the ratio reads how often `/call` pays the cold digest build. Expect
it high once warm, and `refused` at 0.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT pod,
       hits, misses, refused,
       round(hits / greatest(hits + misses, 1), 4) AS hit_ratio
FROM (
  SELECT ResourceAttributes['k8s.pod.name'] AS pod,
         maxIf(Value, MetricName = 'snowplow_binding_set_memo_hits')
           - minIf(Value, MetricName = 'snowplow_binding_set_memo_hits') AS hits,
         maxIf(Value, MetricName = 'snowplow_binding_set_memo_misses')
           - minIf(Value, MetricName = 'snowplow_binding_set_memo_misses') AS misses,
         maxIf(Value, MetricName = 'snowplow_binding_set_memo_refused')
           - minIf(Value, MetricName = 'snowplow_binding_set_memo_refused') AS refused
  FROM otel_metrics_sum
  WHERE ServiceName = 'snowplow'
    AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
    AND TimeUnix >= {since}
    AND MetricName IN ('snowplow_binding_set_memo_hits', 'snowplow_binding_set_memo_misses',
                       'snowplow_binding_set_memo_refused')
  GROUP BY pod
)
ORDER BY pod
```

**6. #368 certification.** The ClassWildcard projection is certified on a pod
iff `collision == 0 AND observed > 0 AND evicted == 0`. The counters are per
process, so read each pod's lifetime value (`max(Value)`). Once the enumerate
projection ungates, expect `verdict = 'certified'` on every pod. Until then
`observed = 0` on every pod and the verdict reads `not_exercised`. That is
expected, not a pass. `COLLISION` is a share leak (alert); `void_evicted`
voids the window (raise the probe caps and re-measure). Their presence is
checked by step 0; if step 6 returns no rows at all, step 0 has already failed.

```sql
WITH
  roster AS (
    -- The rolled pods: every pod whose FIRST snowplow_build_info row is at or
    -- after {since}, with the service.version and build commit it reports.
    -- Derived, never typed (#462).
    SELECT ResourceAttributes['k8s.pod.name'] AS pod,
           argMax(ResourceAttributes['service.version'], TimeUnix) AS version,
           argMax(Attributes['version'], TimeUnix) AS build
    FROM otel_metrics_gauge
    WHERE ServiceName = 'snowplow'
      AND MetricName = 'snowplow_build_info'
      AND TimeUnix >= {since} - INTERVAL 1 HOUR
    GROUP BY pod
    HAVING min(TimeUnix) >= {since}
  )
SELECT pod, collision, observed, evicted,
       multiIf(collision > 0, 'COLLISION',
               evicted > 0, 'void_evicted',
               observed = 0, 'not_exercised',
               'certified') AS verdict
FROM (
  SELECT ResourceAttributes['k8s.pod.name'] AS pod,
         maxIf(Value, MetricName = 'snowplow_v7_shadow_wildcard_digest_collision_total') AS collision,
         maxIf(Value, MetricName = 'snowplow_v7_shadow_wildcard_digest_observed_total') AS observed,
         maxIf(Value, MetricName = 'snowplow_v7_shadow_wildcard_digest_evicted_total') AS evicted,
         uniqExactIf(MetricName, MetricName LIKE 'snowplow_v7_shadow_wildcard_digest_%') AS present
  FROM otel_metrics_sum
  WHERE ServiceName = 'snowplow'
    AND (ResourceAttributes['k8s.pod.name'], ResourceAttributes['service.version']) IN (SELECT pod, version FROM roster)
    AND TimeUnix >= {since}
    AND MetricName LIKE 'snowplow_v7_shadow_wildcard_digest_%'
  GROUP BY pod
)
WHERE present = 3
ORDER BY pod
```

---

## Delivery-failure matrix (1.12.6 C8)

One row per way a change to a Kubernetes object can fail to reach the browser, along the whole
path **informer → dep-event worker → refresher → L1 store → `/refreshes` broadcaster → agent
gateway → SPA**. Each row names the counter that DETECTS the loss and the arm (test name) that
PINS the fix. A row with no counter or no arm is **OPEN**, never omitted — the table exists to
show where the pipeline is still blind, not to list what works.
`TestC8_DeliveryFailureMatrix_EveryRowNamesLiveCountersAndArms` parses this table and fails the
build when a named counter is not published or a named arm does not exist, so the matrix cannot
rot. Detector names are `<expvar>.<stat>` for map families or a bare expvar key.

<!-- c8-matrix:begin -->
| # | hop | loss mode | detector | arm | status |
|---|---|---|---|---|---|
| I1 | informer → worker | the DELETE handler's worker dies on a panic; every later eviction is lost (the 1.12.5 #187 H1 defect) | `snowplow_deps.delete_worker_panics_total` (each = one lost eviction), `snowplow_deps.evict_delete_total` frozen across a known deletion | `TestIssue187_A4_DeleteWorkerSurvivesAPanic`, `TestIssue187_A4b_DeleteWorkerSurvivesAConcurrentPanicStorm` | PINNED — the worker is supervised; a panic costs one event, counted |
| I2 | informer → worker | a store rebuild (a repair, or a CRD schema change) builds the replacement BESIDE the live informer and swaps it in (#870); every key whose bytes changed — a missed update, a missed delete, the tail client-go drops when the old copy stops — must reach the handlers | `snowplow_store_swap.store_swap_deliveries_total` (the swap deliveries the dep handler acted on), `snowplow_store_swap.store_swap_m_keys_total` (Σ\|M\|) | `TestStoreSwap_K3_RepairIsReal`, `TestStoreSwap_K4_DroppedTailIsInM`, `TestIssue1126_E1_RedProbe_MissedDeleteSurvivesRelistWithoutTheBridge`, `TestIssue187_B5_RelistTeardownWindowStrandsSelfEntry` | PINNED — #870 removed the teardown window; M is defined from what each consumer last acted on, so a missed delete and the dropped tail are in it |
| I3 | informer → worker | the CRD lifecycle queue overflows and drops a DELETE (an informer is never torn down; dependents stay resident until TTL) | `snowplow_crd_discovery.events_dropped`, `snowplow_crd_discovery.events_parked` | `TestCRDLifecycleQueue_OverflowParksAndNeverDrops`, `TestCRDLifecycleQueue_ParkGivesUpOnShutdown` | PINNED — park-and-drain; a drop is a last resort after 30 s and counted |
| W1 | worker | the indexer is not authoritative (unsynced, watch broken, relist window) and the coordinate stays UNKNOWN past the requeue budget | `snowplow_deps.probe_unknown_total`, `snowplow_deps.probe_unknown_degraded_total` | `TestIssue1126_C2_UnknownDegradesToDirtyMarkAfterTheBudget`, `TestIssue1126_E2_TeardownWindowEvictsNothing` | PINNED — degrades to a dirty-mark; the refresher decides against the apiserver |
| W2 | worker | the entry holds no dep edge, so the worker's ABSENT verdict cannot reach it; the body is served until TTL / max age. Known cause: (pre-1.12.7) edges stripped by an eviction racing a re-Put | `snowplow_deps.reconcile_skipped_no_edge_total` | `TestIssue1126_C3_FU2_NoEdgeEntryIsCountedApartAndNeverPinsDivergence`, `TestIssue216_F6a_ConcurrentRewriteKeepsItsEdges` | OPEN — detected, and not reachable by the CURRENT repair path, which submits through the worker and would evict nothing. NOT inherently unrepairable: 1.12.7 F6a stops new ones being created, and a repair that deletes from the store directly reaches the rest (F1) |
| W4 | worker | divergence is DETECTED but nothing is repaired: `reconcile_divergence_total` climbs while the entries stay resident, because every diverged entry is skipped before the submit (no edge) or its submit evicts nothing | `snowplow_deps.reconcile_divergence_total` climbing with `snowplow_deps.reconcile_skipped_no_edge_total` non-zero and `snowplow_deps.evict_delete_total` flat across the same window | `TestIssue1126_C3_FU2_NoEdgeEntryIsCountedApartAndNeverPinsDivergence` | OPEN — this is the combination that made #216 cost a day: detection and repair are counted separately and nothing named the gap between them. The direct-delete repair and its own repaired / repair_failed counters ship with F1; until then read the three counters together |
| W3 | worker | any lost DELETE not covered above (unknown cause) leaves a stranded entry | `snowplow_deps.reconcile_divergence_total` (detector; ≈1.6 h to first visit, ≈7.5 h to 99 % at 512/30 s — NOT a staleness bound) | `TestIssue1126_D2_ReconcileTickerEvictsAStrandedEntry`, `TestIssue1126_D2c_ReconcileOnceCountsExactlyAndSkipsUnknown` | PINNED as a detector; the TTL (3600 s) remains the bound |
| R1 | refresher | the re-fetch of the entry's own object returns a confirmed 404 | `snowplow_deps.evict_self_gone_total`, `snowplow_deps.self_notfound_evict_total` | `TestIssue187_B3b_SelfGoneEvictsAtTheDropPoint`, `TestIssue187_B2E2E_RefresherSelfNotFoundEvictsThroughTheRealLoop` | PINNED — evicted at the drop point after the full budget |
| R2 | refresher | a deterministic non-404 failure (403 / 500 / timeout / parse / not-servable) used to drop the key and keep the body as if fresh (1.12.6 C4 then evicted it behind a breaker, or — over budget, 80 % of the live drops — kept it as if fresh: #547) | `snowplow_resolved_cache.known_stale_served_dropped_total`, `snowplow_resolved_cache.known_stale_served_not_servable_total`, `snowplow_resolved_cache.known_stale_resident` | `TestIssue547_F1_DropLeavesCellKnownStaleAndTheNextReadHeals`, `TestIssue1126_C4_F4_DeterministicNon404StaysResidentAtTheDropPoint`, `TestRefreshTerminal_F5a_DeterministicFailuresLeaveEntriesKnownStale`, `TestIssue1126_C4_F7_ApistageNotServableStaysResidentAtTheDropPoint` | PINNED (#547) — resident and KNOWN-STALE: served and counted, revalidated on the next read under the requester, re-enqueued by the next change; never evicted |
| R3 | refresher | a mass failure (apiserver outage): every refresh fails and the cells are served stale on purpose | `snowplow_resolved_cache.known_stale_served_total` (the alert: it counts every stale serve; its OTLP twin is the reason-labelled snowplow_resolved_cache_known_stale_served_total) | `TestRefreshTerminal_F5b_MassFailureStaysResidentServedAndKnownStale` | PINNED by design — availability over freshness, no eviction storm; each read revalidates under the requester once the outage clears |
| R4 | refresher | an inner stage keeps declining under the background identity (#191; the #574 refresher-only 403s, #547) | `snowplow_resolved_cache.known_stale_served_declined_total`, `snowplow_resolved_cache.known_stale_revalidation_fresh_total`, `snowplow_resolved_cache.known_stale_revalidation_failed_total` | `TestIssue547_F2_StageErrorDeclinesPastKLeaveCellKnownStaleAndTheNextReadHeals`, `TestIssue547_F5_RevalidationFailureKeepsServingCountedAndRetriesOnRead`, `TestIssue1126_C4_F6_StageErrorDeclinesNeverSuppress`, `TestIssue1126_C4_F6n_EmptyFullDeclinesNeverSuppress` | PINNED (#547) — KNOWN-STALE, revalidated on demand under the requester (the read known to work); one WARN per stale generation |
| R5 | refresher | a poison key is dropped after the requeue cap | `snowplow_refresher_dropped_total` | `TestRefresher_PoisonPillDroppedAfterCap` | PINNED — since C4 a drop is terminal (R1/R2), never "forget the key, keep the body" |
| S1 | store | keep-warm re-Puts let an entry outlive its object forever | `snowplow_resolved_cache.evict_max_age_total` | `TestMaxEntryAge_G1_RePutsDoNotExtendTheLifetime`, `TestMaxEntryAge_G1c_BornAtInheritedAndCountedSeparately` | PINNED — 24 h bound (`RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS`) |
| S2 | store | an in-flight cold Put lands after the DELETE and resurrects the pre-delete body | — | `TestIssue187_A5_InFlightColdDispatchCannotResurrectPreDeleteBody` | OPEN detector — pinned by the arm for the cold-dispatch shape; the general race needs a generation counter (#189) and has no counter |
| B1 | broadcaster | a DELETE-semantics eviction published nothing, so the browser never learned (1.12.5 and earlier) | `snowplow_refresh_broadcaster.evict_published` | `TestRefreshes_S1_DeleteEvictionWritesRefreshFrame`, `TestRefreshes_S1b_SelfGoneEvictionWritesRefreshFrame`, `TestRefreshEviction_S1d_TTLToldOnceLRUSpared`, `TestTooOld_AChangeThatFindsTheCellTooOldIsStillTold` | PINNED — 1.12.6 C10; a watched cell that the store removes itself (for memory, #1887, or for its age) is told too, because its dependency records go with it; a non-404 drop point evicts nothing and stays silent |
| B2 | broadcaster | a bulk delete would fan out an unbounded cold-refetch burst; excess frames are deferred by the per-subscriber bucket | `snowplow_refresh_broadcaster.evict_deferred` | `TestRefreshes_S9_BurstIsPacedAndComplete`, `TestRefreshes_S9b_PendingNeverExceedsArmed`, `TestRefreshEviction_Pace_DeferredNeverDroppedDedup` | PINNED — deferred, never dropped; pending ≤ armed |
| B3 | broadcaster | a slow consumer's sink fills and a signal is dropped — the key's LAST change never reaches the tab (#484; the SPA does not poll) | `snowplow_refresh_broadcaster.deferred`, `snowplow_refresh_broadcaster.pending_coalesced`, `snowplow_refresh_broadcaster.pending_overflow_resync`, `snowplow_refresh_broadcaster.max_sink_depth` | `TestRefresh484_FDrop_FullSinkChangeReachesClient`, `TestRefreshes484_FDrop_Wire`, `TestRefreshes484_StallForcesResyncAndReconnectRepairs`, `TestRefreshBroadcaster_SlowConsumerNeverStalls`, `TestRefreshBroadcaster_DroppedTerminalSignalDegrades` | PINNED (#484) — a full sink defers into a per-subscriber pending set, never drops; a wedged consumer is force-resynced (stream ends, SPA re-validates); the refresher never stalls |
| B3b | broadcaster | a second commit inside the 250 ms coalesce window is suppressed and was the key's last change (#484) | `snowplow_refresh_broadcaster.coalesced`, `snowplow_refresh_broadcaster.trailing_emitted` | `TestRefresh484_FCoalesce_TrailingChangeReachesClient`, `TestRefreshes484_FCoalesce_Wire` | PINNED (#484) — trailing-edge coalescing emits exactly one trailing signal per window that suppressed one |
| B4 | broadcaster | key-space mismatch on a long stream (identity drift, SPA key-derivation change): frames are published but never match an armed key (L7/L8) | rule: `snowplow_refresh_broadcaster.delivered` == 0 while `snowplow_refresh_broadcaster.subscribers` > 0 and `snowplow_refresh_broadcaster.published` > 0 | — | OPEN — the rule is the only detector; no arm drives a real drift |
| B5 | broadcaster | hub reset / pod restart ends every stream; frames published before the client reconnects are gone (no replay, by design) | `snowplow_refresh_broadcaster.streams_closed_total`, `snowplow_refresh_broadcaster.stream_seconds_total` | `TestRefreshes_S5_HubResetOldStreamIdleNewStreamDelivers`, `TestRefreshes_S5_ReconnectArmsAfreshAndDelivers` | OPEN on the client half — the server re-arms afresh (pinned); recovery is the SPA's re-validation (frontend#256, howto §9) |
| G1 | gateway | a proxy-side cut, buffer or timeout silently ends or stalls every stream (`traffic.timeouts.request`, `traffic.buffer`, `traffic.retry`, `rateLimit` on the route) | — (indirect only: the mean stream lifetime `snowplow_refresh_broadcaster.stream_seconds_total` ÷ `snowplow_refresh_broadcaster.streams_closed_total` collapsing) | — | OPEN — no snowplow-side counter can see the hop; S8 measured the route clean today; a configuration hazard with a never-add table in the howto §11 and the chart review checklist |
| C1 | SPA | reconnect gap: a frame published while the tab was disconnected is gone (L4) | — | — | OPEN — the client owns recovery: re-validate on transport loss through the single bounded queue (frontend#256, howto §9) |
| C2 | SPA | the 5 s per-widget throttle discards a second frame inside the window instead of deferring it (L5) | — | — | OPEN — frontend#256 (trailing catch-up) |
| C3 | SPA | a 401 on `/refreshes` is retried forever at the backoff ceiling instead of re-authenticating (S13; 553 gateway rejections in one window) | — (gateway-side JwtAuth rejection logs only) | — | OPEN — frontend#256 (session resume) |
| C4 | SPA | the page shortens the subscription to the size it takes for the limit; tail widgets never arm and miss every frame | — (snowplow never shortens a set: it answers 413, and says its limits in two headers) | — | OPEN — frontend#256 makes the truncation loud; design rev 4.1 A2.5 (coarse subscribe / precise publish) removes the cap |
<!-- c8-matrix:end -->

Rows marked OPEN on the SPA side are tracked in `krateo-platformops/frontend#256`; the
integration contract they implement is `docs/howto-frontend-live-refresh-sse.md` §9–§11.

## Key `slog` events

JSON structured logs on stdout. Message strings are stable, dotted, and greppable.

### `work_origin` on every line (#1260)

Every record carries a top-level `work_origin`: which driver produced the work. The log decorator (`internal/tracing/log_handler.go`) adds it the way it adds `trace_id`, from the record's context, so a resolve-path WARN or ERROR ("api call response failure", "verb is not a read verb", "unable to resolve api endpoint reference", ...) says whether a customer request, the refresher, the cohort seed, a prewarm or a D2 stale replace was behind it. No call site names it.

| `work_origin` | Driver (where it is stamped) |
|---|---|
| `customer` | a `/call` request (`api.WithCustomerResolve`, set by the RESTAction and widget dispatchers) |
| `refresher` | the refresher's re-resolve (`refresherResolveCtx`) |
| `cohort-seed` | the per-identity cohort seed (`withCohortSeedContext`) |
| `prewarm-engine-boot` | the prewarm engine's boot-scope re-drive (`engineBootRewalkCtx`) |
| `prewarm-reseed` | the prewarm engine's reseed pass (`reseedTargets`, #1708): the RBAC-shift and learned-identity reseeds; `prewarm.engine.reseed.target_error` carries it |
| `prewarm-path` | the content prewarm and the discovery walk (`cache.WithPrewarmPath`) |
| `d2-stale-replace` | a D2 debt's refill or a stale dependent's replace (`apistage_stale_debt.go`) |
| `background` | a background marker with no named driver (a hole: the census keeps it empty in production) |
| `unknown` | no marker. Startup lines, plumbing's own lines and any path that forgot its marker read this; it is never guessed. |

The value is derived from the markers the drivers already stamp (package `internal/workorigin`; `cache.WithBackgroundResolveOrigin`, `cache.WithPrewarmPath` and `api.WithCustomerResolve` set it). Precedence, the same as the resolve span's `source`: D2 over a named background driver (the named drivers, `prewarm-reseed` among them, share one rank: the innermost stamp wins) over the prewarm-path marker over a bare background marker over the customer marker, whatever the stamping order; between two named drivers the innermost wins (the seed inside the boot re-drive reads `cohort-seed`). `snowplow.restaction.source` is this value folded to its coarser set (`cohort-seed`, `prewarm-engine-boot`, `prewarm-reseed`, `prewarm-path` read `prewarm`; `d2-stale-replace` reads `background`). The set is closed and carries no identity. `sa_regate_origin` on the SA re-gate line is the same classification (`cache.RefDenialOrigin`) and now agrees with `work_origin` by test.

Split a failure line by driver from `otel_logs` (once the collector parses the JSON body):

```sql
SELECT JSONExtractString(Body, 'work_origin') AS origin, count() AS n
FROM otel_logs
WHERE JSONExtractString(Body, 'msg') = 'api call response failure'
  AND Timestamp > now() - INTERVAL 20 MINUTE
GROUP BY origin ORDER BY n DESC
```

**Demand revalidation reads `customer`.** A demand revalidation (`demand_revalidate.go`) re-enters `ServeHTTP` with the request's context, which carries the customer marker, so the lines it logs say `customer` although the work is detached from the request. It is the customer's own serve being revalidated; a refresher resolve it runs underneath outranks the marker only where that resolve stamps its own origin.

**Lines with no context read `unknown`, by design.** Informers, watchers, startup, shutdown and plumbing's own lines are emitted without a request or driver context, so no marker exists to read. They are not a gap in the stamping and are not guessed; filter them out with `work_origin != 'unknown'` when counting driver-attributed lines.

A record gains the field for every logger, including a derived one (`log.With`, `log.WithGroup`): it stays top level.

**No line carries a user name or groups, in clear or as a label** (#1192). The audit record is
the one place that stores identity: to find who hit an error, join the line's trace id to the
audit record. `internal/redact`'s guard fails on an identity attribute, and the log handler
takes the identity out of the forms the apiserver and authn write in the text of an error.
The routes this doesn't cover are listed in #1223; what the Kubernetes client libraries write is
in *What client-go logs*. A service account's name
isn't identity here and stays in error text, and `key_hash` stays on lines (Diego's ruling on
#1199).

The operator-notable events:

| Event (message) | Level | Site | What it tells an operator |
|---|---|---|---|
| `readyz.state` | Info, **Warn** when only RBAC is missing | `internal/handlers/readyz.go` | one line per change of what `/readyz` waits for, and one when the pod is ready: `status`, `reason` (`phase1_not_started` / `roots_walk` / `informer_sync` / `content_prewarm` / `boot_seed_in_progress` / `readiness_released` / `phase1_aborted_no_sa_endpoint`, or once Phase 1 is done `rbac_snapshot_incomplete` / `rbac_initial_publish_pending`), `unsynced_rbac_informers`, `rbac_rebuild_panics`, `elapsed_s` since process start. With `LOG_LEVEL=warn` read the stage in `snowplow_phase1_readiness_exit` |
| `phase1.warmup.completed` | Info | `dispatchers/phase1_walk.go` | the prewarm walk finished — the boundary `/readyz` and `snowplow_prewarm_complete` track |
| `phase1.warmup.roots_list_failed` | Warn | `dispatchers/phase1_walk.go` | the frontend config-vars ConfigMap was absent at boot; the config-vars informer will re-drive a boot re-walk when it lands (self-heal, no restart) |
| `prewarm.phase1.readiness_exit` | Info (`latch` / `none-configured` / `seed_returned`), **Warn** (`deadline` / `boot_error` / `seed_panic` / `boot_aborted`) | `dispatchers/phase1_readiness_exit.go` | **#397.** ONE line per process at the readiness flip: `outcome`, `deadline_cause` (`phase1_timeout` / `pip_global_timeout` = budget exhausted; `canceled` = the ctx was cancelled, e.g. a SIGTERM mid-boot, which also sets `snowplow_phase1_deadline_released_total` to 1 and is NOT a slow boot), `abort_cause` (**#401**, set only for `outcome=boot_aborted`: `no_sa_endpoint` = the SA endpoint could not be built, an empty token file or missing ca.crt; `no_dyn_client` = the roots-read dynamic client could not be built), `latch_fired`, `elapsed_ms` (Phase1Warmup start to flip), `since_process_start_ms`, `nav_latch_armed`, `nav_boot_passes`, `nav_units_total` / `nav_units_seeded` / `nav_units_remaining`, `cohorts`, the bounded failure-class counts `nav_units_expected_deny` / `nav_units_operational_failure` / `nav_units_aborted`, `nav_units_external` (**#594**: how many of `nav_units_total` are external-backed — their apiRef RESTAction declares an `endpointRef`. Those units are seeded LAST, so this is what makes a cut READABLE: `nav_units_aborted <= nav_units_external` means the deadline fell only on cells that have no dep edges and can never publish; `nav_units_aborted > nav_units_external` means it reached the internal population and the budget is genuinely short), and per-step `walk_ms` / `sync_wait_ms` / `content_prewarm_ms` / `seed_ms` (`-1` = step not run). Counts and code-defined enums only, never an identity or widget name. Visible at `LOG_LEVEL=warn` whenever readiness was NOT latch-released; pairs with `snowplow_phase1_deadline_released_total`. **#407**: the same record (including `abort_cause`) is always readable at `LOG_LEVEL=warn` as the expvar map `snowplow_phase1_readiness_exit` |
| `readyz.backstop.fired` | Error | `dispatchers/readiness_backstop_metrics.go` | readiness flipped **Ready-degraded** via a backstop arm; ONE line per release (#402) with `reason` = `phase1_timeout` / `pip_global_timeout` / `canceled` / `boot_error` / `seed_panic` / `no_sa_endpoint` / `no_dyn_client` (#401) (`seed_incomplete` retired); pairs with `snowplow_readyz_backstop_fired` — alert |
| `phase1.seed.sync_incomplete` / `phase1.seed.panic` | Warn / Error | `dispatchers/phase1_walk.go` | the synchronous boot seed erred/panicked; readiness still flipped (backstop) with cold cells |
| `phase1.seed.cohort.operational_failure` | Warn+ | dispatchers phase1 seed | a cohort hit an UNEXPECTED seed failure — pairs with `snowplow_phase1_seed_operational_fail_total`; actionable |
| `phase1.seed.cohort.expected_deny` | Info | dispatchers phase1 seed | EXPECTED narrow-RBAC deny — normal, pairs with `snowplow_phase1_seed_rbac_deny_total` |
| `phase1.walk.apiref_pagination.backstop_hit` | Warn | `dispatchers/phase1_walk_pagination.go` | a widget's apiRef pagination hit the anti-runaway page ceiling — coverage may be capped |
| `apiserver_fallthrough` | Debug | `internal/cache/fallthrough_meter.go` | a read punted to the apiserver — the log companion to `snowplow_apiserver_fallthrough_total`; includes path/gvr/reason. **Demoted Warn→Debug in 1.12.2** (commit `52eb46d`): a warm pod still punts routinely, so at Warn it drowned the log. Track the counter, not the line; raise `LOG_LEVEL=debug` to see it. |
| `cache.read_paths_scoped.violation` | Error | `internal/cache/fallthrough_assert.go` | architectural invariant breach — a `/call` route is not scope-wrapped |
| `cache.serve_requires_servable.violation` | Error | `internal/cache/serve_assert.go` | **P1** invariant breach — a cache HIT was about to be served from a not-servable informer (names the gvr + serve_path) |
| `deps.list_narrow.would_change` | Warn | `internal/cache/deps_list_interest_audit.go` | **#603 / #765 shadow audit.** ONE line per refresh whose every mark was a would-avoid and whose rebuilt bytes differ from the entry they replace (the enforcement gate needs zero). Carries the digests and sizes (`prior_sha256`, `rebuilt_sha256`, `prior_bytes`, `rebuilt_bytes`) and, since the audit-detail change, what makes each case classifiable: `cell_class` (`widgets` / `restactions` / `apistage` …), `cell_resource` and `cell_ref` (the dispatched CR's GVR and `namespace/name`: the RESTAction or the widget); `avoided_edges` (`[{gvr, namespace}]`, the list edges the shadow would have narrowed); `triggers` (`[{gvr, paths}]`: for every avoided mark since the cell's last accepted Put, the trigger object's GVR and the field PATHS that differed between its old and new object, `$.spec.phase` style); `first_diff_path` (the first differing JSON path between the two bodies, in sorted-key order; `(json_equal)` when only the spelling differs, `(unparseable)` when a body is not JSON); `detail_truncated`. **Paths only: never a value, a body, an identity or a data-derived key.** An object key appears in a path only if it is a property name DECLARED in a schema snowplow already holds for that object; every other key (all keys of a map-typed or free-form field: labels, annotations, `data`, a status map keyed by user) reads `[*]`, and array positions read `[]` (`$.status.byUser[*].n`, `$.metadata.annotations[*]`). Trigger paths use the CRD's structural schema (registered by the CRD lifecycle bridge) plus the typed `apiVersion`/`kind`/`metadata` fields; a built-in kind or a CRD not yet seen has no schema, so only those fixed fields are named and the rest is `[*]`. `first_diff_path` uses the widget CRD's schema for a widget body and has none for a RESTAction or apistage body (structure only: `$[*][*][]`). Bounds are fixed: 16 distinct trigger paths per cell between Puts (and per event), 8 avoided edges, 8 path segments, 256 bytes per path; any cut sets `detail_truncated=true`. The mask diff runs on every UPDATE where some live interest did not change; compare `evalNS`/`evalTransitions` before and after the roll. The detail is computed only on the changed branch; the identical branch is still one byte compare. Read it as: `triggers` paths that the cell's read set does not cover = a too-narrow read set; `first_diff_path` inside an untracked stage's output (ClickHouse, sse-proxy) = a cell that is not a function of its tracked inputs |
| `deps.delete_worker.panic` | Warn | `internal/cache/deps_watch.go`, `internal/cache/type_watched.go` | `site=on_resource_type_watched` (#1787): the event of a type that snowplow now watches panicked; it names the `gvr`, and the cells that were not told are found by the reaper's missed-mark heal. Otherwise: **1.12.5** — an `OnDelete` panicked; names the `gvr`/`ns`/`name` whose L1 action was LOST and the panic value. The worker survives and drains the next event. Pairs with `snowplow_deps` stat `delete_worker_panics_total`. Before 1.12.5 this was an Error with no coordinates, and the first occurrence killed DELETE handling process-wide until restart (#187 H1) |
| `cache.missed_marks.healed` | Warn | `internal/cache/resolved.go` | a walk over the store found answers that were not told of a change of what they read, and had them refreshed: how many (`found`) and how many of each class (`by_class`), never which. At most one line per walk; pairs with `missed_mark_healed_total` of `snowplow_resolved_cache` |
| `deps.marks_by_rights.different` | Warn | `internal/cache/marks_check.go` | a mark that could be left out was made, and the next stored answer was another one, with no other mark to explain it: the `outcome`, the type (`gvr`) and `kind` of the change, the `marks` behind it, what was `waiting`, the `entry_class` and `key_hash` of the answer and the place of the first difference (`first_diff_path`); never a name, a person or a value. One line per answer counted in `check_different.without_other_mark` of `snowplow_marks_by_rights`. Counted only: the answer that is stored is the new one |
| `deps.marks_by_rights.panic` | Warn | `internal/cache/marks_by_rights.go`, `internal/cache/marks_check.go` | the count of `snowplow_marks_by_rights` panicked for one event or one stored answer. The marks were made and the answer was stored as always; only the count lacks them (`events_not_counted`) |
| `deps.delete_queue_full` | Warn | `internal/cache/deps_watch.go` | a DELETE storm outran the eviction worker; `OnDelete` ran inline. Not data loss |
| `refresher.refresh_failed` | Warn | `internal/cache/refresher.go` | one failed background refresh of a stored part: its class (`handler_kind`), the `gvr`, `namespace` and `name` of its RESTAction or widget, `key_hash`, `err_class` and `stage`. For what a step of a RESTAction read (`apistage`) the namespace and the name are `[redacted]`: they come from a rendered path, which can hold the requester's name; `GET /debug/apistage?key_hash=` has them |
| `refresher.self_object_gone_evicted` | Warn | `internal/cache/refresher.go` | **1.12.5** — a background refresh re-fetched the entry's own object and got a confirmed apiserver 404 on every attempt across the full requeue budget, so the entry was evicted rather than dropped-to-TTL with its stale body resident. REPLACES `refresher.refresh_dropped` for that key (#187) |
| `cache.bindings_by_gvr.delta_skipped_non_typed` | Warn | `internal/cache/bindings_by_gvr_delta.go` | an index delta event was dropped — index is drifting; pairs with the same-named expvar |
| `cache.crd_discovery.event_dropped` | Warn | `internal/cache/crd_discovery_side_effect.go` | a CRD-discovery event was dropped (queue full / shutdown) |
| `cache.secrets.watch.broken` | Warn | `internal/cache/secrets_informer.go` | a LIST or a WATCH start on authn's Secrets failed: credentials are read from the apiserver until the next successful list (`cache.secrets.watch.recovered`, Info, #1959). One line per such period; pairs with `snowplow_informer_servable{state="secrets_watch_broken"}` |
| `cache.watch.quiet` / `cache.watch.heard_again` | Warn | `internal/cache/watch_signs.go` | nothing has come on a type's watch for 75 s, and that it is over. `types` = how many this line is about, `quiet_now` = how many are quiet now, `gvr` when it is one. The first type gets its line at once, those of the next 75 s share one. Written when the state is looked at, by a request, an open stream, a sign or a scrape. Pairs with `snowplow_watch_quiet` |
| `cache.controller_health.watch.broken` | Warn | `internal/cache/controller_health.go` | an upstream controller-health watch broke — the health gauge may go stale |
| `cache.rbac.snapshot.published` | Info | `internal/cache/` rbac snapshot | a new RBAC subject-index snapshot published; pairs with `snowplow_rbac_publish_seq` |
| `cache.rbac.snapshot.dangling_roleref` / `cache.rbac.snapshot.dangling_roleref_resolved` | Warn | `internal/cache/rbac_dangling_roleref.go` | **#947.** ONE line when a binding starts referencing an absent role, ONE when it stops (`reason` = `role_present` or `binding_changed_or_deleted`). Fields: `binding_kind`, `roleref_kind`, `reason`, `snap_seq` in clear; `binding`, `binding_namespace`, `roleref` as redact labels (`binding:`, `ns:`, `role:` + keyed digest), because binding, role and namespace names often embed a tenant username. A label is stable for the pod's lifetime, so a dangling line and its resolved line carry the same labels. Never the binding's subjects. The `hint` field gives the kubectl query that finds the objects. Decided at snapshot publish, so the volume follows RBAC changes, not traffic. Pairs with `snowplow_rbac_dangling_roleref` |
| `rbac.evaluate.snapshot.miss` | Warn | `internal/cache/rbac_snapshot.go` (called from `rbac/evaluate.go`) | a roleRef missed in a snapshot built **before every RBAC informer finished its initial LIST** (a consistency fault), once per miss. Fields: `kind`, `snap_seq`; `namespace` and `role` as redact labels (the same `role:` label as the dangling-roleRef lines, #947). Since **#947** a miss in a synced snapshot (a dangling binding) does not log here: it is the `dangling_roleref` line above. Before #947 one dangling binding logged here on every evaluation (392M rows on one cluster) |
| `config.retired_flag_ignored` | Warn/Info | `internal/cache/retired_flags.go` | a retired prewarm/pivot env var is still set; Warn when the value is `false` (a silent behavior change the operator did not consent to — the flag is implicit-on-cache now) |
| `dispatcher.call.complete` | Info | `dispatchers/per_call_log.go` | per-dispatch structured timing (the per-call diagnostic) |
| `cache.secrets.informer.assertion_violation` | Error | `internal/cache/secrets_informer.go` | secrets-informer invariant breach |
| `auth.sign_in_unknown` | Warn | `internal/handlers/middleware/session_ended.go` | once per pod: a request was answered `503` because snowplow could not tell whether its sign-in still stands. Pairs with `snowplow_sign_in_unknown_total`, which counts every one |
| `auth.key_set_fetch_failed` | Warn / Debug | `internal/credhttp/key_set.go` | a fetch of authn's key set gave none. Warn for the first of an outage, Debug for the next ones, Warn again after a good fetch in between. One line per fetch, never per request (`JWT_JWKS_MIN_REFRESH_INTERVAL` apart at least). `http_status` is authn's answer (200: it held no usable key), `err` is there instead when authn was not reached. While an earlier set still holds the tokens' keys, requests go on being served |
| `auth.signing_key_unavailable` | Debug, Warn once per pod | `internal/handlers/middleware/signing_key.go` | a request answered `503` because the key that signed its token was not found; `reason` says whether the key set does not hold it or could not be fetched. Warn only for the first one of a pod that the set does not hold: a made-up key id ends here too, so it is no sign of an outage. Holds nothing of the token |

### The one shape of an error on a log line: the `err` key (#1684, #1686, #1688)

Every snowplow failure line that carries an error uses the key `err`: a group `{status, reason, msg_sha256, service_accounts}` for an apiserver `Status`, a scrubbed string otherwise. The key is fixed: `redact.UpstreamErr(err)` (an error) and `redact.UpstreamStatus(code, reason, msg)` (a Status held as a code, reason and message) take no key parameter and always write `err`. A line that has two errors is two lines (the #574 impersonation probe logs one line per failed probe). A free-text apiserver message can name the requesting user in a shape no pattern lists, so its text is never logged: it is logged as a digest, with the service accounts it names extracted by positive match.

When the error is, or wraps with `%w` (also through `errors.Join`), a `Status`, `err` is a group:

| field | meaning |
|---|---|
| `err.status` | the HTTP status of the Status |
| `err.reason` | the Status reason (`Forbidden`, `NotFound`, ...; empty when the source has none) |
| `err.msg_sha256` | first 12 hex of the plain SHA-256 of the message: hash the body the caller received to find the line |
| `err.service_accounts` | comma-separated `system:serviceaccount:<ns>:<name>` tokens the message names, absent when none (#1199: the service account stays on the line) |
| `err.deny_by` | only when `err.status` is 401 or 403: who decided the refusal, `snowplow` or `apiserver` (#1708, below) |

```json
{"time":"2026-12-01T09:14:07.512+01:00","level":"WARN","msg":"debug.authz.unavailable","reason":"review_unavailable","path":"/debug/vars","err":{"status":403,"reason":"Forbidden","msg_sha256":"3f7a91c04b2e","service_accounts":"system:serviceaccount:krateo-system:snowplow"}}
```

#### `err.deny_by`: who decided a 401 or 403 (#1708)

A line whose `err.status` is 401 or 403 carries `err.deny_by`, a closed set with no identity:

| `err.deny_by` | meaning |
|---|---|
| `snowplow` | snowplow decided the refusal itself, with no apiserver round trip for it: the per-identity re-gate deny of a cohort representative (`newRegateForbidden`), the pre-dial deny, the per-identity RBAC deny of a LIST or GET served from an informer, the dispatch RBAC gate (`denied by EvaluateRBAC`), and a `objects.Get` read of the ServiceAccount re-gated for the ctx identity. By design: a portal RESTAction's `gate*` stages are meant to drop a source the caller cannot read. |
| `apiserver` | the status came from an apiserver or an upstream (an aggregated API, a conversion webhook, an external endpoint). A real refusal. |

It is derived from the error value, never from the call site: a deny snowplow builds implements `redact.SnowplowDecider`, and `redact.DenyBy(err)` reads it through the `%w` chain; a Status that arrives from a round trip does not. It is written inside the `err` group by the one place that writes `err.status` (`redact.statusAttrs`), so a line cannot carry a 401 or 403 without it. Alert on `err.deny_by = 'apiserver'` for a real refusal; the level is not a signal (a repeat of a failure is demoted to DEBUG, `failure_log.go`).

`sa_dial` is a different fact: which endpoint the call used (snowplow's ServiceAccount endpoint or the caller's own). Read it only with `err.deny_by`: `sa_dial=true` with `deny_by=apiserver` names a stale ServiceAccount-endpoint token, while with `deny_by=snowplow` it is just the endpoint the stage dialled (the refresher and cohort-seed stages with no `endpointRef` dial through it by construction).

```json
{"time":"2026-12-02T10:41:03.118+01:00","level":"WARN","msg":"api call response failure","name":"gateInbox","restaction_namespace":"krateo-system","restaction_name":"dashboard-inbox","host":"https://10.96.0.1:443","path":"/apis/composition.krateo.io/v1-1-0/namespaces/bench-ns-01/fireworksapps/fa-01","dispatch":"internal-rest-config","sa_dial":true,"err":{"status":403,"reason":"Forbidden","msg_sha256":"9d3c51a07be2","deny_by":"snowplow"},"work_origin":"refresher"}
{"time":"2026-12-02T10:41:03.402+01:00","level":"ERROR","msg":"api call response failure","name":"gateInbox","restaction_namespace":"krateo-system","restaction_name":"dashboard-inbox","host":"https://10.96.0.1:443","path":"/apis/composition.krateo.io/v1-1-0/namespaces/bench-ns-01/fireworksapps/fa-01","dispatch":"internal-rest-config","sa_dial":true,"err":{"status":403,"reason":"Forbidden","msg_sha256":"41be0c7a92d5","deny_by":"apiserver"},"work_origin":"refresher"}
```

Any other error (a dial, parse or context error, snowplow's own) is a string under the same key, scrubbed by `redact.Err`: `"err":"context deadline exceeded"`. So `err` is an object for an upstream Status and a string otherwise; an alert rule on `err.status` or `err.reason` matches only the former, and one on the failure itself reads the line's message.

Lines that hold a Status rather than an error use the same group (the `unable to call endpoint` line of `/call`, `api call response failure`, the informer-absence answer, `reference is not an apiserver path`). `msg_sha256` and `service_accounts` appear only inside `err`; a top-level `msg_sha256` is a regression.

On `api call response failure`, snowplow's own faults (a 504 page-budget Timeout, a 502 DestinationRefused, a dial or parse error) carry `err` as a STRING, not a group: the group is for an upstream Status only, so an alert on those faults must match the string (and an alert on `err.status` does not see them).

Lines whose error key changed to `err` in #1688 (an old query on `error`, `cause`, `eval_err`, `groups_err` or `serviceaccounts_err` must read `err`): from `cause`: `discovery is DEGRADED: serving the healthy API groups only`, `prewarm.keepwarm.sweep.stopped`, `prewarm.seed.abort`; from `groups_err` and `serviceaccounts_err`: the #574 impersonation probe line, now one line per failed probe; from `error`: `api call response failure` (both own-fault dispatches), `apistage content fill not admitted`, `apistage-content response handler failed`, `response handler failed`, `discovery response handler failed`, `in-process resolve failed` (with its cache-off variants), `in-process resolve response handler failed (cache-off path)`, `stage filter failed; stage response not merged`, `unable to resolve api endpoint reference`, `unable to sorted api by deps`, `userAccessFilter (caller-supplied): unable to resolve the caller's endpoint`, `falling back to per-call client`, `cache.watch.set_error_handler_failed`, `cache.deps.add_event_handler_failed`, `cache.discover_metadata_only.client_construct_failed`, `cache.discover_metadata_only.list_failed`, `cache.rbac.snapshot.unstructured_convert_failed`, `cache.store.delivery_record_not_installed`, `cache.store.verification_list_failed`, `cache.store_item.unrenderable`, `cache.streaming_list.item_decode_failed`, `cache.streaming_list.item_strip_failed`, `cache.streaming_list.rest_client_failed`, `cache.strip.bytes_conversion_failed`, `cache.strip.set_transform_failed`, `cache.strip.typed_conversion_failed`. The "stage error during refresh; declining to overwrite good entry" lines (refresher, phase-1 seed) used to carry the first recorded stage error as the string `stage_err_sample`; they now carry `err` in the same shape as every other line: the group `{status, reason, msg_sha256, service_accounts}` (a JSON object) when the recorded stage error was an upstream Status, a string when it was snowplow's own fault. The stage-error sink stores a structured sample (`redact.UpstreamSample`: a kind plus the status, reason, digest and service accounts, or the scrubbed own text), never a message, and the decline line logs it with `LogAttr()`. `Bump` takes only snowplow's own fixed text, `BumpStatus` and `BumpErr` record no message, and the log guard fails the build on a `Bump` argument that is, or derives from, an error or a Status message.

Enforcement: `TestS453_NoLoggedValueIsUpstreamStatusText` fails the build when any error value, `.Error()` of one, apiserver Status carrier or its `.Message` reaches a log attribute, key/value pair, `slog.Value`, message or print sink outside a `redact.*` call (it checks the type of the value, so no call shape hides one). `TestUpstreamStatusIsTheOnlyShape1688` fails the build on a top-level `msg_sha256` or `service_accounts`, and on a redact string form of an error (`redact.Err`, `ErrorText`, `ErrorURL`) under any key other than `err` (no exceptions).

The text is also followed by its ORIGIN, over the whole module: `TestLogGuard_NoOutputCarriesAnAPIServersTextOrABody` fails the build when the message of an API server's answer, or a body (a request's, a stage's payload, an answer's), reaches a log line, a print, a span (attribute, error, event, name, status), a metric label, a debug variable or a panic, also after it was copied into a new error or string. It does not follow the reason or the evaluation error of an access review; the one line that has them is covered by its own test, `TestAccessReview_ItsExplanationIsNotLogged`. Wrap an error with `%w`, never `%s` or `%v`, when it can end on a line: `redact.UpstreamErr` finds the Status through `%w` only. Write a body as its length and `redact.Digest`. The names a role binding carries (its subjects, its role) are identities: no key, field or local of that kind may be logged.

The three lines of the prewarm seed (`prewarm.engine.seed.not_served`, `prewarm.engine.seed.expected_deny`, `prewarm.engine.seed.operational_failure`) name the step that failed in `stage`: `apiref`, `widget_data`, `resources_refs`, `validate`, or `none` when the failure was outside a widget's steps. On `apiref`, `apiref` is the RESTAction, `<namespace>/<name>`; which of ITS stages failed is on that RESTAction's own line (`api call response failure`).

An alert outside this repository depends on `prewarm.seed_loopback_token_unavailable` (WARN): it matches the message and an `err` string that begins with `authn returned 401: ` or `authn returned 403: `, authn's refusal of snowplow's own token exchange. A test holds the message, the level and that beginning. The line has `work_origin` `unknown` on purpose: one exchange serves every prewarm stage that waits for it.

The WARN line of a `GET /rbac` that answers 422 lists the `stage` and the `reason` token of each unresolved stage. The message is in the answer only.

Lines that say less than their error does:

| line | what it carries |
|---|---|
| `api stage had per-item errors (continuing)` (DEBUG) | `failed_items`, the number of items that failed, and `err` of the first one in item order (the group, or the string of an own fault). Most failures also have a line of their own at the place they happen (`api call response failure`, `in-process resolve failed` and others); a write that a dry run does not execute has none |
| `SelfSubjectAccessReviews result` (DEBUG, cache off) | `verb`, `group`, `resource`, `namespace`, `name` (`[redacted]` for a person's credential Secret), `path`, `allowed`, `denied`, and a keyed digest of the two texts an authorizer may add (`reason_digest`, `evaluation_error_digest`) |
| `otel export/sdk error` (WARN) | what failed, without the collector's answer, which can quote what was sent: a failed dial, an ended context, `the collector at <url> answered 404 Not Found`, or `the collector rejected 3 spans` (`metric data points` likewise; rejected audit records have the line `audit records were not sent`). Any other text is withheld and given as a digest |
| `otel sdk warning`, `otel sdk error` (WARN) | the SDK's own constant text in `what`, and those of its values that are numbers. |
| `OTLP export failed` (WARN) | `signal` (`audit`), `failed_for_seconds` and `err`: the collector does not take the audit records. They wait and are sent again. Written when it begins, then at most once an hour while that failure lasts; a collector that answers 503 and 200 in turn gives a pair of lines each time. A refusal (400, 401, 404) is not among these |
| `OTLP export works again` (WARN) | `signal` (`audit`) and `failed_for_seconds`: the end of the line above |
| `audit records were not sent` (WARN) | `count`, `reason` (`queue_full`, `refused`, `too_large`, `shutdown`), `metric`, the name of the metric that counts the same, and for `refused` and `too_large` the last refusal in `err`. **These audit records are lost**; see "Records that cannot be sent are counted" in [audit-coverage.md](audit-coverage.md) |
| `audit queue: records could not be sent before shutdown` (WARN) | `count`, `reason` and `metric`, at the end of the process |

#### What client-go logs (#1684)

The Kubernetes client libraries log through klog. `internal/clientgolog` takes all of it into the JSON log, where the API server's text is withheld. klog's verbosity is unchanged (0).

| line | what it carries |
|---|---|
| `client-go error` (ERROR), `client-go warning` (WARN), `client-go message` (INFO) | `what`, the library's constant text (`Failed to watch`, `Warning: watch ended with error`); `source`, the file and line in the library; `err`, the group when a Status is behind it, else its type and a digest; `values`, numbers and the library's own names (`reflector`, `type`). Any other value is withheld. A line the library formatted itself is withheld whole, and `source` says which it is |
| `the API server's answer has a warning` (WARN) | that an answer had a `Warning` header, and a digest of its text |
| `prewarm.configvars.watch.error`, `audit.namespaces.watch.error` (ERROR) | a failed list or watch of these two informers: `err` and `effect` |

These lines were plain text on stderr, written whatever `LOG_LEVEL` was. What reports a problem is now WARN or ERROR, so `LOG_LEVEL=warn` keeps it; a `client-go message` is dropped there.

### Failure lines: logged again only when they change (#711, #1476, #1569)

A resident cell is re-resolved on every refresh, keepwarm pass and prewarm pass, and a stage
that failed fails the same way each time. So a failure line logs at its own level only when
the failure is **new since the cell's previous resolve**, and at **Debug** while it repeats
unchanged. Every Warn- or Error-level line a cell's resolve writes follows this rule (#1569):
every package under `internal/resolvers` and `internal/objects` logs a failure through
`FailureLevelOf` / `FailureLogLevel`, never at a fixed level. That covers, among others,
`api call response failure` (each dispatch branch of a stage), `unable to resolve api endpoint
reference` (a stage's `endpointRef`), the widget's `unable to resolve api reference` (its
`apiRef`), the stage iterator, filter, in-process resolve and response-handler lines, the
userAccessFilter lines, the informer dispatch's RBAC and marshal lines, the widget's data and
template lines, and `objects.Get`'s read and re-gate lines.

The guard `TestIssue1569_EveryFailureLineOnTheResolvePathGoesThroughTheRound`
(`internal/resolvers/restactions/api`) fails on any fixed-level Warn/Error log call there. Its
allow-list holds the lines that are not a cell's failure, each with its reason: the stale-debt
ledger's overdue alarms, the `*.slow` latency lines, recovered panics, the endpoint TLS-CA line, the schema validator's ServiceAccount
discovery-client fallback, and the two resourcesRefs lines that are
already origin-gated (#563: Warn on the serve origin, Debug for background drivers).

**A resolve served by replay (#1569).** The refresher's RESTAction-resolve memo (#598) serves
the widgets that share a RESTAction from one resolve: whichever is re-resolved first produces
it, and the others are served its body without running anything. Such a served resolve logs
no line, but it notes the failures its body carries in its own cell, so its cell keeps them
noted. A failure noted that way has not been logged in that cell yet: the cell's own first
resolve of it logs at its level, and only after that is an unchanged repeat Debug. Before
#1569 a served resolve counted as a success that deleted the cell's notes, so with seven
widgets sharing `dashboard-inbox` on 057 every producer had been served the burst before, and
each re-resolve logged its unchanged denies at Warn (~0.5 lines/s on 1.12.74).

The rules are in `internal/resolvers/restactions/api/failure_log.go`:

- **A resolve is a round.** Each resolve of a cell (its L1 key) is one round. A
  RESTAction's stages, and a widget with its apiRef RESTAction resolved under the same key,
  are one round. At the end of a round, its failures replace the cell's previous ones.
- **What counts as the same failure.** The same target and the same class.
  - The target is what failed: the stage and the path it read, the stage's `endpointRef`, or
    the widget's `apiRef`.
  - The class is a closed label decided by the error's type: `per_identity_denied`, the status
    code (`404`, `500`, ...), or `error` for a fault with no answer (a reset or refused
    connection).
  - At the external fetch, the code is the status line of the dial's last attempt. So an
    upstream 500, a reset and a 200 whose body could not be used are three different
    failures, even though the fetch reports all three as a 500.
  - The class never comes from the error's message, which can name the requester. Two
    failures with the same code and different text are the same failure.
- **When a line logs at its own level again:**
  - when the target succeeds, or does not fail, in a resolve and then fails again;
  - on a different class for the same target;
  - on a new target;
  - on a new generation. A generation is one residency of the cell's key in the resolved
    cache: a round whose first failure finds the key not resident starts afresh. An eviction
    ends a generation, and so does an RBAC change, because the key folds the identity's RBAC
    class.

  With no L1 key on the context (or the cache off), every line logs at its own level.
- **A stage's `endpointRef` Secret that cannot be read (#1882)** is followed without the cell,
  because its answer is never stored (#1902) and a cell that is never stored has no generation.
  `unable to resolve api endpoint reference` logs at Error once for the RESTAction and the
  stage, then at Debug, whoever asks. It logs at Error again after the Secret was read, when
  the failure's class changes, or when the `endpointRef` in the spec changes. One failure is
  held per stage that fails now, and the entries of deleted RESTActions are dropped when the
  next RESTAction starts to fail. **With a templated `endpointRef.name` there is still one
  entry for the stage, so one wrong name in a request can hide the others:** the name never
  resolves, and a later failure of another name with the same status logs at Debug until a
  restart, another status code or a change of the `endpointRef` in the spec (#1923). The
  stage's outcome and the counters still show it. The line names the
  RESTAction (`restaction_namespace`, `restaction_name`) and the stage (`name`), never the
  Secret or its namespace. The caller's own credential, a caller-supplied draft and a dry run
  follow the rules above.
- **`declining to cache the partial result` is a Debug line (#1882).** It says that an answer
  with a failed stage was served and not stored, so it repeats on every visit. The failed stage
  has its own line; `snowplow_customer_serves_declined_total{decline_reason="stage_error"}`
  counts every case. Two cases now write nothing above Debug, because the stage's own line is
  a Debug line too: an answer cut because the client left (#1902), and a named object that
  does not exist, on a stage with `continueOnError` (#1080).
- **Overlapping resolves of one cell** (a refresh and a `/call`, or two prewarm passes):
  - Each resolve reads the notes at its first failure, and writes them at its end in one
    compare-and-swap.
  - If the notes moved in between (another resolve of the cell ended), the late resolve does
    not write the failures it logged at Debug, so the next resolve logs them at their own
    level.
  - So a recurrence that a concurrent recovery hides stays hidden for that one overlapping
    resolve only.
  - Two overlapping failing resolves can cost one extra line at the failure's own level, never
    a hidden one.
- **Its own level.** Decided before the line is written, from the class:
  - **Warn**: an expected per-identity deny. That is either a re-gate deny for the ctx identity
    (#711), or the caller's own Forbidden:
    - the apiserver's 403 on the requester's own dial (#681 F2);
    - an `apiRef` read refused by the apiserver for the requester's credential or for the
      identity being impersonated. The 403's typed details must name the object that was
      read (group, resource and name);
    - the ServiceAccount read re-gated and denied for the ctx identity.

    The ServiceAccount's own 403 is not one, and neither is the apiserver refusing the
    impersonation itself. That refusal's details name the impersonated user, group or
    ServiceAccount, not the object read. Both stay Error. The one refusal this cannot tell
    apart is a read of the very ServiceAccount being impersonated: it is marked as the
    identity's deny.
  - **Debug, every time**: an authorized definite NotFound (#1080 N1/N2). That classification
    already requires `continueOnError`, so the stage declared the outcome. Every failure is
    recorded under the stage's `errorKey` (it defaults to `error`), so that adds no condition.
    The following keep Error:
    - a NotFound on a stage without `continueOnError`;
    - a NotFound the watcher does not confirm absent;
    - a NotFound on a ServiceAccount dial whose pre-dial authorization did not run;
    - any other failure under `continueOnError`.
  - **Error**: everything else.
- **Dry runs.** An inert (#443) resolve opens no round and never touches the notes. Its
  expected deny logs at Debug, and its other failures at their own level.
- **Counters are unchanged.** Every occurrence is still counted where it is recorded: the
  stage-error and per-identity sinks, and `snowplow_internal_dispatch_predial_total{outcome=denied}`.
  Read the counters for how often a failure happens; the lines say which failures exist.
- **What is held.** For each cell whose last resolve failed: that resolve's failures, each
  one a SHA-256 digest of the target plus the class label. No path, name or identity is held
  in clear.
  - Per cell, this is bounded by the cell's current failures.
  - A resolve without a failure deletes the cell's notes. A resolve served by replay is not
    one: it notes the failures it was served (each marked as not yet logged in this cell).
  - A memo entry carries its producer's failures the same way: digests and class labels.
  - Keys that are no longer resident are swept. The sweep runs once as many keys have been
    inserted as were held after the last sweep, so its residency probes average out to at most
    two per inserted key.
  - There is no cap and no timer.
- **Not reduced.** A cell whose failing resolve is never stored is never resident, so each of
  its resolves logs at its own level. The dedupe follows residency on purpose.

To see every repeat, raise `LOG_LEVEL=debug`.

There are many more dotted events in the `phase1.*`, `prewarm.engine.*`,
`cache.crd_discovery.*`, `cache.rbac.snapshot.*`, and `cache.discovery.*`
families (full set is greppable with
`grep -rhoE '"(phase1|prewarm|cache)\.[a-z_.]+"' internal main.go`); the table
above lists the ones that map to an alarm-worthy condition or pair directly
with an expvar.

---

## pprof

Registered on the custom server mux (the server does **not** use
`http.DefaultServeMux`), `main.go`:

| Path | Profile |
|---|---|
| `GET /debug/pprof/` | index (links to goroutine, heap, allocs, threadcreate, block, mutex, …) |
| `GET /debug/pprof/cmdline` | process command line |
| `GET /debug/pprof/profile` | 30s CPU profile |
| `GET /debug/pprof/symbol` | symbol lookup |
| `GET /debug/pprof/trace` | execution trace |

The mutex and block profilers are off, as in every Go program that does not
switch them on, so `/debug/pprof/mutex` and `/debug/pprof/block` answer without
samples. There is no setting for them: to record lock waits, build a program
that calls `runtime.SetMutexProfileFraction` and `runtime.SetBlockProfileRate`
at its start. What goroutines wait for at one moment is in the goroutine dump,
and `/debug/pprof/trace` records blocking while it runs.

Typical use:

```
go tool pprof http://<pod>:<port>/debug/pprof/heap          # memory
go tool pprof http://<pod>:<port>/debug/pprof/profile       # CPU (30s)
curl http://<pod>:<port>/debug/pprof/goroutine?debug=2      # goroutine dump (deadlock/leak)
```

Note: responses are gzip-compressed only when the client sends
`Accept-Encoding: gzip` (the `gzhttp` wrapper); plain `curl` diagnostics are
byte-identical to pre-compression behaviour, and the SSE routes are excluded
from compression buffering.

---

## Notes / discrepancies vs. earlier revisions

- Several phase-1 seed expvars referenced in older notes
  (`snowplow_phase1_seed_restactions_total`, `snowplow_phase1_seed_widgets_total`
  and their `_by_cohort` maps; the binding-set classes / powerset-skipped
  counters; the cohort_seed_status gauge) were **deleted** as always-zero or
  orphaned and are intentionally NOT in the code today — they are excluded
  here.
- An earlier revision of this doc claimed the chart wires the startupProbe to
  `/readyz`; the chart actually points **startupProbe → `/health`** (with a
  long failure budget) and only the readinessProbe at `/readyz`.
- The observability surface used to be expvar/slog/pprof only; the OTel export
  (traces + expvar-mirror metrics + log/audit bridge) is additive and, since
  1.12.4, default-on — disabling it changes no expvar semantics.
- **1.12.6 C7.** Three metric families (`snowplow_crd_discovery`,
  `snowplow_refresh_broadcaster`, `snowplow_refresher_*`) are now DERIVED from
  `stat` tags on their snapshot structs (`internal/cache/stats_by_tag.go`):
  expvar, the OTLP mirror, this document and the parity arms all read the same
  tag set, so a counter cannot again reach `/debug/vars` and miss ClickStack
  (three did in 1.12.6 before C7: the five C4 refresher counters, seven
  `snowplow_crd_discovery` stats including the whole relist bridge, and the six
  C12 broadcaster instruments, which were created but never registered with
  the observable callback). `TestC7_Docs_EveryPublishedStatIsDocumented` fails
  the build when a published stat is not named in this file.
