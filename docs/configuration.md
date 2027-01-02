---
type: Configuration
title: snowplow — configuration
description: The whole config surface — Helm values, the env-var ConfigMap contract, probes and runtime tuning — with defaults.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [helm, values, env, tuning]
timestamp: 2026-08-06T00:00:00Z
---

# Configuration

Everything is driven by the `snowplow` Helm chart
([`helm/snowplow/values.yaml`](../helm/snowplow/values.yaml)). The authoritative
machine-readable surface is
[`helm/snowplow/values.schema.json`](../helm/snowplow/values.schema.json) — every value
below is typed and validated there; this page explains, it does not re-enumerate.

## Supported authorization configuration

**Requirement: with `env.CACHE_ENABLED: "true"` (the default), Kubernetes RBAC must be the
only authorizer in the apiserver chain that can deny a read.**

How Kubernetes decides: the apiserver runs a chain of authorizers (`--authorization-mode`
or an `AuthorizationConfiguration`, e.g. Node, RBAC, Webhook). The first authorizer that
returns *allow* or *deny* ends the chain. RBAC itself never denies: it either allows (the
first matching rule from any binding of the user or one of the user's groups) or has no
opinion.

How snowplow decides: with the cache on, every "may this user see it" decision is an
in-memory evaluation of RBAC. It covers the request gate, the per-item list filters,
user-aware filtering and the cache keys; see
[go/snowplow/docs/architecture/rbac-uaf.md](../go/snowplow/docs/architecture/rbac-uaf.md).
Many reads use snowplow's own service account and are narrowed per user afterwards. Cached
answers are shared by users with the same RBAC bindings. Other authorizers are therefore
never consulted for those reads.

| Cluster setup | Supported with the cache on? | Effect |
|---|---|---|
| RBAC only | Yes | snowplow matches the apiserver. |
| RBAC plus authorizers that only **grant** (e.g. Google IAM on GKE, evaluated after RBAC) | Yes | Users see at most what RBAC allows. Access granted only by the other authorizer is not shown. |
| An authorizer that can **deny**, ordered **before** RBAC (e.g. a deny-capable webhook) | **No** | snowplow would serve data that authorizer denies. Run with `env.CACHE_ENABLED: "false"`: every access decision is then checked by the apiserver for that user (a SelfSubjectAccessReview through the full chain). |

Writes and direct `/call` passthrough reads always use the user's own credential, so the
apiserver applies its full chain to them in every mode. Tracking issue: #835.

## The env contract

Most values reach the process through `envFrom`. A short `env:` array adds the rest
([`deployment.yaml`](../helm/snowplow/templates/deployment.yaml)):

1. the chart-managed `snowplow` ConfigMap — rendered from `.Values.env`;
2. the `env:` array: the JWKS knobs (`jwt.*` below; no key material, just the URL and
   cache tuning) and the OpenTelemetry entries (`HOST_IP` and others);
3. `extraEnvFrom` — by default the optional `snowplow-api-override` ConfigMap, so the
   portal blueprint can layer config without re-templating this chart.

**No key Secret is mounted.** snowplow verifies RS256 JWTs against authn's public key
fetched from authn's JWKS endpoint (`/.well-known/jwks.json`), so it holds no copy of
the key: rotating authn's keypair needs no snowplow redeploy and there is no
public-key Secret to keep in sync. The key set is fetched **lazily on the first token
validation, not at startup** — snowplow starts and answers the probes
even when authn is not up yet, and recovers by itself once authn answers. While the
key set cannot be fetched, every request with a token gets `503` (retryable), not `401`.

A `checksum/configmap` pod annotation rolls the Deployment when the ConfigMap changes.

## Helm values (top level)

| Value | Default | Effect |
|---|---|---|
| `image.registry` / `image.repository` | `ghcr.io` / `krateo-platformops/snowplow` | The app image. `global.imageRegistry` relocates the registry host for mirror/air-gapped installs (repository path preserved). |
| `image.tag` | `""` (= chart `appVersion`) | Pin only to diverge from the released pairing. |
| `service.type` / `service.port` | `LoadBalancer` / `8081` | One port serves everything: content, probes, debug. |
| `replicaCount` | `1` | With `autoscaling.enabled: false` (default). More than one: see [Running two copies](#running-two-copies). |
| `strategy` | `RollingUpdate`, `maxSurge: 1`, `maxUnavailable: 0` | Zero-gap deploys: the new pod prewarms behind `/readyz` while the old warm pod keeps serving. |
| `progressDeadlineSeconds` | `1200` | Rollout deadline; must exceed informer sync + prewarm seed at scale. |
| `terminationGracePeriodSeconds` | `75` | Time the pod has to end. Until everything is sent, snowplow takes up to 55 seconds; with a shorter time the pod can be killed before that, and the audit records that still wait are lost and not counted. |
| `resources` | limits `4 cpu / 8Gi`, requests `2 cpu / 4Gi` | Not yet measured with many users who have long composition lists (#2010). Watch CPU and memory, and raise the limits when they are reached. |
| `startupProbe` / `livenessProbe` | `/health`, widened thresholds | `/health` binds early and never gates prewarm; liveness must not kill a warming pod. |
| `readinessProbe` | `/readyz` | Flips 503→200 on **prewarm-complete**, not mere informer sync. |
| `ingress` | `enabled: false` | Standard chart ingress if you need it. |
| `cors.allowedOrigins` | `["*"]` | The origins whose pages may read the answers in a browser. See [The allowed origins](#the-allowed-origins). |
| `jwt.jwksUrl` | `""` (derives from `URL_AUTHN`) | Where the RS256 verification keys come from. Empty derives `<URL_AUTHN>/.well-known/jwks.json` — one URL to get wrong, not two. Set only to point at a different authn. |
| `jwt.cacheTTL` | `5m` | How long a fetched key set is served before refresh. Signing keys rotate rarely, so this keeps authn off the hot path of every validation. |
| `jwt.minRefreshInterval` | `30s` | Floor between two JWKS fetches. Throttles the refetch an unrecognised `kid` triggers, so tokens naming a key authn never published cannot become one fetch per request. |
| `jwt.requestTimeout` | `5s` | Per-fetch timeout. Also bounds how long a validation can block, since concurrent cache misses collapse into one fetch. |
| `seedAuthn.*` | group `krateo:snowplow-seed`, namespace `krateo-system`, audience `authn` | The prewarm-seed loopback-auth artifacts (allowlist CR + ClusterRole/Binding + projected token) — **always rendered**; see [usage](./usage.md) for the hard dependency. |
| `extraEnvFrom` | `snowplow-api-override` ConfigMap (optional) | Extra env sources appended after the defaults. |
| `env.*` | see below | Rendered into the `snowplow` ConfigMap. |

## `env.*` — the runtime knobs (chart defaults)

| Env var | Default | Effect |
|---|---|---|
| `CACHE_ENABLED` | `"true"` | The single master cache gate. `false` = transparent fallback to the direct apiserver — same data, same RBAC, slower ([ADR 0004](../go/snowplow/docs/adr/0004-cache-is-provisional-and-removable.md)). |
| `GOMEMLIMIT` | unset | Unset, snowplow sets the Go soft memory limit to **7/8 of the container's cgroup memory limit** at startup (cgroup v2 `memory.max` or v1 `memory.limit_in_bytes`): 7 GiB under the default 8Gi, and it follows `resources.limits.memory` by itself. The 1/8 left over covers memory outside the heap goal (run 23 measured ~1 GiB of it in an 8 GiB container). With no cgroup limit, or one it cannot read (logged at WARN), no soft limit is set. Set `GOMEMLIMIT` only to override; it then **must stay strictly below the container memory limit**, or Linux OOM-kills the pod before the GC back-pressures. The override is never second-guessed, but snowplow still reads the container limit, publishes it beside the effective one on `/debug/vars` (`snowplow_go_runtime`), and logs a WARN at boot when the override is at or above it. |
| `GOGC` | unset (runtime default 100) | Set only to override. The chart used to set `"50"`; a load test with 4 cores measured GC at ~40% of CPU under it (GC assist 28% of the CPU spent on requests). The users in that test had no composition rows (#2010). |
| `LOG_LEVEL` | `"warn"` (chart) / `info` (binary) | The single verbosity knob (`--log-level`, #163): `debug`, `info`, `warn` or `error`, case-insensitive; an unrecognised value falls back to `info` so a typo never silences logs. |
| `DEBUG` | unset (binary default `"false"`) | **Deprecated** — `main.go` labels `--debug` / `DEBUG` a thin alias for `--log-level=debug`. The chart dropped it in #163; set `LOG_LEVEL` instead. |
| `PRETTY_LOG` | `"false"` | `false` = single-line JSON logs (the pretty handler is a measured CPU/I/O drag in prod). |
| `PHASE1_TIMEOUT_SECONDS` | `"900"` | Outer backstop for the whole boot warmup (informer sync + prewarm walk + cohort seed). |
| `PHASE1_SYNC_PASS_GRACE_SECONDS` | `"45"` | Per-pass grace for one `WaitForCacheSync` pass. |
| `PHASE1_SYNC_QUIESCENCE_SECONDS` | `"10"` | Registered-set stability window before the sync barrier returns. |
| `CATALOG_UNSERVABLE_TTL_SECONDS` | `"300"` | Short TTL for entries cached while their informer wasn't servable (self-correcting safety net); `0` disables. |
| `UAF_RESOLVED_TTL_SECONDS` | _removed_ | Removed in #1651. It capped permission-filtered (`userAccessFilter`) cells at 300 s as an interim staleness bound (#118 (d)). They now take the standard store lifetime and the normal keep-warm: an RBAC change rotates the key and a listed-object change dirties the cell. The variable is ignored if still set. The `ttl_class` label `uaf_override` of `snowplow_customer_serves_cold_age_at_expiry_ms` is gone with it. |
| `RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS` | `"86400"` | **1.12.6.** Bounded L1 entry **lifetime**, measured from the first `Put` under a key (`BornAt`) and not reset by refresh re-Puts — unlike the 3600 s TTL, which every `Put` resets. Past it the entry is evicted on `Get` (`evict_max_age_total`) and re-resolved from scratch: the backstop for a wrong refresh that the event pipeline would otherwise re-serve forever. `"0"` disables. **Exception (#882):** an apistage LIST content cell in incremental mode is subject to neither this bound nor the store TTL; its from-scratch check is the incremental cell's comparator pass, and it leaves only through its own unanchor signals or byte pressure. |
| `OTEL_ENABLED` | `"true"` | **1.12.4.** Master switch for OpenTelemetry export to ClickStack (traces + metrics over OTLP/HTTP). `"false"` restores a byte-identical pre-1.12.4 process. Per-signal overrides `OTEL_TRACING_ENABLED` / `OTEL_METRICS_ENABLED` / `OTEL_LOGS_ENABLED` default to the master. Metrics-on is **not free**: the HTTP middleware records three synchronous, unsampled histograms per request (`http.server.request.duration` among them — the first server-side `/call` latency distribution snowplow exports); `OTEL_METRICS_ENABLED: "false"` is the rollback. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `"http://$(HOST_IP):4318"` | The **node-local OTel collector daemonset agent** (hostPort 4318): it takes traces, metrics and, from otel-collector-daemonset 0.1.13 on, audit records. `$(HOST_IP)` is expanded by the Deployment (downward API), not by the ConfigMap. The collector *deployment* Service also publishes 4317/4318 but has no OTLP receiver: do not point here. |
| `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | unset | An address for the OTLP logs (audit events) alone, when `OTEL_LOGS_ENABLED` is `"true"`; traces and metrics stay on `OTEL_EXPORTER_OTLP_ENDPOINT`. Audit records go to the collector on the pod's own node by default. Where the replicated audit collector of the otel-collector-daemonset chart is enabled (`auditCollector.enabled`, chart 0.1.38 or later, off by default), `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` can point at it instead: `http://<release>-audit.<namespace>.svc:4318/v1/logs`, the full URL including the path. It accepts audit records only, so leave traces and metrics on the node's collector. The address is used **as it is**: it needs `http://` or `https://` in front (`collector:4318` does not work), and without a path the records go to `/`. While the address doesn't answer, up to 100,000 records or 64 MiB wait in snowplow and are sent again. `$(HOST_IP)` is not expanded here. Empty means not set. Through the installer: `componentValues.snowplow.env.OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`. |
| `OTEL_TRACES_SAMPLER` | `"parentbased_always_on"` | **#1013** (Diego's ruling 2026-10-30). The platform API SLIs (availability, p95) are **counts** over snowplow's `Server` spans, so every request's span is kept: a root span (no `traceparent`) is always sampled and a span with a parent follows the parent's `sampled` flag. Behind the agent gateway (samples 100%, propagates `sampled=1`) that is 100% of requests. Once the gateway samples at its edge (installer#402), a request it drops arrives with `sampled=0` and gets **no** snowplow span; the remedies are in `internal/tracing/tracing.go` (SAMPLING). Installer override: `componentValues.snowplow.env.OTEL_TRACES_SAMPLER`. Replaces the 1.12.4 default `traceidratio` 0.05. |
| `OTEL_TRACES_SAMPLER_ARG` | unset | Ratio read only by the ratio samplers (`traceidratio`, `parentbased_traceidratio`). `parentbased_always_on` takes none. Setting `OTEL_TRACES_SAMPLER` back to a ratio sampler **without** this gives 100% (the SDK default ratio is 1.0). |
| `OTEL_LOGS_ENABLED` | `"false"` | OTLP log export (audit events). Off by default. The node's collector stores audit records sent over OTLP logs from otel-collector-daemonset 0.1.13 on, by default. With an older chart, leave the export off. Snowplow's ordinary log lines are not part of it: they stay stdout → filelog; since 1.12.4 every `*Context` record carries a top-level `trace_id` (the OTel id — distinct from the pre-existing `traceId` shortid). |
| `URL_AUTHN` / `URL_SELF` | authn / snowplow in-cluster service URLs | The prewarm-seed loopback-auth pair: exchange the projected SA token at authn, append the JWT only on exact-`URL_SELF` loopback calls. |
| `TARGET_TOKENS` (chart value `targetTokens`) | unset (`[]`) | The services that get a token made out to them from a stage with `exportJwt: true`: a list of `address` and `audience`. See [target-tokens.md](../go/snowplow/howto/target-tokens.md). |
| `CORS_ALLOWED_ORIGINS` (chart value `cors.allowedOrigins`) | `"*"` | The same list, separated by commas. Spaces around a comma don't count; unset or empty is `*`. `env.CORS_ALLOWED_ORIGINS` is refused by the chart. |
| `SERVICEACCOUNT_TOKEN_PATH` | `/var/run/secrets/krateo.io/serviceaccount/token` | Where the projected (audience=`authn`) token is mounted. |
| `JQ_MODULES_PATH` | `/jq-modules` | Custom jq modules, mounted from the chart's `jq-custom-modules` ConfigMap. |
| `BLIZZARD` | `"false"` | Extra-verbose output dump (`main.go` `-blizzard` flag). |

The binary reads more env vars than the chart sets by default (`PORT` — default `8081`;
`AUTHN_NAMESPACE`; the fine-grained cache back-out knobs; the prewarm-engine gates).
Anything the process should see goes in `env.*`; for the full operator view of what
each knob does at scale (sizing, probe philosophy, incident table) read
[operating.md](../go/snowplow/howto/operating.md), and for the per-subsystem semantics
the deep dives under
[`go/snowplow/docs/architecture/`](../go/snowplow/docs/architecture/).

## The allowed origins

A browser lets a page read an answer from another origin (scheme, host and port) only if the answer allows it. By default
snowplow allows every origin, but not together with the person's cookies. With `cors.allowedOrigins` only the pages of
the listed origins can read the answers:

```yaml
cors:
  allowedOrigins:
    - https://portal.example.com
    - https://portal.example.com:8443
```

Write each origin as a browser sends it:

- `http://` or `https://` and the host, in lower case; an IP address in its usual short form, an IPv6 address in
  brackets (`http://[::1]:3000`), and a name with other letters in its `xn--` form;
- the port only if it isn't the usual one: no `:443` with `https`, no `:80` with `http`;
- nothing after that: no path, and no `/` at the end;
- `*` means every origin and can only stand alone. An empty list means the same. There are no patterns such as
  `https://*.example.com`.

Anything else is refused, with a message that names the entry: when the chart is rendered, and when snowplow starts, which
then ends with an error.

What a list changes:

- List the portal's own origin if the portal calls snowplow at another address than its own. Pages at the same address as
  snowplow don't need an entry, and neither does anything that isn't a browser: a request without an `Origin` header is
  answered as before. snowplow refuses no request because of its origin; the browser keeps the answer from the page.
- A page of a listed origin can also send the session cookie and read the answer: snowplow sends
  `Access-Control-Allow-Credentials` to listed origins only, never with `*`. So a page at another address that uses the
  session cookie needs an entry. The routes that take the cookie are `/refreshes`, `/telemetry/v1/traces` and, for people
  with its grant, `/debug/*`. This is meant for the portal: list only origins whose pages may see what the person who is
  signed in may see. Whether the browser sends the cookie at all also depends on the cookie's `SameSite` setting.
- Every answer has `Vary: Origin`, with or without a list, so a cache in between keeps the answers of different origins
  apart.
- If a gateway in front of snowplow has a CORS policy of its own, that policy decides: it answers the preflights and can
  replace snowplow's headers. Give it the same origins, and if a page at another address uses the session cookie, let the
  gateway allow credentials for them too: only with a list, never with `*`.

## Running two copies

The chart starts one copy. Two copies keep the portal working when the machine of one of them is lost. They need a gateway that sends each person always to the same copy.

**Why the gateway has to.** Each copy stores answers in its own memory, and a live stream (`/refreshes`) reports only the changes of the answers that the copy at its other end has stored. The keys of parts that depend on the person also differ between copies. With requests spread at random, a page can miss a change, open its stream again and again, and show something older than before.

**The rule.** With agentgateway it is a session affinity on the token, set on the snowplow Service, so that it covers every route to it:

```yaml
apiVersion: agentgateway.dev/v1alpha1
kind: AgentgatewayPolicy
metadata:
  name: snowplow-same-copy
  namespace: <namespace of snowplow>
spec:
  targetRefs:
    - group: ""
      kind: Service
      name: snowplow
  backend:
    sessionAffinity:
      source: request.headers["authorization"]
    tcp:
      keepalive:
        time: 15s
        interval: 5s
        retries: 3
```

- The token is the same for a person's requests and for the stream. After a new token a person can move to the other copy once.
- `keepalive` lets the gateway notice a copy that stops answering without closing its connections. Without it a live stream to a lost machine can stay open and silent for a long time.
- A request without a token has no fixed copy.
- Another gateway needs a rule that does the same. If it can't, run one copy.

**With the Krateo Installer** the Installer makes this rule beside snowplow's route, and refuses more than one copy where it can't make it. Two copies need the Installer version that makes this rule; without it people can see older data again. Without the Installer, apply the rule above yourself before you ask for the second copy.

**Then ask for the copies** with `replicaCount: 2`. With more than one copy (with autoscaling on: `autoscaling.minReplicas`) the chart also renders:

- a PodDisruptionBudget with `maxUnavailable: 1`, so that draining machines doesn't take both copies at once;
- a preference for different machines and zones (a preferred pod anti-affinity on `kubernetes.io/hostname` and `topology.kubernetes.io/zone`). It is a wish, not a condition: with one machine both copies run on it, and losing it stops both. Nodes without a zone label are still kept apart by machine. If you set `affinity` yourself, yours replaces it, all of it. To make it a condition, set a required pod anti-affinity there; an update then needs a machine more for the new copy.

With one copy the chart renders neither. Autoscaling that starts from one copy (`autoscaling.minReplicas: 1`, the default) gets neither the budget nor the preference, also while it runs several: set `minReplicas` to 2. Each change of the number of copies moves people, so prefer a fixed `replicaCount`.

**What happens when a copy is lost.** The other copy keeps serving its own people. The people of the lost one get failed requests until Kubernetes takes it out of the Service; then their pages reconnect to the other copy and are loaded again, and what only they had opened is computed anew. Each copy must be able to carry everybody. When the new copy is ready, some people move to it, and their pages open the stream again.

**What stays different from one copy, also with the rule.** The rule acts at the gateway: a caller in the cluster that uses the Service directly can get either copy. After a right is taken away or a sign-in ends, one copy can refuse a moment before the other. After a write to a service outside the cluster, only the copy that wrote forgets the responses it kept of that service; the other can still give one to other people, where the read accepts an older response.

**What each copy costs.** Its own memory and CPU, with the full `resources.requests` of one copy, its own watches on the API server, and its own work: each copy prepares and renews the prepared answers by itself. Only what people open is divided between the two. Two copies do not halve the work.

## The CRDs chart

`snowplow-crds` ([`helm/snowplow-crds/`](../helm/snowplow-crds/)) has no configuration:
it installs the `RESTAction` CRD ([api](./api.md)). It is deliberately **not** a
dependency of the app chart, so CRD ownership stays with its own release.
