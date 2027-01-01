---
type: Runbook
title: Operating snowplow
description: Operator runbook for the snowplow Helm deployment — probe contract, GOMEMLIMIT/GOGC tuning at 50K scale, cache on/off semantics, observability surface and the incident table.
resource: snowplow
tags:
  - snowplow
  - runbook
  - operations
  - tuning
  - observability
timestamp: 2026-08-06T00:00:00Z
---

# Operating snowplow

The operator runbook: deploy, tune at scale, and diagnose incidents. For the
internals behind these knobs see the architecture deep-dives:
[caching](../docs/architecture/caching.md),
[prewarm](../docs/architecture/prewarm.md),
[observability](../docs/architecture/observability.md).

---

## Deploy

snowplow ships as a Helm chart from this repo (`helm/snowplow`, published as
`oci://ghcr.io/krateo-platformops/charts/snowplow`). The chart's
defaults are pre-sized for cache-enabled operation at 50K-composition scale; the
load-bearing values are below. The container takes **no direct `env:` array** —
every value goes through the chart-managed `snowplow` ConfigMap and is consumed
via `envFrom` (`values.yaml`, `env:` block).

Minimum the chart needs:

- a reachable authn JWKS endpoint (`jwt.jwksUrl`, empty by default → derived from
  `URL_AUTHN`) — the RS256 verification keys are fetched from there and cached, so no
  key Secret is mounted;
- `CACHE_ENABLED=true` (chart default) to run the cache path;
- resources sized for the informer + in-process cache (chart default
  `limits: 8Gi / 4 cpu`, `requests: 4Gi / 2 cpu`).

The chart also picks up an external `snowplow-api-override` ConfigMap via
`extraEnvFrom` (optional) so the portal blueprint can layer config without
re-templating the chart.

### The chart ⇄ binary probe contract

On the **1.0.x ship line the binary serves everything on one port** — `PORT`
(default `8081`, the `--port` flag in `main.go`), including `/health`, `/readyz`,
`/debug/vars`, and `/debug/pprof/*` (all on the same mux — the `/debug/*` block
is registered by `registerDebugRoutes` in `debug_routes.go`).
There is **no `PROBE_PORT`** and no second listener; a prototype probe-port
split lived only on the abandoned 0.25.x line and is not in the current binary.
So all three probes target the single `http` port.

Because that one port is what the chart publishes (`service.type: LoadBalancer`),
**as of 1.12.3 every `/debug/*` route requires a JWT** — see
[the debug surface is authenticated](#the-debug-surface-is-authenticated) below.
`/health` and `/readyz` stay anonymous: the kubelet presents no credentials, so
gating them would fail every probe. Every other route requires a
sign-in, except `GET /call` where an install switches the public identity on.

| Probe | Path | Meaning |
|---|---|---|
| `startupProbe` | `/health` | binary is up and serving (binds early, before prewarm) |
| `livenessProbe` | `/health` | always `200 {"status":"alive"}` — a still-warming pod is alive and must NOT be restarted (`internal/handlers/health.go`) |
| `readinessProbe` | `/readyz` | `200` once `Phase1Done` flips — informer sync **plus** the per-cohort prewarm seed complete (or its ~8min backstop; 1.5.29 prewarm-gated readiness, see `helm/snowplow/values.yaml`); `503 {"status":"warming"}` until then (`internal/handlers/readyz.go`) |

The chart thresholds are **deliberately widened** beyond the k8s defaults
(`timeout 1s / failure 3 / period 10s` ≈ a 30s window). Defaults are too tight for
a 50K-scale cold start, so the chart sets:

- `startupProbe`: `failureThreshold 36 × periodSeconds 10` = up to 6 minutes for
  image pull / scheduler latency before the binary must answer `/health`.
- `livenessProbe`: `failureThreshold 6 × periodSeconds 10` = ~60s window (vs 30s)
  so a transient hiccup doesn't restart a healthy pod.
- `progressDeadlineSeconds: 1200` — a safety net for the cold first-LIST at 50K
  (informer initial LIST/WATCH can take minutes under apiserver load).

---

## Tuning at scale

### `GOMEMLIMIT` — set it BELOW the container memory limit

This is the single most important tuning rule. `GOMEMLIMIT` makes the Go runtime
back-pressure via aggressive GC *before* it grows past the limit. If
`GOMEMLIMIT ≥ container memory limit`, the runtime never sees pressure and Linux
**OOM-kills the pod** instead — the documented cause of past 8Gi OOM incidents.

Chart default: `GOMEMLIMIT: 7GiB` under an `8Gi` container limit (~1GiB headroom).
If you change the memory limit, move `GOMEMLIMIT` with it, always strictly below.

### `GOGC`

Chart default `GOGC: "50"` (vs the Go default 100): trades ~1% CPU for a tighter
heap. Lower it for more memory headroom, raise it to spend less CPU on GC.

### CPU / memory sizing

The chart's CPU and memory values are defaults, not a sizing for a given number of
compositions or users. No valid load test shows yet that they are enough for 50,000
compositions and 1,000 users, so measure with your own load. The `8Gi` limit is
contingent on `GOMEMLIMIT` being set correctly (above). Treat a new lower limit
as unproven until validated under Phase-6 load.

### Probe thresholds

Already widened by default (above). If you scale further or run on a slower
apiserver, raise `startupProbe.failureThreshold` and `progressDeadlineSeconds`
rather than narrowing liveness.

### `CACHE_ENABLED` — a transparent fallback, not a degraded mode

`CACHE_ENABLED=false` (`cache.Disabled()`, `internal/cache/cache.go` — only
`"true"`, `"1"`, `"yes"` enable; anything else, including unset, disables) turns off
all three cache tiers. The result is **the same data, same UI, same RBAC — only
slower**: every read goes straight to the apiserver under the user's own token,
and RBAC is enforced inline by the apiserver. It is a correctness-equivalent
fallback, safe to flip if you suspect a cache bug; it is not a reduced-capability
mode. (`CACHE_ENABLED` is the single master gate; the fine-grained back-out knobs
`RESOLVED_CACHE_ENABLED` and `WIDGET_CONTENT_L1_ENABLED` exist only for narrow
rollbacks — see the flag notes at the top of `internal/cache/cache.go`.
`RESOLVED_CACHE_APISTAGE_ENABLED` is **retired**: the api-stage L1 is implicit
under `RESOLVED_CACHE_ENABLED`, setting the old name changes nothing and the
binary warns once about it — see `internal/cache/retired_flags.go` and
[ADR 0004](../docs/adr/0004-cache-is-provisional-and-removable.md).)

Under cache-off, most `snowplow_*` expvars are **absent** from `/debug/vars`
(registered behind an `if cache.Disabled() { return }` init) — absent is expected,
not a defect. See the [observability](../docs/architecture/observability.md)
cache-off contract.

---

## Observability

Everything is on the single `http` port (mux registrations in `debug_routes.go`):

- **`GET /debug/vars`** — expvars (lazy `expvar.Func`, zero per-`/call` cost).
  Full enumeration in [observability.md](../docs/architecture/observability.md).
- **structured `slog`** events on stdout — stable dotted message strings.
- **`GET /debug/pprof/*`** — heap / CPU / goroutine profiles.
- **`GET /debug/servable`** — per-GVR servability snapshot.
- **`GET /debug/apistage`** — resolved-cache entry metadata (never bodies).
- **`GET /debug/refreshes`** — aggregate live-refresh broadcaster counters.

### The debug surface is authenticated AND authorized

**Since 1.12.3 every route above returns `401` without a valid Krateo JWT.**
Before then only `/debug/refreshes` was gated (#69) and the rest were readable
by anyone who could reach the Service — which, with the chart's default
`service.type: LoadBalancer`, means anyone who could reach the load balancer.

The first gate is `middleware.DebugAuth`: a stateless RS256 validation of any
authn-issued token, read from an `Authorization: Bearer` header **or** the
session cookie. It reads the apiserver only while memory can't tell whether the
sign-in still stands (below). A token issued before the
person's sign-in was ended is refused too (`401`, cause `SessionEnded`, #1934),
from the Secrets in memory. A moment on the Secret that can't be read refuses
the person too (`snowplow_sign_in_refusals`, `sign-in-unreadable`); if it is
repaired while snowplow's watch on the Secrets is broken, the person stays
refused until the watch recovers, which it does by itself with the next successful list,
or about a minute later if no Secret changed meanwhile (#1959).

While snowplow can't tell from memory whether a sign-in still stands, this
surface asks the apiserver about the caller, as `/call` does, and answers `503`
with `Retry-After` only if that fails too. `/refreshes` and the browser telemetry
intake answer that `503` at once, so pages work but don't update by themselves.
It ends without a restart as soon as the Secrets in `AUTHN_NAMESPACE` have been
read once. `/readyz` does not depend on it, so the pod stays ready.

**Watch `snowplow_sign_in_unknown_total`** (OTLP, and `/debug/vars`): it should stay
at 0. A few counts around a pod's start end by themselves. If it keeps climbing, it
is one of three cases that don't, and the lines of that pod's start say which:

| case | the start says | what to do |
|---|---|---|
| snowplow's ServiceAccount may not `list` the Secrets in `AUTHN_NAMESPACE` (the default chart grants it) | `cache.secrets.watch.broken`, with the apiserver's reason | grant `get`, `list` and `watch`; snowplow keeps trying, so no restart is needed |
| the client for the Secrets can't be built | `cache: StartSecretsInformer failed` | repair what the line names, then restart the pod |
| there is no watcher: snowplow has no in-cluster configuration, or the cache's own start failed | a `cache:` line that ends in `staying on apiserver branch` | repair what the line names, then restart the pod |

`/debug/*` can answer `503` as well, always in the third case; so read the counter
on OTLP.

**Since #1362 a valid JWT is not enough: the identity must also hold an RBAC
grant.** Several of these routes report metadata about every identity's cache
entries (`/debug/apistage`, `/debug/reconcile`, `/debug/deps`) or about objects
the caller's own RBAC may forbid (`/debug/store`). `middleware.DebugAuthz`
therefore authorizes each request as a Kubernetes non-resource request: verb =
the lowercase HTTP method, path = the request path, for the JWT's username and
groups. It is the same in-process evaluator as every other snowplow RBAC check,
so with the cache on there is still no apiserver read. The grant is:

```yaml
rules:
- nonResourceURLs: ["/debug/*"]
  verbs: ["get", "post"]   # post only for POST /debug/shadow-parity
```

The chart ships it as the ClusterRole `<fullname>-debug-<namespace>` and binds
it to **no one**, because the chart has no admin group to bind it to. Bind it
to your operators:

```bash
kubectl create clusterrolebinding snowplow-debug-operators \
  --clusterrole=snowplow-debug-krateo-system --group=<your-operator-group>
```

Any identity bound to `cluster-admin` already holds it (`nonResourceURLs:
["*"]`). Without the grant → **`403`** (`forbidden: User "<u>" cannot get path
"/debug/vars"`). If the authorization cannot be decided → **`503`**, with the
reason named in the message. During the boot window before the RBAC snapshot is
published it is `rbac_snapshot_not_built` (#1368: that includes `pprof/goroutine`). With `CACHE_ENABLED=false` it is
**always** `review_unavailable`: the cache-off authorizer is the caller's own
SelfSubjectAccessReview, which needs the `<user>-clientconfig` endpoint this
route never reads. It fails closed and never answers `200`.

```bash
TOKEN=$(curl -su "$USER:$PASS" http://authn:8082/basic/login | jq -r .accessToken)

curl -H "Authorization: Bearer $TOKEN" http://pod:8081/debug/vars
curl -H "Authorization: Bearer $TOKEN" http://pod:8081/debug/servable

# go tool pprof cannot set a request header, so fetch the profile first.
curl -H "Authorization: Bearer $TOKEN" http://pod:8081/debug/pprof/heap -o heap.pprof
go tool pprof -http=: heap.pprof
```

Expired or missing token → `401`; a token in the query string is **not**
accepted (it would leak into logs and referrers).

#### Known limitation — the debug surface is unavailable when authn is down

`DebugAuth` maps `jwtutil.ErrKeyUnavailable` to **`503`**
(`internal/handlers/middleware/refreshauth.go:124-127`). So if authn is down or
its JWKS endpoint is unreachable, snowplow cannot verify any token and the
**entire** `/debug/*` surface returns `503` — including `/debug/pprof/goroutine`,
which is exactly what you want during that incident. `/health` and `/readyz` are
unaffected (still anonymous), so the probes and the pod's lifecycle are fine; you
simply lose the diagnostics while the outage lasts.

A `503` here means "snowplow could not fetch the verification key", not "your
credentials are wrong" — do not go hunting for a token problem. (A token signed
with a key authn has stopped publishing is the opposite case: a `401` with the
cause `KeyNotPublished`, since plumbing v1.36.0.)

There is no break-glass path today, and a `kubectl exec` into the pod is **not**
one: the gate sits on the mux, not on the network path, so a loopback `curl` from
inside the container gets the same `503`. The follow-up under consideration is to
bind the debug mux to localhost so `kubectl port-forward` always reaches it
regardless of authn's state, or failing that a static operator token.

The Phase 6 bench harness presents this token automatically: `login_all()`
parks the first JWT it obtains, which is `admin`'s (`admin` is in group
`admins`, bound to cluster-admin, so it holds the grant), and the expvar readers
send it. For a probe-only invocation that never logs in, export
`SNOWPLOW_DEBUG_TOKEN` with a token that holds the grant. The S6 acceptance
harness (`bench/accept1126.py`) reads /debug ONLY with `SNOWPLOW_DEBUG_TOKEN`,
an operator token, and refuses at preflight without it. Its measured requests
stay on the unprivileged `HARNESS_USER`.

What "healthy and warm" looks like:

- `snowplow_prewarm_complete.done == 1`; `/readyz` is `200`.
- `snowplow_dispatch_l1_lookups` shows a high `hit_total/(hit+miss)` ratio.
- The customer `call-*` cells of `snowplow_apiserver_fallthrough_cells` have plateaued (not steadily climbing). Read those cells, not the bare `snowplow_apiserver_fallthrough_total`: **since 1.12.60 (#988) the refresher has a scope**, so its genuine fall-throughs are cells under `path="refresher"` and keep adding to the total for as long as the refresher re-resolves. Exclude `path="refresher"` (and the `boot-prewarm-*` paths) before judging warmth. **Since 1.12.4 this counts only reads that genuinely reached the apiserver** — in-process cache hits (`resolver-plurals-hit` etc.) moved to `snowplow_cache_diagnostic_total`. On the krateo-057 reference corpus the lifetime value drops **936,320 → 107,795** (customer-scope **22,015 ≈ 2.9/min**, the rest prewarm-scope); the drop is the reclassification, not a regression, and the diagnostic total should dwarf it ~8:1.
- `snowplow_assertion_violations_total == 0`,
  `snowplow_phase1_seed_operational_fail_total == 0`,
  `snowplow_bindings_by_gvr_delta_skipped_non_typed == 0`.
- `snowplow_refresher_queue_depth` and `snowplow_prewarm_engine_pending_depth`
  near 0.

---

## Incident runbook

| Symptom | Check this first | Likely cause |
|---|---|---|
| **OOM-kill** (pod `OOMKilled`, restart) | container memory limit vs `GOMEMLIMIT` env; `curl -H "Authorization: Bearer $TOKEN" http://pod:8081/debug/pprof/heap -o heap.pprof && go tool pprof heap.pprof` | `GOMEMLIMIT ≥ container limit` so the runtime never back-pressured (set it below); or genuine working-set growth → raise the limit *and* `GOMEMLIMIT` together. |
| **Restart loop** | which probe is failing (`kubectl describe pod`); `/health` 200? `/readyz`? | liveness killing a *warming* pod = probe too tight (widen `startupProbe`/`progressDeadlineSeconds`); `/health` not answering at all = process wedged → goroutine dump `curl -H "Authorization: Bearer $TOKEN" '/debug/pprof/goroutine?debug=2'`. |
| **Stale content** (an object changed, UI didn't) | `snowplow_refresher_queue_depth` + `snowplow_refresher_completed_total`; `snowplow_refresher_dropped_total` / `..._failed_total` | dirty-mark only *enqueues* a re-resolve (stale-while-revalidate by design); a wedged/back-pressured refresher leaves stale content until TTL. A climbing `queue_depth` with flat `completed_total` = workers stuck. A store that is too small (`cache.memory.full`) can leave an open page as it was: its answer was evicted, and could not be stored again while other open pages use more. Raise the settings the line names. |
| **Convergence timeout** (a `/call` hangs, client gets HTTP 0) | cache on/off?; the customer `call-*` cells of `snowplow_apiserver_fallthrough_cells` climbing? (1.12.4: genuine apiserver reads only — compare the customer-scope `path` cells, reference ≈ 2.9/min on 057; since 1.12.60 the total also carries the refresher's `path="refresher"` cells, which climb with refresh work, so do not read the bare total; the ~8x larger `snowplow_cache_diagnostic_total` is in-process hits and is NOT a fallthrough) CPU profile `/debug/pprof/profile` (bearer required) | under cache-OFF, heavy compute can approach the 300s `WriteTimeout` at 50K (`writeTimeout`, `main.go`) — turn cache on. Under cache-ON, sustained fallthrough = prewarm not covering the live mix (check `snowplow_dispatch_l1_lookups` hit ratio + `snowplow_prewarm_engine_pending_depth`). |
| **Everything hits the apiserver** (no cache serving) | `CACHE_ENABLED`; `snowplow_plurals_registered_gvrs.count`; `snowplow_apiserver_fallthrough_cells`; `snowplow_informer_servable` (1.12.4) | cache disabled, or an informer not yet `HasSynced` (`informer_servable.servable < registered`), or a specific GVR/reason — the per-cell breakdown attributes it. Since 1.12.4 `resolver-plurals-hit` lives in `snowplow_cache_diagnostic_cells`, not here: a hit is **not** a fallthrough. |
| **403 for a resource the user expects** | `snowplow_rbac_publish_seq` (did a snapshot publish?); cache on/off | cache-on RBAC degrades-to-deny if the in-process snapshot isn't built yet — `seq == 0` means no snapshot (pre-readiness or cache-off). Confirm the RoleBinding exists and a snapshot has published. |
| **Upstream looks broken, not snowplow** | `snowplow_upstream_controller_health` | an auto-discovered controller crash-looping / zero-ready endpoints, or a `Fail`-policy webhook on it (`snowplow_upstream_webhook_failurepolicy`) explaining apiserver write hangs. |

Pair each expvar with its `slog` companion event (e.g.
`snowplow_apiserver_fallthrough_total` ↔ `apiserver_fallthrough` (genuine apiserver reads only since 1.12.4); `snowplow_cache_diagnostic_total` ↔ the same `apiserver_fallthrough` DEBUG echo for the four in-process reasons (`resolver-plurals-hit`, `resolver-plurals-miss`, `widget-content-hit`, `widget-content-miss-per-user-fallback`);
`snowplow_assertion_violations_total` ↔ `cache.read_paths_scoped.violation`) — see
[observability.md](../docs/architecture/observability.md) for the full table.
