---
type: Log
title: snowplow — log
description: Curated chronological history — notable changes, decisions and incidents; release notes stay in GitHub Releases.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [history]
timestamp: 2026-08-06T00:00:00Z
---

# Log

Curated history, newest first. Durable decisions live in
[`go/snowplow/docs/adr/`](../go/snowplow/docs/adr/); the append-only engineering
ship-log is [`go/snowplow/docs/notes/`](../go/snowplow/docs/notes/) (point-in-time,
not authoritative).

This file is generated. To add an entry, write one fragment
`go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md` (issue `0` if none; it starts with its
`## <date> — <title>` line) and run `bash go/snowplow/scripts/gen_log.sh`; never edit this file by
hand, so two PRs never touch the same lines. CI runs `scripts/check_log_generated.sh`. Order is newest
first: date, then issue number.

## 2026-11-29 — dirty marks and the events behind them, by GVR (#1659)

A change in refresh load could not be traced to the resource that caused it: no dirty-mark series carried the GVR.
`snowplow_deps_dirty_mark_events_by_gvr_total{gvr}` and `snowplow_deps_dirty_mark_marks_by_gvr_total{gvr}` now count,
at the point where a watch event becomes marks, the events that marked at least one key and the keys marked, by the GVR of
the changed object (a fan-out is `marks / events`). The label is the GVR alone. The series set is the watched-GVR set plus one
closed bucket `__other__` for an unwatched or unknown GVR. `/debug/vars` shows the same rows under
`by_gvr`, replacing the old marks-only map. The hot path stays lock-free.

## 2026-11-29 — the cohort and learned-class seed derive a request's identity as /call does (#1644)

The seed folded and rendered a widget under an identity no browser reads. Its UserInfo carried
`system:authenticated`, a group authn never issues (neither the certificate nor the JWT holds a `system:` group), so a
widget declaring `identityContext: [groups]`, and an inline-GET parent, were keyed and rendered under
`[g, system:authenticated]` while the request folds `[g]`: the seeded cell was never found. Now the seed's UserInfo is
the credential's own username and groups, and one materialiser (`widgets.IdentityExtras`) turns it into the key fold and
the template on both paths. `system:authenticated` is added only where RBAC is evaluated: `rbac.EvaluateRBAC` reads
`rbac.EvaluationGroups`, which gives a seed run as a group representative (no username; marked with
`rbac.WithGroupRepresentative`) the apiserver's implicit group. Verdicts are unchanged on both paths and the request path
is untouched. A group representative has no username, so it cannot produce the cell of a widget whose key folds one
(`identityContext: [username]`, an inline-embedding parent): the seed now skips it, counted as
`snowplow_prewarm_resolve_skipped_total{site="widget_seed",reason="needs_username"}`, instead of storing a cell under a key no
member reads. The #1643 key-parity pins for these shapes flip to equal.

## 2026-11-29 — a widget refresh records the cell's declarative dep edges (#1642)

The refresher re-resolved a widget cell (`resolveWidgetForRefresh`) without recording its
declarative dependency edges (the `status.resourcesRefs` targets and the apiRef
RESTAction), which the cold fill, the boot seed and the content walker all record after
their Put. `status.resourcesRefs` is a function of the data: when a refresh made the
ref set GROW (a new row the user may see, expanded by `resourcesRefsTemplate`), the new
target got no edge, and a later change to it never marked the cell. The cell stayed
current only for the targets present at its cold fill, until it was evicted or expired.
This affected every widget with a growing ref set, not only UAF ones. The refresh now
records those edges from the resolved object, before the write (a write that is then
declined leaves them to `ReleaseUnstored`). A source-level guard
(`widget_dep_recording_sites_guard_test.go`) fails if a function that resolves a widget
neither records them nor is listed with the reason it owns no cell. Found while
verifying that UAF cells are marked by a listed-object change (they are: the RA cell,
the widget cell and a `resourcesRefsTemplate` target), now pinned by tests that drive
the production cold fill and refresh paths.

## 2026-11-29 — a CRD update replaces the audit-detail path registry entries (#1632)

The #603 audit-detail path registry kept the entry of a CRD version that a CRD update
dropped or set `served: false`, until the CRD was deleted. A CRD add or update now makes
the CRD's entries exactly the versions the new object serves, published as one atomic
snapshot swap, so a reader sees the old set or the new one, never a mix. Reads stay
lock-free. Not a privacy leak (a stale schema only named schema-declared keys).

## 2026-11-29 — a cold serve names its cause on the response (#1265)

A customer /call served cold now says why: `X-Snowplow-Serve-Cause` (exposed through CORS) carries
the closed cause token beside `X-Snowplow-Serve-Outcome`, set exactly when the outcome is `cold`, and the span
carries it as `snowplow.serve.cold_cause`. `no_cell` is retired: the store records, at the decision that
removes or refuses a cell (a bounded absence ledger, never an unbounded map), why a key has none, so the
cause is `never_stored`, `declined`, `evicted` or `stale_input_resolve`, not a guess. For `expired_ttl` /
`evicted_maxage` the cell's age and TTL class (`store`, `uaf_override`, `other_override`) are recorded as a
bucketed histogram and as span attributes. `first_for_identity` is not provided (it needs an unbounded set).
Attribution only: what is served and cached is unchanged.

## 2026-11-29 — every log line says which driver produced it (#1260)

Resolve-path WARN and ERROR lines fire on the request path and on background drivers, and
did not say which. Every record now carries a top-level `work_origin`: `customer`,
`refresher`, `cohort-seed`, `prewarm-engine-boot`, `prewarm-path`, `d2-stale-replace`,
`background`, or `unknown` when the context carries no marker. It is stamped once at each
driver's root, through the markers that already exist, and added by the log decorator the way
`trace_id` is, so no call site changed. The resolve span's `source` folds the same value.
Additive: a record that had no field gains one (the no-span byte-identity tests now expect
`work_origin`). Unblocks observability OTEL-14.

## 2026-11-29 — BEHAVIOUR CHANGE: a widgetDataTemplate expression with no output omits its key

A `widgetDataTemplate` entry whose jq produces no output (`empty`, a `select` that
rejects, `.x // empty`) used to be written as the empty string `""`, because
`jqutil.Eval` returns `""` for zero outputs and the value was then inferred from that
text. It now assigns nothing: the key stays as the static `widgetData` has it, usually
absent. `null` still assigns `null` and an actual `""` result still assigns `""`; a
multi-output expression keeps its previous behaviour. This gives a template a way to omit
an optional widgetData key (the Alert's `rowsFold`, which previously needed two widgets).

Compatibility audit before the change: no expression in the portal chart (main, equal to
release 1.8.237; 810 rendered widgetDataTemplate entries across the 19 charts) and none in
this repo's fixtures can produce no output, so nothing renders differently today. The
rule is documented in `go/snowplow/howto/widgets.md`.

## 2026-11-28 — #603: a resolve that read an untracked input never narrows a list edge

The list-interest commit (shadow) narrowed an edge whenever its own stage was informer-served
and the JQ read set was provable, without looking at the RESTAction's other stages. A stage whose
input the dependency graph does not cover (an `endpointRef` call to an external or other-cluster
endpoint, a read served from the shared external fetch, a write, a bare discovery GET, a GVR
with no informer) makes the cell's output not a function of its tracked inputs, so "this event
cannot change the cell" is false for every edge of that resolve. Such a resolve now commits All
for every list edge, with the new closed `why=untracked_stage` on
`snowplow_deps_interest_verdict_total`.

"Tracked" is defined by coverage: a call is tracked iff it recorded a dependency edge on a GVR
whose informer is registered and the stage targets this cluster, whoever dialled it. A
fall-through GET of a watched GVR is therefore tracked (its own edge still widens as
`not_informer_served`). One decision per key: every resolve under an L1 key (a widget's apiRefs,
their RESTActions, nested resolves) and every edge that reaches it by replay (a memo hit, a slice
of the shared full-list cell) is collected in a scope installed where the key is established
(`cache.WithL1KeyContext`). Until the key's terminal accepted Put every edge is pending, which reads
as all; at the Put the scope decides them together, narrowing an edge only when nothing under the key
read an untracked input. A replayed edge's producer state is an input to that decision, never copied
through, and a key that never reaches a Put narrows nothing. A re-resolve of the key (a spec
edit, a refresher pass, a concurrent `/call`) resets a narrowed edge to pending when it records it;
only the last computation to start narrows it again, at its own Put. See the file doc of
`go/snowplow/internal/resolvers/restactions/api/narrow.go`.

## 2026-11-28 — #603 audit: every would_change case is now classifiable

The shadow audit's `deps.list_narrow.would_change` line carried only the key hash, the two
digests and the sizes, so 52,883 lines over 7 days could not be told apart. It now also carries
the cell (class, dispatched CR and `namespace/name`), the avoided edges, the trigger GVRs with the
field paths that differed between the old and new object, and the first differing JSON path of the
body. Paths only, never values, bodies or identity, and an object key is named only if a schema
snowplow holds declares it (otherwise `[*]`); every list is bounded and says when it was cut
([observability](../go/snowplow/docs/architecture/observability.md), "Key `slog` events"). No
behaviour change: the shadow still marks exactly as before.

## 2026-11-28 — the GET /rbac 422 reason tokens get a machine-readable contract

core-provider switches on `unresolved[].reason` and wants the switch exhaustive, but the
closed set lived in an `internal` package (not importable from another module) and was
restated by hand in the swagger comment and the design doc. It is now published as
[`go/snowplow/api/rbac/unresolved-reasons.json`](../go/snowplow/api/rbac/unresolved-reasons.json)
(token, one-line meaning, `retryable`), generated from the const block with `go generate`
and pinned to it, the swagger `enums` tag and the swagger comment by guard tests in both
directions. No version field: a client pins the file by snowplow tag. `retryable` is true
only for `discoveryFailed`.

## 2026-08-06 — adopted the Krateo Documentation Standard (pilot repo)

This bundle: root `docs/` + `examples/` + thin README. The README's eight doc links had
been broken since the monorepo fold (targets moved under `go/snowplow/howto/`); the
install/operating docs still prescribed pre-migration chart and image locations — all
re-grounded in the current release reality. The deep corpus under `go/snowplow/`
(architecture, ADRs, how-tos) deliberately stays code-adjacent; this bundle maps into it.

## 2026-08-03 — 1.9.0: the monorepo fold

The separate chart repo was collapsed into `helm/` (one version line: image + both
charts ship from one tag) and the app moved into `go/snowplow/`; Go module identity
migrated to `github.com/krateo-platformops/snowplow`; CI moved to the org's shared
reusable workflows (multi-arch image build, Go checks + CRD-drift guard, security).
Lesson paid for en route: the first fold release was tagged `v1.8.0` — the `v` prefix
matches no release workflow trigger, so it shipped nothing; `1.9.0` (plain semver) is
the release that followed. Tag without `v`, always ([release](./release.md)).

## 2026-07-22/30 — 1.7.14 → 1.7.20: RBAC-correctness and boot-budget hardening

The #118 arc folded a per-user RBAC sub-generation into the resolved cache key (stale
RBAC reads could no longer serve a pre-rebinding entry), with role-rule coverage and
key-version bumps; the prewarm seed's boot budget was re-traced and raised
(`PHASE1_TIMEOUT_SECONDS=900`) so the cohort seed stops starving on large boots; boot
resume learned to reuse the discovery snapshot; an extensive feature-coverage test
suite (Waves 1+2) landed alongside.

## 2026-07-02 — 1.5.29: prewarm-gated readiness (zero-gap deploys)

`/readyz` now flips on **prewarm-complete**, not mere informer sync, and the chart
pairs it with `maxUnavailable: 0` / `maxSurge: 1` — on a rolling deploy the old warm
pod serves all traffic until the new pod is warm. Companion: the prewarm seed's
loopback auth (#57) — a projected `audience=authn` ServiceAccount token exchanged at
authn — which is why the chart hard-requires the authn CRD at install time
([usage](./usage.md)).

## 2026-06 — the cache invariants settle

The per-binding-UID L1 keying invariant ("never cohort-only" — a six-revert
retrospective), the identity-free content key with serve-time user filtering, and the
provisionality contract (`CACHE_ENABLED=false` = transparent fallback) were fixed as
ADRs 0002–0004 after the May/June cache campaign. They are the load-bearing rules every
change is reviewed against ([overview](./overview.md)).
