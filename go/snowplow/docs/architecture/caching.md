---
type: Architecture
title: snowplow — caching (the three-tier cache)
description: The read-path cache that lets /call serve resolved RESTAction/Widget JSON without re-hitting the apiserver — L3 informer, L1 resolved-entry store, dispatcher seam, keying, invalidation, invariants.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [cache, l1, informer, keying, invalidation]
timestamp: 2026-08-06T00:00:00Z
---

# Caching architecture — the three-tier cache

> **Audience:** snowplow maintainers.
> **Scope:** the read-path cache that lets `/call` serve resolved `RESTAction` / `Widget`
> JSON without re-hitting the apiserver on every request.
> **Status:** re-derived from the current tree (docs-standard, 2026-08-06). Anchors are
> `file` + function names; where a prior revision of this doc disagreed with the code, the
> code won.

Snowplow stacks three caches in the request path. They are layered, not alternatives:

- **L3 — informer cache** (`internal/cache/watcher.go`): an in-process Kubernetes informer
  store. Resolvers read raw cluster objects from here instead of the apiserver.
- **L1 — resolved-entry cache** (`internal/cache/resolved.go`): a bounded LRU of the
  *already-resolved, pre-encoded JSON* a `/call` returns. A hit skips the whole resolver.
- **Dispatcher cache seam** (`internal/handlers/dispatchers/`): the request-handler logic that
  computes the L1 key, consults L1, and on a miss resolves + populates it. This is the "tier"
  where keying, the RBAC gate ordering, and the widget two-key fast-path live; the *store* it
  uses is L1.

The whole stack is gated behind one master toggle, `CACHE_ENABLED`
(`internal/cache/cache.go` `Disabled()`). With it off, all three tiers vanish and every read goes
straight to the apiserver — same data, same UI, same RBAC, just slower (see *Invariants*).

---

## 1. Data flow

```
                         GET /call?resource=widgets&name=…&extras={…}
                                         │
                                         ▼
                    ┌──────────────────────────────────────────────┐
                    │  DISPATCHER SEAM  (handlers/dispatchers/)      │
                    │  widgets.go / restactions.go                   │
                    │                                                │
                    │  1. fetch dispatched CR (objects → L3)         │
                    │  2. EvaluateRBAC gate  (cache=on only)         │ checkDispatchRBAC
                    │     ── deny → 403, never cached ───────────────│
                    │  3. compute L1 key + consult L1                │
                    └──────────────────────────────────────────────┘
                                         │
        ┌────────────────────────────────┼─────────────────────────────────┐
        │ WIDGET fast-path (widgets.go)   │                                  │
        │                                 │                                  │
   (a) widgetContent key  ──hit──▶ gateWidgetEnvelope (re-stamp `allowed`)   │
       identity-FREE               ──▶ write per-user body, return           │
       (gvr,ns,name,page,extras)                                             │
            │ miss / RBAC-sensitive widget → fall through                    │
            ▼                                                                │
   (b) widgets key (per-binding  ──hit──▶ write RawJSON, return              │
       UID + RBAC sub-gen)                                                   │
            │ miss                                                           │
        ────┴────────────────────────────────────────────────────────────┐ │
                                         │ (restactions: single per-binding key)
                                         ▼                                  │
                    ┌──────────────────────────────────────────────┐       │
                    │  L1  ResolvedCacheStore  (resolved.go)         │◀──────┘
                    │  Get(key) → (*ResolvedEntry, bool)             │
                    └──────────────────────────────────────────────┘
                                         │ miss
                                         ▼
                    ┌──────────────────────────────────────────────┐
                    │  RESOLVER  (resolvers/…)                       │
                    │  reads cluster objects from ──────────────────┼──▶ L3 informer
                    │                                                │   GetObject / ListObjects
                    │  records dep edges as it reads (WithL1Key)     │   Deps().Record / RecordList
                    └──────────────────────────────────────────────┘
                                         │
                                         ▼
                    encode once → write to response
                    → L1.Put(key, entry)  + Deps().Record(self-edge)
                       (Put gated — see §4 step 4)

  ── invalidation (async, informer event → DepTracker) ────────────────────────
     L3 informer event ──▶ depEventHandlers ──▶ enqueue (gvr, ns, name)   [1.12.6 C1]
       dep-event worker ──▶ probeObjectState (informer indexer, tri-state)
         EXISTS  → dirty-mark deps (refresher re-resolve), never evict
         ABSENT  → evict self-entry, dirty-mark deps
         UNKNOWN → requeue ×maxRefreshRequeues, then degrade to a dirty-mark
     L1 commit    ──▶ cache.PublishRefresh(key) → /refreshes SSE subscribers
```

---

## 2. L3 — the informer cache (`watcher.go`)

`ResourceWatcher` (`internal/cache/watcher.go` `NewResourceWatcher`) owns a
`dynamicinformer.DynamicSharedInformerFactory` plus a per-GVR map of `GenericInformer`s.
Resolvers do not call the apiserver directly; they call:

- `GetObject(gvr, ns, name)` — in `modeInformer` it reads
  `gi.Informer().GetIndexer().GetByKey(...)` — an in-memory map lookup, no network. In
  `modePassthrough` (cache off) it falls back to a live `rw.dyn.Resource(gvr).Get` apiserver
  call.
- `ListObjects(gvr, ns)` — `modeInformer` materialises the namespace partition from the indexer
  (`listFromIndexer`); `modePassthrough` issues a fresh paged apiserver LIST
  (`listPassthrough`) with **no** in-process caching.

A LIST that asks for one name (`fieldSelector=metadata.name=<x>`) is looked up (`indexerPartition`,
`slotsNamed`): with a namespace in the path it is the one object with that key, without one the objects
that a second index of every informer, on `metadata.name`, holds for the name. Either way it is one
read of the store, which touches the objects of that name only. The rest of the selector is then applied as for every
other list. The index takes memory for every object. On a cluster-wide path,
`metadata.name` together with `metadata.namespace` is not answered from the informer: the API server
refuses `metadata.namespace` for kinds without a namespace, and the path does not say which kind it
is. Put the namespace in the path instead (`/namespaces/<ns>/...`).

The mode split is the L3 half of the toggle invariant: same `GetObject`/`ListObjects` surface,
two backing implementations chosen once at construction. `NewResourceWatcher` logs
`"CACHE_ENABLED=false — typed-RBAC + informer cache + L1 ALL disabled"` and sets
`informer.get_list_path=apiserver` when the toggle is off.

Every serve from L3 is additionally guarded by the **servability assertion**
(`internal/cache/serve_assert.go`): an authoritative cache hit about to be served from a
not-synced / watch-broken informer trips `serve_requires_servable` (P1) rather than serving
silently stale data.

Each informer also registers DepTracker event handlers (`depEventHandlers`) so cluster
mutations drive L1 invalidation (§5).

---

## 3. L1 — the resolved-entry cache (`resolved.go`)

`ResolvedCacheStore` is a single-mutex bounded LRU: a `container/list` for recency order + a
`map[string]*list.Element` index, with three caps — `maxEntries`, `maxBytes`, `ttl` — plus a
separate *pinned* resident byte budget (`maxResidentBytes`) for expensive prewarmed entries that
LRU pressure must not evict.

The value is a `ResolvedEntry`: pre-encoded `RawJSON` bytes ready to write, a `CreatedAt` for
TTL, the canonical `Inputs *ResolvedKeyInputs` the refresher re-resolves from, and an optional
per-entry `TTLOverride` (see §3.4). Storing the *encoded* form (not the live object) keeps the
hit path race-free — readers get an immutable `[]byte`.

- `Get`: index lookup; a TTL-expired entry is dropped and counted as a miss in the same call; a
  hit moves the element to the LRU front. The effective TTL is
  `min(entry.TTLOverride, store.ttl)` when an override is set.
- `Put`: stamps `CreatedAt`, computes the entry byte cost, resolves final pin status under the
  mutex (a `Pinned` entry that does not fit the resident budget is demoted to transient), then
  inserts and evicts the LRU tail until under caps.
- **Memory eviction spares watched cells** (#1887, `watched_cells.go`): a tail cell an open
  `/refreshes` stream is armed on moves to the front and the next one is looked at. While fewer keys
  are watched than the store holds cells, no watched cell goes. From there on one can: to a customer's write,
  if everybody watching it watches more cells than the writer (the written one included), and its pages are told. Without such
  a cell the write is served and not stored, and carries no refresh key. Known limits near that
  threshold (extra builds; keys without a cell count too) are listed in the file. Below it the store
  takes no lock of the hub (`refreshBroadcaster.watched`).

### 3.1 Key structure — `ComputeKey`

`ComputeKey(in ResolvedKeyInputs) string` (`resolved.go`) is a hex-encoded SHA-256 over a
versioned, NUL-delimited byte stream. The fields folded in, in order:

1. `resolvedKeyVersion` salt — currently **`"v6"`** (`resolved.go`). Bumping it rotates the
   entire key space on a rolling restart so no stale-shape entry ever serves as a hit. The
   lineage is documented on the constant: v4 = per-binding `BindingUID` replaced the per-cohort
   `BindingSetHash`; v5 = `RBACSubGen` folded in (#118 (c)); v6 = the sub-gen bump moved from
   RBAC-delta-time to snapshot-publish-time (#118 (c)-v2).
2. `CacheEntryClass` — the entry-class discriminant, one of `"restactions"`, `"widgets"`,
   `"apistage"`, `"widgetContent"`, `"raFullList"`. The string *values* are load-bearing
   (hashed into the key + used as refresher registry keys).
3. The dispatched object's `Group / Version / Resource / Namespace / Name`.
4. **Identity** — the `BindingUID` and `RBACSubGen` fields are mechanically hashed for *every
   class except* `widgetContent`, but what they carry is per-class:
   - `restactions` / `widgets` — **two live terms**, stamped at dispatch by
     `dispatchCacheLookupKey` (`helpers.go` — the only `RBACSubGen` stamping site in the tree):
     `BindingUID`, the first-match binding that authorised this layer's GET (§3.2), and
     `RBACSubGen`, the requesting identity's per-subject RBAC **sub-generation**
     (`cache.RBACSubGenForSubject` over the user + groups + SA counters). A grant/revoke that
     touches this user's own bindings bumps a subject counter at snapshot publish
     (`rbac_subgen_pending.go`) → the term changes → cold miss → fresh resolve + fresh UAF
     refilter. Blast radius is herd-proportional (only subjects whose own bindings changed),
     which is why this replaced a global RBAC generation. The seed writes `RBACSubGen==0`
     (a warm-miss perf gap for a moved-sub-gen subject, not an authz bug — de-scoped as
     seed-reachability work).
   - `raFullList` — identity-bound via **`BindingUID` only**. Its single key source
     (`seedFullListRAKey`, `resolvers/widgets/apiref/ra_full_list.go` → `RAFullListKeyInputs`,
     `cache/ra_full_list_slice.go`) never sets `RBACSubGen`, so every `raFullList` cell hashes
     `RBACSubGen==0` on Put *and* Get — the sub-gen term is folded as a constant, semantically
     inert. These cells rotate only when the `BindingUID` itself changes; there is no
     grant/revoke sub-gen rotation for this class.
   - `apistage` — **identity-free content cells**: `contentKeyInputs`
     (`resolvers/restactions/api/apistage.go`) never sets either field, so both fold as
     empty/zero constants and the cell is identity-invariant. It is populated SA-maximal and
     RBAC-narrowed per request at serve time, fail-closed (the ADR 0003 pattern).
5. `PerPage` / `Page`.
6. `Stage` — only for `apistage` entries; written with a `0x01` sentinel and skipped when empty
   so non-apistage keys hash byte-identically across the field's introduction.
7. `Extras` — canonicalised via `canonicaliseExtras`: a recursively sorted-key JSON surrogate,
   so two requests with the same extras content but different map iteration order produce the
   same key, and distinct extras produce distinct entries. On marshal failure it falls back to a
   deterministic `fmt.Sprintf("%v", …)`. **Which request extras are allowed to reach the key at
   all is governed by the F6 allowlist** (§3.5).

Fields carried on `Inputs` but **excluded from `ComputeKey`**:
`RepresentativeUsername` / `RepresentativeGroups` (the refresher's re-resolve identity — two
members of the same equivalence class must not shift the cell's identity) and `HasUAF` (a
bookkeeping bit that re-stamps the UAF short-TTL on refresher re-Puts, §3.4).

### 3.2 The two widget L1 keys

A widget `/call` can hit L1 by two different keys, tried in order in `widgets.go`:

1. **Identity-free content key** (`CacheEntryClassWidgetContent`). Built by
   `dispatchWidgetContentKey` (`helpers.go`) with `Username`/`Groups` left zero; `ComputeKey`
   skips the identity fold for this class. So admin and a narrow-RBAC user hit the **same
   cell**, keyed only on `(gvr, ns, name, perPage, page, extras)`. The stored body is a *shell*
   with SA-evaluated `status.resourcesRefs.items[].allowed` flags; it is **never served
   verbatim** — on hit, `gateWidgetEnvelope` (`widget_content.go`) re-stamps every `allowed`
   flag under the request's own identity before the body is written. This path is skipped for
   RBAC-sensitive apiRef widgets (those whose `status.widgetData` is RBAC-narrowed and would
   leak the SA-maximal aggregate) — `isRBACSensitiveApiRefWidget`.

2. **Per-binding key** (`CacheEntryClass=="widgets"`). Built by `dispatchCacheLookupKey`
   (`helpers.go`), which calls `rbac.EvaluateRBAC` to derive the **`BindingUID`** of the
   first-match binding that authorised this layer's GET, reads the subject's `RBACSubGen`, and
   folds both into the key. Two users granted by the *same* binding (at the same sub-gen) share
   one cell; a deny or error fails closed to `bindingUID=""` — and an empty-`BindingUID` cell is
   **neither served nor written** on the dispatch path (`serveFromCacheEligible`, the #95
   cross-identity-leak closure; see §6.3). RESTActions use only this per-binding path.

The widget fast-path falls from (1) to (2) to a full resolve on successive misses. The
`BindingUID` derivation site of record is `cache.BindingUIDFromCRB` / `BindingUIDFromRB` in
`match_subject.go`; prefixes `"C:<uid>"` / `"R:<ns>/<uid>"` keep ClusterRoleBinding and
RoleBinding UIDs from aliasing and carry namespace scope into the identifier.

**`perPage` and `page` are in these keys only when the result can depend on them** (#1334,
`used_pagination.go`; RESTActions too). A request's paging reaches a calculation only as the
key `slice` of the data its jq reads. `widgets.OwnTextsReadPaging` and `api.RESTActionReadsPaging`
answer from the stored spec, once per object in memory (`cache/spec_answer.go`): yes when a template names `slice`, when a jq uses its input in a
way `jqsupport.RootKeys` doesn't follow, when a RESTAction has no `spec.filter` (its result is
all the data), when a stage has `resolve: true` or a reference `inline: true` (what they
resolve gets the same paging), and when the widget's RESTAction isn't in memory. Otherwise the
request is keyed **and** resolved as one without paging, so all its pages share one cell. The
handlers, the walk, the seeds, the first-login lane and `/refreshes` decide with the same
function. The key's format is unchanged.

### 3.3 Value-dedup

Dedup here is **cell-sharing by equivalence class**, not byte-interning:

- *Across users*: per-binding keying means every user authorised by the same binding resolves to
  byte-identical output and lands on one cell — the per-user-keyed-never-cohort invariant
  satisfied at binding granularity.
- *Across pages*: the `raFullList` class caches the RA's full unpaginated result with
  `PerPage/Page` forced to 0; every paginated `/call` differing only in slice shares that one
  cell and the page is applied as a cheap Go-slice at serve time (`ra_full_list_slice.go`).
  Widgets feeding the same RA under the same binding share the same cell — the chokepoint
  dedupe across widgets.
- *Across cohorts (widgets)*: the identity-free content cell collapses all cohorts onto one
  stored shell, re-personalised at serve time (§3.2).

### 3.4 Per-entry TTL overrides

Two mechanisms shorten (never lengthen) an entry's lifetime via `TTLOverride`; the effective
TTL is always `min(override, store TTL)`:

- **Catalog-unservable backstop (#36)** — `CATALOG_UNSERVABLE_TTL_SECONDS`, stamped on an
  apistage cell stored while its GVR informer is not servable.
- **UAF cells carry no override (#1651).** A cell whose RESTAction declares a
  `userAccessFilter` (or whose resolve ran a refilter) carries `Inputs.HasUAF`, which selects no
  TTL: the cell lives the standard store lifetime and is kept warm like any identity-bound cell.
  The interim #118 (d) 300 s cap (`UAF_RESOLVED_TTL_SECONDS`) and its keep-warm exclusion are
  removed because every way the cell can go stale is covered without a clock: a binding grant or
  revoke bumps the per-subject sub-generation (§3.1); a Role/ClusterRole rule change bumps it for
  every subject bound to the role, in the same publish (`rbac_role_rotation.go`); a
  listed-object change dirties the cell (edge-3 recorder + `recordWidgetDeps`, also on refresh,
  #1642); a role edit before the bindings index is ready is rotated once at ready (#682, the
  boot window). Only cells whose `TTLOverride` IS their freshness mechanism (this catalog backstop
  and the external-widget TTL below) are excluded from proactive keep-warm: a refresh would reset
  `CreatedAt` and extend the very bound.
- **External-widget bounded-TTL (opt-in)** — see §4 step 4 and `external_ttl.go`.

(A further mechanism, the `PARTIAL_RESULT_TTL_SECONDS` bounded Put of a partial-with-errors
body, was retired in 1.12.6 C9. It was default-off and never enabled on any deployment; a
partial body is exactly the content §5.3 and the lifetime bound below exist to keep out of L1.
The env var is now a retired flag: setting it to anything but `0` logs a startup WARN.)

**Bounded lifetime (1.12.6, `RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS`, default `"86400"`).** The
TTL above is measured from `CreatedAt`, which *every* `Put` resets — a refresher re-Put or a
keep-warm sweep included — so an entry the event pipeline keeps re-Putting never expires, and a
wrong refresh (a stale body, a missed dep edge) is served for the life of the pod. Nothing in
the pipeline can catch a mistake the pipeline itself made; a lifetime bound measured from the
**first** `Put` can. `ResolvedEntry.BornAt` is set on the first `Put` under a key and
**inherited** by every replace-in-place `Put`; `Get` evicts an entry older than the max age
(`evict_max_age_total`, distinct from `evict_ttl_total`) and the request that hit it re-resolves
from scratch. It is a backstop, not a refresh cadence: at the default every L1 cell is
guaranteed one from-scratch resolve per day, and the eviction lands on a customer request path
only when that cell was not otherwise re-resolved in 24 h. `"0"` disables. Arms:
`resolved_max_entry_age_test.go` (G1 is RED on 1.12.5: a key re-Put every 400 ms under a 1 s
bound is still evicted).

**The incremental LIST content cell is under neither bound (#882 F1, owner ruling).** An
apistage LIST content cell anchored in incremental mode (`internal/cache/list_cell.go`, #854)
changes its body by applying informer deltas, never by a `Put`, so its `CreatedAt` and `BornAt`
say nothing about its freshness. While it is anchored, neither the store TTL nor the max entry
age applies to it (`itemExpiredLocked`; the read-independent reaper skips it too): it leaves
only through its own unanchor signals — a servability-epoch move, a lost-event signal, a
type-level event, a comparator divergence, a refused or replaced `Put`, a `DELETE` — or byte /
entry-count pressure (LRU). For this cell the from-scratch comparator pass (read-driven, run by
the refresher) **replaces** the 24 h max-age rebuild above and the #378 re-mint that keeps it
off a customer path: there is no timer. Before #882 the 3600 s TTL removed a correct 50K list
cell an hour after it was built while edits flowed, and every reader then re-filled it (the
run-15 OOM). Once a cell unanchors it is a plain entry again and both bounds apply from its
original clocks. Arm: `list_cell_882_test.go` F1a (1 s TTL and max age, 5 s of events: still
served, zero new dispatches, body equal to a full fill).

**One fill per incremental list, whatever the edit rate (#882 F2).** A LIST fill that can
anchor registers its cell *before* it lists the informer (`cache.BeginListCell`), so every edit
during the fill is recorded in the cell's pending set. The anchor (`ListCellFill.Anchor`) pairs
the envelope with a second, decode-free listing key by key: a key whose bytes differ because an
edit landed during the fill — pending, or still on its way to the dep hook — is taken from the
informer (decoded once) instead of aborting the anchor; pending is drained before the cell is
first published. The fill flight (`apistage_fill_flight.go`) admits every LIST reader to such a
flight even when its list moved since the flight began, and serves it the cell brought up to its
own sequence (`Snapshot(entry seq)`). GET-by-name and lists that cannot anchor keep the #710
epoch join rule. Arms: `apistage_fill_herd_710_integration_test.go` (32 readers, one edit per
ms: one dispatch, one parse, every body holds every edit up to its reader's entry) and
`list_cell_882_test.go` F2c (edits during the fill: `anchor_raced` stays 0).

---

## 4. The dispatcher seam (`handlers/dispatchers/`)

`/call` routes to a per-kind handler from the `dispatchers.All()` registry (`dispatchers.go`).
The handler (`restactions.go`, `widgets.go`) is where the cache is *consulted* — the ordering
here is load-bearing:

1. Fetch + convert the dispatched CR (reads L3).
2. **EvaluateRBAC gate runs BEFORE the L1 lookup** (`checkDispatchRBAC`) so a cache hit can
   never short-circuit the permission check. Cache-off skips this in-process gate because the
   per-user apiserver fetch enforces RBAC inline.
3. Compute key + `Get` — but only when `serveFromCacheEligible(inputs)` holds (a non-empty
   `BindingUID`; the #95 guard). On hit, `writeResolvedJSON(entry.RawJSON)` and return.
4. On miss: attach `WithL1KeyContext(ctx, cacheKey)` so the resolver records dep edges against
   this key as it reads L3; attach a `StageErrorSink` and an `ExternalTouchedSink`; resolve;
   encode once; serve; then **Put only when every gate passes**. The sink-derived gates are
   ONE verdict, `cache.PutGateVerdict` (`put_verdict.go`). The TYPE and the COMPILER enforce it:
   every exported `ResolvedEntry` write takes the verdict and stores nothing unless it allows the
   Put (`put_gated.go`; `PutRAFullList(IfGen)` too); the ungated store methods are unexported, so
   no other package can reach one; the one exported write without a verdict, `PutContentIfGen`,
   writes only a GET-only content cell (an `apistage` entry under the key its own inputs compute).
   Mark sites read `Permanent()`, and a verdict cannot be forged (only `PutGateVerdict` makes one;
   the zero value admits nothing). A verdict over sinks that were not ALL installed (an empty
   `PutGateSinks{}`, a field left out) is `unobserved`: it admits nothing and is not permanent.
   The decline reason only picks the log line and the counter.
   `scripts/check_resolved_entry_put_sites.sh` fails a write reached around the verdict through
   any receiver in the dispatchers or apiref packages, and, inside the cache package, an ungated
   store call outside a function that takes the verdict and returns on `!v.Store()` first. Its
   closed set, first match wins:
   - **declared write** (permanent, `declared_write`) — a RESTAction that declares a write-verb
     stage is never stored, whether or not this resolve sent it (#903 F1): every `/call` runs it,
     and the background marks it and stops re-resolving it. A write in a RESTAction that a
     `resolve: true` stage reaches, also through others or through a widget's `apiRef`, counts as its
     own (#943, `api/nested_write.go`): the resolve looks it up in the informers before its first
     stage, records an edge on every object it looked at, and takes what it cannot know (a templated
     `path`, an object that is missing or not readable) for a write. An object whose type is known
     not to be installed (#1882) can't write: the cell depends on what would install the type, and is
     judged again then. Known means that no watched CRD serves the version under that name, plural or
     singular in any case (`cache.NameStateOf`), and that nothing else can serve it: the in-process read
     finds an installed widget type by its singular too. Each version that a path names is looked at
     for itself. A declared write is its own input, never counted as an external touch;
   - **requester identity** (permanent, `requester_identity`) — the body holds the caller's own
     username or groups and the key does not fold them: a RESTAction stage (`resolve: true`)
     resolves a widget that declares `spec.identityContext` (#1795). The cell is shared by every
     caller with the same permissions, so it is never stored, and the same goes for a widget
     whose `apiRef` is such a RESTAction. An inline-embedding parent is not declined: its key
     folds the username and groups. Not counted as an external touch either;
   - **stage error** (`stage_error`; permanent only beside a genuine external touch) — a
     partial-with-errors body is served (200) but never persisted, so transient item failures
     self-heal on the next resolve. A body whose every stage error is certain
     (#681 `DenialOnly`) is stored: a per-identity definite answer, or a read of this
     cluster, on a stage with `continueOnError`, that snowplow did not send because its
     rendered path is invalid. That path is a function of the definition, the extras (in the
     key) and what the earlier stages read (dependency edges), so a change of any of them
     refreshes the cell or gives another key. A write, a jq error and a read of a named
     endpoint are never certain (`refusalIsCertain`), and in a `raFullList` cell, whose key
     leaves the page out, no refused read is;
   - **external touch** (permanent, `external_touched`) — a resolve that reached a genuine
     external endpoint (`httpFetchAllowingNonJSON`, ADR 0006) has **no dep edge to invalidate
     it**, so the Put is declined and every `/call` re-fetches live (`external_touched_sink.go`).
     The refresher does not even ask a third party (a server that a RESTAction names with
     `endpointRef`, inside the cluster or not, on the endpoint's own credential, no requester
     bearer): it could not store the answer (`api/refresh_not_asked.go`). The touch is recorded as
     if it had asked. So the prior cell goes at once, whatever that server would say, the open
     page is told, and the next read asks the server and arms nothing (or gets the kept response,
     where its `Cache-Control` says so: below).
     *Exception:* a widget annotated `krateo.io/external-cache-ttl-seconds: <n>` opts into a
     bounded-staleness Put with `TTLOverride = min(n, 120s)` (`external_ttl.go`) — general
     opt-in, no hardcoded widget names; it applies to this reason ALONE, never to a declared
     write or a stage error (#915), and only when every touch carried nothing of the requester
     (#1221): a named endpoint's own credential, with no requester bearer. A stage dialled as
     the requester, `exportJwt` and the self-loopback all stay declined, even beside a
     third-party stage.
     A stored answer isn't ended by a write, so the annotation doesn't belong on a widget that
     shows what a person has just changed.
     The service's *response* is kept (`api/external_response_kept.go`), under the exact request
     and the version of the endpoint's Secret, within the byte budget of the conversion memo, for
     one hour at most, or until the service refuses that Secret or a write with it goes through
     this copy of snowplow. Only a `/call` whose `Cache-Control` says `max-stale` (use it at once) or
     `stale-if-error` (use it when the service fails) gets one; `Age` then says how old it is, and
     that answer is not stored. An annotated widget is the exception: a `max-stale` read takes a
     response younger than the annotation as fresh and stores the answer for the rest of that time.
     A build that asks a service doesn't hold up a `max-stale` read of the same key, nor any
     read when its answer can't be shared: the call carries the token of who asks, or the
     answer is never stored (`build_flight.go`).

   A seed / refresher `SeedResolveMemo` hit (`apiref.Resolve`) replays the producing resolve's
   Put-gate inputs (`put_gate_effects.go`) onto the hitter's sinks, so a memo-served body gets
   exactly the verdict its producer got (#912 N1).

   The `raFullList` layer (`apiref/ra_full_list.go`) never runs a RESTAction a second time in
   one `/call` once that run declared a write (#942). Whether it did is read after the run:
   the RESTAction's own write stage AND a write in any RESTAction it resolves in-process
   (`resolve:true`) set the same runtime declared-write mark, which no check of the widget
   RESTAction's own spec can see. So first sight runs the page-keyed resolve FIRST and takes a
   permanent decline before the unpaginated one, serving the page it holds; every fall-back to
   `apiref.Resolve`'s page-keyed resolve after a run goes through one helper that refuses a run
   which declared a write (the `/call` gets an error rather than a second write);
   - `serveFromCacheEligible(inputs)` — never write the shared empty-`BindingUID` row from the
     dispatch path;
   - (retired, #1793) the F6 undeclared-extras quarantine. `widgets.Resolve` now drops every
     request extra the widget does not declare in `spec.keyExtras` before it resolves
     (`widgets.StripRequestExtras`, the same `FilterDeclaredKeyExtras` the key uses), so the
     request extras a widget resolves with equal the request-extras part of its key and the
     Put is never declined for them. The drop is counted by
     `snowplow_widget_request_extras_stripped_total{kind}`. Inline children receive the parent's
     already-stripped extras.
   Finally `Deps().Record(cacheKey, gvr, ns, name)` records the self-edge after
   `ensureWatcherInformerForGVR` guarantees the GVR's informer is wired, and
   `cache.PublishRefresh(key)` signals any `/refreshes` SSE subscriber of the committed entry.

The refresher hooks are registered once at startup (`dispatchers.go` `RegisterRefreshFunc` for
each class), all pointing at the shared `resolveAndPopulateL1` (`resolve_populate.go`), which
re-resolves an entry from its own `Inputs` and re-`Put`s — it only ever `Put`s, never `Get`s.

---

## 5. Invalidation (`deps.go`)

L1 entries are invalidated by L3 informer events flowing through `DepTracker` (`Deps()`). The
tracker holds a forward index (DepKey → set of L1 keys) and a reverse index (L1 key → set of
DepKeys). Dependencies are recorded at resolve time:

- `Record(l1Key, gvr, ns, name)` — exact-object edge.
- `RecordList(l1Key, gvr, ns)` — list-scope edge encoded as the `(gvr, ns, "*")` wildcard
  bucket.

**Since 1.12.6 C1 the action is derived from STATE, not from the event type.** All three
informer handlers enqueue the coordinate `(gvr, ns, name)` on one typed, deduplicating,
rate-limiting workqueue; a single worker probes the informer (`probeObjectState`, tri-state:
`EXISTS` / `ABSENT` / `UNKNOWN`) and calls `OnObjectEvent(gvr, ns, name, state)`, the one
decision site. `OnAdd`/`OnUpdate`/`OnDelete` survive only as shims over it for the test surface.
Duplicates are idempotent, reordering is harmless (a late DELETE after a same-name recreate finds
the object `EXISTS` and dirty-marks the correct fresh entry instead of evicting it), coalescing
is safe, and a lost event is recoverable by the next enqueue for the same coordinate. `UNKNOWN`
(informer torn down, not synced, watch broken, type unconfirmed, passthrough) means the indexer
is not authoritative: the coordinate is requeued with backoff on the refresher's
`maxRefreshRequeues` budget and, on exhaustion, degraded to a dirty-mark so the refresher's
re-fetch decides against the apiserver (a definite 404 takes the self-gone route and evicts at
the drop point — seconds; since #547 a 403, a 500, a timeout or a parse failure leaves the cell
resident and KNOWN-STALE after the budget: served and counted, revalidated on the next read under
the requester, re-enqueued by the next change — §5.3). It never means
"keep forever", and it never evicts by itself — that is what keeps a schema-relist teardown window
from evicting a whole GVR. The probe reads the watcher directly and never calls
`EnsureResourceType`, so it is not the inert `IsRegistered` conjunct 1.12.5 removed (different
predicate — `IsServable` is four conjuncts — different call site, deferral instead of verdict).
Evictions are applied before dirty-marks, so a panic in the refresh hook cannot lose a due
eviction. The ADD pre-sync gate stays ADD-only at the handler.

**A type that is not installed (#1882).** `cache.InstallStateOf` answers installed / not
installed / unknown from two watched objects, the CRD `<resource>.<group>` and the APIService
`<version>.<group>`, by the API server's own rule. The same answer serves a stage that reads the
type (`restactions/api/not_installed.go`), the registration of its informer (a type its CRD
serves is registered without asking the 30 s old list of groups) and the seed's classification
of a 404. "Not installed" is stored for an identity-bound key, with an edge on the type and
on what both objects say about it; "unknown" asks the API server and stores nothing. That edge is a
coordinate of its own (`installAnswerNS` as the namespace), apart from the object's: the informer's
handler compares each object's state before and after a write, and only a write that changes the
answer moves the coordinate (`installAnswerMoved`). An install writes the CRD three times and the
APIService twice, and refreshes such a page once for them, plus once when snowplow watches the type.
A page that reads or lists CRDs has the ordinary edge and is refreshed at every write.
Known gap: if the refresh at "names accepted" still gets a 404, "Established" does not start another
one; the "watched" event does. If that never comes (snowplow may not list the type, for example), the
page stays known-stale, and an open tab that reads nothing keeps "not installed" until another event
or a read of the page. A read gets the old page and starts a check
(#547). For a stage sent as the caller, that check takes the old page away. A stage with
`userAccessFilter` is sent by snowplow itself: if snowplow may not list the type, the check probably
fails too and the old page stays (by reading, no test covers it). A retry for the open tab is #1954.
A stage with `resolve: true` gets the same answer while the state is known and the caller may read the
type. Otherwise its in-process read has an answer of its own, `TypeNotInstalledError` (#1414), which
starts the watch of both types like any 404 and is not stored. The look ahead of #943 rests on the
name, not on the plural alone (`NameStateOf`), so such a page depends also on what the CRDs of the
group say in discovery (`groupAnswerNS`): a CRD of the group that is installed, deleted, or changed in
what discovery lists refreshes it. The names come from the watched CRDs. The discovery that snowplow
has read (`dynamic.ServedName`) is not asked: it is emptied when a CRD changes, until somebody reads
it again, can be from before an install, and has no event that would refresh the page. A path that
names an installed widget type by its singular counts as one that may write, so its page is computed at
every read. When the type arrives, such a page usually leaves the
store, because what the object would run is not known until snowplow has read it (#943); the next call
computes and stores it again. A widget's own read keeps `TypeNotInstalledError`.
"Unknown" for good are a core type and a missing type of a group and version that the API server serves
itself or that an extension API server serves: no watched object says when
one appears, so such an answer is computed at every read (#1825).
Side effect to know: once the CRD informer runs, a CRD that is created **or changed** makes
snowplow discover every type of its group and watch it. The informer's first list leaves no
fingerprint in the CRD bridge, so the first event of any CRD counts as a change: an operator
upgrade or a CA injection is enough.

**The discovery documents (#1896).** `/apis`, `/apis/<group>`, and `/apis/<group>/<version>` of a
group of CRDs are built from the same two watched types (`cache/discovery_answer.go`), by the API
server's own rule, for a stage that reads the plain form from this cluster
(`restactions/api/discovery_answer.go`). They are built and not copied: the API server makes its own
documents from its own watch, so a copy fetched after an event can be the one from before it. A page
that read one depends on a coordinate per group (`groupAnswerNS`), which moves when what the document
takes from an object changes; not at a change of an APIService's availability, a schema or a label.
A group nobody has is an answer too (404, stored). So is one whose CRD is written and whose
APIService is not yet: the API server writes one for every version a CRD serves, and its event
refreshes the page. `/apis/<group>` is sent as the caller, so it is answered only to one whom RBAC
allows the path. **Still open:** `/api`, `/api/v1` and the versions of built-in groups and of
extension API servers are asked with snowplow's own account and stored, as before, and nothing
refreshes them when their types change (#1825). A page stored before both informers have loaded has
its dependency already, and is refreshed when they have (#1787).

**The OpenAPI document of a group's version.** `/openapi/v3/apis/<group>/<version>` of a group of CRDs
is built from the watched CRDs too (`cache/openapi_answer.go`), with the API server's own builder
(`internal/crdopenapi`), for a stage that reads it as JSON and without a query
(`restactions/api/openapi_answer.go`). It is not fetched: the API server publishes it some time after
the CRD's event, and neither an ETag nor a condition says that a change is in it. Asked of the API server it
would go out as the caller, so it is answered only to one whom RBAC allows the path, like `/apis/<group>`. A page that
read one depends on two coordinates (`openAPIAnswerNS`): `<version>.<group>`, which moves when a write
of a CRD changes what the builder reads of that version, and `<group>`, for an event that can't say
which versions it changed (a deletion). A label, a status, a printer column and another version of the
group move neither. One copy of each document that a page asked for stays in memory, for everybody,
until a CRD of it changes. What comes from the CRDs is what the cluster has; the shared `io.k8s.*`
definitions and the query parameters of the paths are those of the Kubernetes version in `go.mod`.
When a CRD stops serving a version, the schema leaves this document at once, and the API server's own
when the CRD is deleted or the API server starts again. Read from the API server as the
caller, at every visit: built-in groups, extension API servers, the index `/openapi/v3`, `?hash=`, other
forms than JSON, any read before both informers have loaded, and every read in the browser build. A change
of one CRD builds the document of its whole version anew, at the next read.

**While the watch of CRDs or APIServices is broken**, snowplow can't say what `/apis/<group>` and the
OpenAPI documents are. A person's read that no stored answer serves is sent as that person. A
**renewal** of a stored answer (the refresher's, or the one a person's read of a known-stale answer starts)
sends nothing and fails (`restactions/api/not_known_now.go`): the stored answer stays with its key, is
retried while a page shows it, and says that it may be old by the rules of `failed_renewal.go`. The watch
counts as sound again at the confirmation pass after it has listed again (every 30 s), and the next retry
comes at most a minute later: it brings the page all changes at once. A person's live read
(`Cache-Control: no-cache`) and a prewarm seed compute the answer from the API server.

The **invalidation rules**, stated by state:

- **`EXISTS` (ADD / UPDATE / a stale DELETE for an object that is back) → dirty-mark only,
  never evict.** Every dependent L1 key is enqueued into the refresher for stale-while-revalidate.
  ADD is treated identically to UPDATE because a freshly-created object can satisfy a LIST-dep that
  previously resolved empty.
- **`ABSENT` (DELETE) → three-way classification** (the `OnDelete` shim maps to it):
  1. *self-representation* — the entry's own dispatched object is the deleted object →
     **EVICT** (the only authorised eviction trigger). Classified by `isSelfRepresentation`,
     which reads the entry's `Inputs` and compares GVR/ns/name.
  2. *LIST-dep* — matched via the `(gvr, ns, "*")` wildcard; the entry's own object still
     exists but a list member went away → **DIRTY-MARK**.
  3. *dependent-GET-dep* — matched via an exact bucket but the entry's own object is a
     *different* object (e.g. a widget GET-depending on a deleted RESTAction) → **DIRTY-MARK**.
  Buckets 2 and 3 take the identical action, so `OnDelete` only needs the self-vs-non-self
  split; it returns the evicted count and dirty-marks the rest. `isSelfRepresentation` fails
  conservatively to `false` when the store/entry/Inputs is missing — missing an eviction merely
  leaves a stale entry until TTL, whereas over-eviction is the regression the falsifier catches.

This is the precise statement of the rule: **DELETE evicts only the deleted object's own entry;
LIST-deps and dependent GET-deps are dirty-marked; ADD/UPDATE dirty-mark.** TTL is the outer
safety net for any change the dep tracker cannot see (external data being the structural case —
hence the external Put-decline in §4).

The tracker and the store are kept in lock-step: `Deps().SetStore(...)` wires the L1 store, and
every L1 eviction path (LRU/TTL/DELETE) calls `Deps().RemoveL1Key` so dep records never outlive
their entry.

**The records share the store's budget (#1884).** What the records of the stored entries weigh
counts in `RESOLVED_CACHE_MAX_BYTES` next to the bodies (`internal/cache/register_weight.go`).
When the budget is used up, a write evicts the least recently used entry whole, with all its
records. An entry that is over the limit on its own is not stored. Three kinds of records do not
count: those of a build under way, which it releases when it ends; those of pinned entries, where a
refresh takes out the ones its new answer does not have; and those of the marks of widgets and
RESTActions whose answer is never stored (it comes from an outside service, for example), which go
with their mark (`snowplow_prewarm_declined_external_marks`). `DEPS_MAX_RECORDS` is an optional
second limit on the number of records, with the same effect; unset (the default) or 0 there is
none.

**Which types are watched.** The first read of a type starts its informer. For a caller's request two
things are asked before that, in one place (`registerType`, `internal/cache/type_read.go`): may the
caller get or list anything of the type, as the RBAC rules in memory say, and does discovery list the
type? If not, no informer starts and, for the first, discovery isn't asked. A discovery that doesn't
answer is a no as well, and it is asked once. The read itself goes to the API server with the caller's
credential all the same. When the API server answers it, the type is registered then: that covers
another authorizer than RBAC, a type installed a moment ago, a discovery that failed, and a list
snowplow reads for every caller (`userAccessFilter`). A type that was registered when the read was
sent and is gone when the answer is there was removed in between, so that answer registers nothing: a
resolve still finds that nothing watches the type (#1883). A result stored meanwhile is marked once
the type is watched (#1787). While no RBAC rules are published yet, a type is registered as if the caller
may read it. Snowplow's own work, the walk, the seed, the refresher and the CRD events, asks neither.

### 5.1 The refresher's self-object 404 (1.12.5, #187)

An informer DELETE is not the only way snowplow learns an object is gone. A background refresh
re-fetches the entry's own CR before re-resolving it; when that re-fetch returns a **definite
apiserver 404**, the object is gone and the entry is the resolved representation of something
that no longer exists.

Since 1.12.5 the refresher **EVICTS at the DROP POINT**. `resolveOnceProd` wraps the 404 in the
`cache.ErrSelfObjectGone` sentinel (preserving the error text, so log greps are unchanged);
`resolveAndPopulateL1` returns it; `processNext` requeues as before, and only when the key
exhausts `maxRefreshRequeues` does it test the sentinel and call
`DepTracker.EvictSelfGone(key)` instead of dropping to TTL.

**The requeue budget is the bound, deliberately.** Five requeues is about 15.5 s of backoff at
the 500 ms/60 s defaults, so any window that clears inside it — a CRD re-registration, an
apiserver blip that happens to answer 404 — never reaches the eviction. Evicting on the *first*
404 would have no such bound.

**The type-absent case is not separately bound, and that is deliberate.** When a CRD itself is
gone the apiserver answers a genuine 404 for every object of that GVR, and all of them classify
as self-gone. A type-exists conjunct (`cache.Global().IsRegistered(gvr)`) was tried and
**removed**. It was inert where it mattered: `objects.Get`'s own not-servable branch calls
`EnsureResourceType(gvr)` **before** falling through to the apiserver, so the GVR is registered
again by the time the error is classified, and `EnsureResourceType` refuses only at **group**
granularity — a single deleted CRD whose group survives passes it. Where it was inert it was
worse than absent, because the next reader would trust it as a bound; and where it would have
bound (an entire group gone) the objects genuinely are gone, so it would have blocked a correct
eviction and stranded those entries to TTL. Do not re-add it. The `BCRD` arm pins the real
behaviour, with the `cache.lazy_register` line as the evidence.

The budget still covers the case that matters: a CRD re-registration that clears inside ~15.5 s
never evicts, and a type absent for longer than that has taken its objects with it. The cost is
bounded and worth stating — a deleted object is re-fetched up to six times over about 15 s
before its entry goes, so a 102-CR deletion batch costs on the order of 600 apiserver GETs,
spread by the refresher rate floor.

Two further bounds, each with its own arm
(`dispatchers/issue187_self_notfound_evict_test.go`, `cache/issue187_recreate_falsifier_test.go`):

- **Only a definite 404 takes the self-gone route.** A 403, a 500, a timeout or a parse
  failure never carries the sentinel and is never counted as a deletion. Until 1.12.5 such a
  key dropped to TTL with its stale body resident; since 1.12.6 a failure that exhausts the
  budget is evicted at the drop point too, behind the breaker of §5.3 — so an apiserver
  hiccup or an RBAC blip still cannot evict a slice of L1 at once.
- **Never a synthesised 404.** Under `cache.WithInformerOnlyReads`, `objects.Get` fabricates a
  NotFound without asking the apiserver; that means "absent from the indexer", not "deleted".
- **Only the self object, structurally.** The sentinel is wrapped at exactly one site — the
  re-fetch of the CR named by the entry's own `Inputs`, which runs before the resolver — and the
  gate is `errors.Is`, never string matching. An inner call's NotFound stays bucket 2/3: a child
  vanishing dirty-marks the parent, it never evicts it.

The eviction routes through the tracker, never `store.deleteForDep`, so `RemoveL1Key` clears
the dep edges alongside the store delete. It counts on **`evict_self_gone_total`, not
`evict_delete_total`**: the latter stays informer-DELETE-driven because it is the live
discriminator for a dead DELETE bridge (delete a throwaway CR and watch it move), and a folded
counter would move for two unrelated reasons.

This widens the set of authorised eviction *triggers* without widening the rule: a repeatedly
confirmed 404 on the entry's own object is a deletion observation, the same fact the informer
event carries, arriving by a different route.

Two operational notes from #187: the dep-event worker (1.12.5: the DELETE hand-off worker)
recovers **per event**, so one panicking event costs exactly one action rather than killing
invalidation process-wide; and the tracker's counters are published at `/debug/vars` under `snowplow_deps`
(see `docs/architecture/observability.md`), because at `LOG_LEVEL=warn` the old INFO-only
summary made "did invalidation stop?" unanswerable from a live pod.

### 5.2 The CRD schema-relist teardown window (1.12.5, #187)

`triggerCRDSchemaRelist` tears the per-GVR informer down (`RemoveResourceType` closes its stop
channel and purges its state, so anything in its DeltaFIFO or in flight is dropped with no
handler run) and builds a **fresh** informer. A fresh informer has an empty `knownObjects`, so
`DeltaFIFO.Replace()` has nothing to diff against and **synthesises no `Deleted` delta** for an
object that vanished before the new LIST. An object deleted inside that window therefore leaves
its self entry stranded with no future informer trigger.

Before #870 a CRD schema relist tore the informer down and registered a fresh one, so a delete
landing inside that window produced no DELETE; 1.12.5 contained it with a post-sync dirty-mark
re-fire and 1.12.6 C2 with a relist delta bridge. **#870 (1.12.60) removed the window itself:** a
schema change (and a store repair) builds the replacement beside the live informer and swaps it in
(`store_swap.go`). The live copy keeps watching, so a delete during the build is delivered by it;
and the swap delivers every key whose bytes changed against what the handlers last acted on —
including a delete the live copy missed — as an ordinary per-key event. The re-fire, the bridge and
their counters are deleted. the C3 **sampled reconcile audit** (`deps_reconcile.go`) is the safety net under the whole
pipeline: every `DEPS_RECONCILE_PERIOD_SECONDS` (30) it probes `DEPS_RECONCILE_SAMPLE` (512)
resident entries against the indexer and hands ABSENT ones to the dep-event worker.

**Coverage — the audit is a divergence detector, not a staleness bound.** With a random window
of 512 per tick against 100K resident entries, the expected first visit of a given entry is
≈ 1.6 h and 99 % coverage takes ≈ 900 ticks ≈ **7.5 h** — longer than the 3600 s TTL, so for
most entries the TTL still fires first. What the audit guarantees is that a lost DELETE shows
up as `reconcile_divergence_total > 0` (alertable) and that entries which keep being re-Put
(keep-warm cells, C4-suppressed keys) are eventually evicted; it does not bound how long a
stranded entry can be served. Raise `DEPS_RECONCILE_SAMPLE` for a tighter bound (O(sample)
under the store mutex per tick). Full arithmetic next to the counter rows in observability.md.

### 5.3 Terminal refresh semantics (1.12.6, #191; amended by #547)

**No refresh outcome may end in "forget the key and keep the entry".** Every path through the
refresher ends in exactly one of three states, all counted:

| Outcome | When | Counter |
|---|---|---|
| **re-Put** | the re-resolve succeeded | `completed_total`, `dirty_to_fresh_samples` |
| **evict** | the entry's basis is GONE: the self-object 404 (§5.1) at the drop point, a shared copy of a type that is gone (below), and every store removal | `self_notfound_evict_total` |
| **known-stale** (#547) | the refresh ended without an accepted re-Put: a decline (stage error, empty full, external / UAF / sensitive gate), a drop after `maxRefreshRequeues` (403, 500, timeout, parse failure, an apistage content call that is not servable), a suppressed skip | `dirty_ended_unfresh_{declined,dropped}`; served: `known_stale_served_total{reason}` |

**A CRD drops a version** (#1921). Its informer goes, then every answer that depends on it is marked, as for a
deleted CRD. A page that still names the version gets a 404 at its refresh, so it ends known-stale: visitors see
the last content, every visit asks again, and the TTL applies again, after which they see what the apiserver
says. Whatever a resolve stores after reading such a version is not tracked, since nobody watches it: it keeps
the TTL until the CRD serves the version again. The shared copies of its objects and lists leave the store: the
refresher drops them when their turn comes, without an attempt, and a fill that ends later stores none
(`gone_type.go`). The same holds for a deleted CRD. A type that is only missing (a refused LIST, a discovery that
failed or is incomplete), or that is back before the refresher's turn, keeps its copies and their retries.

**Known-stale.** The cell stays resident and its dirty stamp (`dirty_window.go`) is NOT erased: it
is converted to `{t0, stale: reason, seq}` and stays until an accepted write ends it or the cell
leaves the store. Known-stale means "the last refresh FAILED", not "the data moved since" (#884,
owner ruling F5). ANY accepted write ends it — the refresher (also when #375 remarks it), a demand
revalidation, a substrate read-through refill, a seed or keep-warm re-Put, the external-TTL widget
Put (an external widget whose RESTAction also reads Kubernetes carries the inner-call dep edge, so
it is marked too) (`endKnownStaleOnPut`, inside the write's critical section; a write with no #375
sink proves nothing and ends nothing). What happens to the WINDOW depends on the resolve's #375
`startSeq` against the stamp's `seq`: at or after the latest mark, the window closes (a dirty→fresh
sample); before it (a newer edit landed during the resolve), the window stays an ORDINARY open one
from the same t0 — served stale, counted on `stale_served_total`, never on
`known_stale_served_total` — and is handed to the refresher, which replaces it (#710
stale-then-replace). If that replacement fails, the cell is known-stale again. While a
refresh of the cell is in flight, a write ends the flag at once and the window when that refresh
settles: one that fails after a write whose resolve began at or after the latest mark closes it, as
at rest, and the refresher is not asked again. A mark after that write, or a write over it whose
resolve began earlier, keeps it open (`dirtyStamp.covered`). So does a write made from a known-stale
content cell (`StaleDerived`), which at rest closes the window. Before #884 a newer mark kept the cell
known-stale through the write: at ≥ 10 edits/s every resolve of a hot cell overlaps a mark, so the
state never ended and every customer read started a full re-resolve (bench run 15). Before #547 the stamp was deleted there,
so the cell looked exactly like a fresh one — every reload was a hit on a body the system knew
was stale, nothing re-validated it short of a later event or the TTL, and `stale_served_total`
went blind at the moment the user started seeing stale data (#547 trace). The serve path
(`known_stale.go`) then splits by the READER's role:

- a **top-level customer serve** of an identity-bound cell (widgets, restactions) still serves the
  body — zero cold navigations — counts it (`known_stale_served_total{reason=declined|dropped|
  suppressed|not_servable}`, bumped by the very hits that deliver the stale body, so it cannot
  read zero during the defect) and starts ONE singleflighted **demand revalidation** per
  (key, t0): the handler re-runs its own cold path on a detached copy of the request, under the
  requester's identity and own credential (the read known to work), bounded by the server's write
  deadline, never blocking the response (`dispatchers/demand_revalidate.go`). Its accepted
  write ends the known-stale state, settles the revalidation (no #740 rerun, #884) and publishes
  over SSE. If it fails, the body keeps being served and
  counted and the next read or change retries, and the viewer-gated chain while a page shows it (#740) — never an eviction (owner ruling, #547). A key
  suppressed because no refresh can replace its cell (unsupported kind, external-TTL cell, #1262)
  starts NO demand revalidation, and the skip is
  counted (`known_stale_revalidation_skipped_total`, team ruling);
  a read that finds a revalidation slot (background or demand) already held is ABSORBED into that
  attempt and earns it ONE rerun if it settles still known-stale with no accepted write — the slot stays claimed across the
  rerun, so a read during it arms one more; without an absorbed read the slot is released
  (`known_stale_revalidation_rerun_total{slot}`, #740);
- the **shared, identity-free widget shell** (widgetContent) is a SERVED body too: it is served
  instantly and counted like a per-cohort cell, and revalidated in the BACKGROUND by the
  refresher under its own identity for identity-free cells — never read through, never resolved
  under the requester (owner ruling, #547 comment 6141782784);
- a **resolve input** (an apistage content cell, a RAFullList) is READ THROUGH: the reader takes
  its existing MISS fall-through (one apiserver call per read while the informer is not servable,
  owner ruling) so a stale substrate is never baked into a new cell. That refill is an accepted
  post-mark write, so it ends the known-stale state and the next read is a plain hit. A content
  cell is also read through as soon as its object, its list or its type has changed since it was
  read, without waiting until its own refresh has given up (#1928, `AcceptContentCopy`). For a type
  that is gone (its CRD deleted, its version dropped) that holds for a customer who may be shown a
  known-stale copy, too: such a copy would never be replaced (#1921).

**A renewal that keeps failing (`failed_renewal.go`).** The stamp of a known-stale cell notes who has
tried in vain to renew it since: the refresher, by a retry (#740) of the failed refresh, and a person,
by a revalidation. A cell of an identity-bound class is *failing* when both have, one of an
identity-free class when the refresher has, because no person ever renews it. A failed refresh alone,
an attempt that did not run, a write that was refused for a newer one and a suppressed key count for
nothing. When the refresher's retry has failed for a cell of an identity-bound class and no person has tried, each armed stream gets one frame
without any mark: the read it causes starts a revalidation as its person. So an ordinary change does
not mark a cell that only a person can renew. A stream that opens later gets that frame at its first
look, because it can have been lost with the stream before it. Nobody is asked while a person's
request is under way or is retried, so a page that reads is asked once in one lasting failure, however
often it opens its stream; one that never reads is asked once by each stream.

While a cell is failing, a hit's `X-Snowplow-Refresh-Digest` ends in `.old`, as for a type nothing is
heard of (`watch_signs.go`), and `WatchSignNotes` owes each armed stream one frame when the first of the
two reasons begins and one when the last is over. It ends with the known-stale state, by any accepted
write, or when the cell leaves the store. A write that changes the bytes and an eviction have a frame of
their own, which is then the one for the end.

The refresher's own retries are a chain of their own (`stale_retry.go`), beside the one that retries a
person's request. So one person's failure does not stand for the refresher, a person's retry never waits
in the refresher's line, and the refresher's retries go on when the request is dropped. That happens as
the last page that shows the cell closes, also while the refresher's retry waits or runs; a request that is
running itself goes as its attempt ends. The two chains share only the cell: when one renews it, the
other ends. A chain whose attempt has renewed the cell goes on if the cell is known-stale again by then.

Limits:

- **The lifetime goes first.** A known-stale cell is not tracked, so the store TTL (3600 s by default)
  counts again from its last write. An older one is evicted by its first retry or read: the page then
  reads live and shows what the source says now, an error or a partial answer, never the old answer with
  a note. An answer that had not changed for an hour before the failing change never gets the note.
- **The mark can come late.** A failure other than a refusal is requeued five times first (about 16 s),
  the first retry comes at least 1 s later and then waits in the line of `refresh_retry.go`, up to 5 s
  for each one before it when attempts hang. An attempt that meets a refresh of the same cell does not count.
- **A stale-derived cell** (#710) whose replacement fails is retried and served as `stale`, without the
  mark, unless its own refresh has failed too.
- **A stream that is opened anew** drops the person's request that is retried, as before. If a person has
  failed already, the mark stays, and until somebody reads the cell only the refresher tries.
- **Cost.** At the beginning each page that shows the cell gets at most two frames and reads twice, both
  hits. Reads that come while a revalidation runs share one more after it; each one that comes later
  starts its own. So V pages cost at most 2 V attempts, never two persons' at once for one cell. After
  that each of the two chains costs at most one attempt a minute. One of each can run at the same time.
  An accepted write that a newer change overtook ends the state, so a change that fails after it begins
  anew: changes that keep coming can bring the question again after each such write. Without a change
  they do not: a person's write that lands while the refresher's next retry runs closes the window even if that
  retry fails (`dirtyStamp.covered`), so nothing is refreshed, and nobody asked, again. One made from a
  known-stale content cell does not close it: each such overlap can bring one more question.

**Retired by #547:** `REFRESH_DROP_EVICT_MAX_PER_MINUTE` (the drop-point eviction breaker: over
budget it kept the stale body resident and served as if fresh — 80 % of the live drop points —
and under budget it evicted, a cold navigation) and `REFRESH_SUPPRESS_AFTER_DECLINES` (a
non-permanent decline is now known-stale and retried on read or change; no K). Both were
replaced by a state that adapts by itself; there is no knob left to tune.

**Suppression** remains for the cells no background refresh can ever replace: an entry kind the
refresher has no handler for, and an external-TTL cell, which only its widget's opt-in stores. Any
other structurally permanent decline (external endpoint, a declared write, the requester's identity
in the body, UAF cell on an identity-free class, sensitive resource) evicts the older cell (#1255);
a cell that is not older than the declined resolve stays and is refreshed by its next change, with
no mark (#1262). A suppressed key is skipped by the refresher without a resolve (the window ends known-stale, reason
`suppressed`), cleared by the next real `Put` or any eviction. The marker is package state in
`refresher_terminal.go`, never a field on the resident entry (`Get` hands out the live pointer;
mutating it is a data race). A suppressed key starts no demand or background revalidation either
(team ruling, #547): its cold path would decline the Put by the same gate. **Residual, accepted:**
a permanently-suppressed known-stale cell keeps serving its stale body (counted) until the next real
Put, an eviction or its TTL.

The arms are `cache/refresh_terminal_test.go` (F5a/F5b: dropped entries stay resident, served and
known-stale; F6m: a stage-error decline never suppresses; F6s: the permanent suppression and its
known-stale skip), `dispatchers/issue1126_c4_terminal_e2e_test.go` (rows 3/4/6/9 through the
production `resolveAndPopulateL1`), and the #547 falsifiers
`dispatchers/issue547_known_stale_test.go` (F1/F2/F4–F9 and F3c/F3b, the production GET-by-name
`/call` driven from an informer UPDATE through the refresher to the next `Get`; F3c in the
composition-detail shape, K=2 × M=3) and
`restactions/api/issue547_content_read_through_test.go` (F3).

---

### 5.4 Where the pipeline is still blind — the delivery-failure matrix (1.12.6 C8)

Every loss mode along informer → worker → refresher → store → broadcaster → gateway → SPA, each
with the counter that detects it and the arm that pins it, and the rows that have neither
listed as OPEN, is in `observability.md` § "Delivery-failure matrix". Read it before claiming a
change "reaches the browser": the server half is pinned through the broadcaster; the gateway hop
and the SPA's recovery are OPEN rows owned by the chart review checklist and frontend#256.

## 6. Invariants

1. **Provisionality / toggle (transparent fallback).** `CACHE_ENABLED=false` (`cache.go`
   `Disabled()`) must be a transparent fallback to the direct apiserver path — **same data,
   same UI, same RBAC, only slower** — not a degraded mode. It is enforced at every tier: L3
   switches to `modePassthrough` live apiserver reads; L1's `ResolvedCache()` returns `nil` and
   every consumer nil-checks and resolves directly; the dispatcher's in-process EvaluateRBAC
   gate is skipped because per-user apiserver fetches enforce RBAC inline. The whole subsystem
   stays cleanly removable. `CACHE_ENABLED` is the single master gate — prewarm (the whole
   family), the informer-serve pivot, and the api-stage L1 are implicit under it; the retired
   per-feature envs (`PREWARM_ENABLED`, `RESOLVER_USE_INFORMER`,
   `RESOLVED_CACHE_APISTAGE_ENABLED`, `PREWARM_CONTENT_ENABLED`, `PREWARM_PIP_ENABLED`,
   `PREWARM_ENGINE_ENABLED`, `PROACTIVE_RA_SEED_ENABLED`) are ignored with a one-shot audit log
   (`retired_flags.go`). Fine-grained back-out knobs that remain explicit:
   `RESOLVED_CACHE_ENABLED`, `WIDGET_CONTENT_L1_ENABLED`, `REFRESH_SSE_ENABLED`.
2. **RBAC is never short-circuited by a hit.** The EvaluateRBAC gate runs *before* the L1
   lookup; the identity-free widget cell is re-personalised per request by `gateWidgetEnvelope`
   and is bypassed entirely for RBAC-sensitive `widgetData` widgets. The cached body is the
   shell; the body that leaves the pod is per-user.
3. **Per-user (per-binding) keying, never cohort-only — and never the empty row.** Identity-bound
   classes fold `BindingUID` (`restactions`/`widgets` additionally `RBACSubGen`); the
   identity-free classes — `widgetContent` and `apistage` — are so only
   because their served bodies are re-narrowed per request. Every member of a `BindingUID` equivalence
   class resolves to byte-identical output. An empty `BindingUID` (deny / no snapshot / cache
   off) is **not cache-eligible** on the dispatch path — `serveFromCacheEligible` blocks both
   the read and the write, closing the #95 cross-identity leak through the shared `""` row.
4. **DELETE-only eviction.** UPDATE/ADD use stale-while-revalidate dirty-marking; eviction is
   reserved for a DELETE of an entry's own object.
5. **Never persist an under-served or un-invalidatable result.** `Put` is gated on zero per-item
   stage errors that are not certain (`DenialOnly`) AND zero external touches (unless the
   bounded-TTL opt-in applies), so a partial
   or dep-edge-less body is served but never pins itself for the TTL.
6. **Author-declared key surface.** Request extras partition the key only where the widget
   author declared them (`spec.keyExtras`) or on the identity axis (`spec.identityContext`);
   `widgets.Resolve` drops every other request extra before it resolves, so none shapes a
   stored body or forks a cell (#1793).
   **Viewer context** (`username`, `groups`, `displayName`, `tz`) is one closed vocabulary
   (`internal/viewercontext`, mirrored by the strip set in `widgets/resolve.go` and the
   exemption set in `dispatchers/helpers.go`, pinned together by
   `TestA3_ViewerContextVocabularyIsInSync`): undeclared, a key is stripped from the resolve
   input and does not move the key; declared in `spec.keyExtras`, it reaches the resolve
   and partitions the key, so a forged value only reaches a cell for that value. `tz` (the
   viewer's IANA zone) is client-asserted — not in the JWT, never an `identityContext`
   value, never injected — so those two rules are its only protection, plus a value check:
   a `tz` that is not, byte for byte, a zone name the embedded tzdata carries
   (`internal/viewercontext/zones.txt`, so `Europe/Rome` and `UTC` pass, while `europe/rome`,
   `Europe//Rome`, `Local`, `Factory` and the empty string do not; a zone name has exactly one
   accepted spelling, so a misspelling cannot fork the cache, while tzdata's own aliases
   (`UTC`, `Etc/UTC`, `Zulu`, ...) are each names in their own right and each accepted as
   spelled, not folded together; the result does not depend on the OS;
   a cheap first filter allows only ASCII letters, digits and `/ _ + -`, at most 64 bytes)
   is dropped at the
   request edge (`util.ParseExtras`, and the `/refreshes` coordinates) before the key, the
   Put decision and the resolve, exactly as if it had not been sent
   (`snowplow_viewer_context_dropped_total`; values are never logged).
7. **No per-resource special cases.** Key shape is per *class*, uniform across every GVR;
   behaviour is expressed via the entry-class discriminant (or a general annotation like the
   external TTL), never hardcoded resource names.

---

## 7. Known failure modes

- **Seed→serve key divergence.** If the prewarm seed `Put`s under a different `BindingUID`,
  `RBACSubGen`, extras or page than the dispatcher `Get` computes, the warm cell is missed and
  the request falls through to a cold resolve. The `emitDispatchCacheKeyDiag` lines
  (`helpers.go`) exist specifically to diff the folded components for one object. Symptom:
  `l1=miss` on a request you expected to be warm; check the `binding_uid` field across the
  sites. (The seed's `RBACSubGen==0` is a known warm-miss for subjects whose sub-gen has
  moved.)
- **Stale content past dirty-mark.** Dirty-marking only *enqueues* a refresher re-resolve; until
  the refresher runs, a hit serves the prior bytes (stale-while-revalidate by design). A wedged
  or back-pressured refresher leaves stale content until TTL.
- **Known-stale cells (#547).** A refresh that ends without an accepted re-Put leaves the cell
  KNOWN-STALE. `snowplow_resolved_cache_known_stale_served_total{reason}` counts every customer
  hit that delivered such a body; a steady climb names cells neither the background refresh nor
  the demand revalidation under the requester can refresh (`revalidation_failed_total`). During
  an apiserver outage this is the counter that climbs — the cells keep being served, never evicted.
- **A full store.** Bodies and dependency records together reach `RESOLVED_CACHE_MAX_BYTES`: the
  least recently used entries go and are built again when somebody asks for them. The walk writes
  a WARN `cache.memory.full` while that lasts.
- **Conservative under-eviction on DELETE.** When `isSelfRepresentation` cannot read the entry's
  `Inputs` it returns `false` and the entry is dirty-marked instead of evicted —
  correct-but-slower; the entry clears at TTL.
- **Pin demotion under resident-budget pressure.** A `Put` that requests `Pinned` but does not
  fit the resident byte budget is demoted to transient — an expensive prewarmed cell can then be
  LRU-evicted, reintroducing a cold navigation.
- **External-TTL staleness window.** An annotated external widget serves up to
  `min(annotation, 120s)`-stale external data by design; a fat-fingered large value is clamped
  by the cap.

---

## 8. File map

| Concern | File | Key anchors |
|---|---|---|
| Master toggle | `internal/cache/cache.go` | `Disabled()` |
| Retired-flag audit | `internal/cache/retired_flags.go` | `AuditRetiredFlags` |
| L1 store, keys, dedup, TTL overrides | `internal/cache/resolved.go` | `ComputeKey`, `canonicaliseExtras`, `ResolvedKeyInputs` (`BindingUID`, `RBACSubGen`, `HasUAF`), `resolvedKeyVersion="v6"`, entry classes, `Get`, `Put` |
| RBAC sub-generation | `internal/cache/rbac_subgen.go`, `rbac_subgen_pending.go` | `RBACSubGenForSubject`, publish-deferred bumps |
| Terminal refresh semantics (known-stale, suppression) | `internal/cache/refresher_terminal.go`, `dirty_window.go`, `known_stale.go`; `internal/handlers/dispatchers/demand_revalidate.go` | `NoteRefreshDecline`, `RefreshTerminalStatsSnapshot`, `KnownStale`, `KnownStaleReadThrough`, `BeginDemandRevalidation`; consulted in `refresher.go` `processNext` and the `Get` funnel |
| Tag-derived stats families (1.12.6 C7) | `internal/cache/stats_by_tag.go`, `internal/cache/stats_families.go` | `StatSpec`, `StatFamily`, `TaggedStatFamilies`; `stat`/`kind`/`desc` tags on `CRDDiscoveryStats`, `RefreshBroadcasterStats`, `refresherStats`, `RefreshTerminalStats` drive expvar, the OTLP mirror (`internal/metrics/metrics.go` `newDerivedFamilies`) and the parity arms |
| Invalidation | `internal/cache/deps.go`, `deps_watch.go` | `Record`, `RecordList`, `OnObjectEvent` (state-derived; `OnAdd`/`OnUpdate`/`OnDelete` are shims), `isSelfRepresentation`; bridge: `depEventHandlers` → `submitDepEvent` → `probeObjectState` |
| Put-gate verdict | `internal/cache/put_verdict.go`, `put_gated.go`, `put_gate_effects.go` | `PutGateVerdict`, `PutVerdict.WithExternalTTL`, the verdict-gated `PutResolved*` / `ReplaceResolvedIfGenRefresh` writes, `PutGateSinksFromContext`, `WithPutGateEffectsCapture`, `PutGateEffects.Replay` |
| External Put-gate | `internal/cache/external_touched_sink.go` | `WithExternalTouchedSink`, `MarkDeclaredWrite`, `MarkRequesterIdentity` |
| L3 informer | `internal/cache/watcher.go` | `NewResourceWatcher`, `GetObject`, `ListObjects`, `depEventHandlers` |
| Servability tripwire | `internal/cache/serve_assert.go` | `serve_requires_servable` |
| Dispatcher seam — keys | `internal/handlers/dispatchers/helpers.go` | `dispatchCacheLookupKey`, `dispatchWidgetContentKey`, `serveFromCacheEligible`, `filterDeclaredKeyExtras` |
| Dispatcher seam — RESTAction | `internal/handlers/dispatchers/restactions.go` | RBAC gate, L1 lookup, gated Put |
| Dispatcher seam — Widget | `internal/handlers/dispatchers/widgets.go` | content fast-path, per-binding lookup, external-TTL Put arm |
| External bounded-TTL opt-in | `internal/handlers/dispatchers/external_ttl.go` | `krateo.io/external-cache-ttl-seconds`, 120s cap |
| UAF cache posture (decline rule; the #118 (d) TTL cap was removed in #1651) | `internal/handlers/dispatchers/uaf_shortttl.go` | none |
| Refresher wiring | `internal/handlers/dispatchers/dispatchers.go`, `resolve_populate.go` | `RegisterRefreshFunc`, `resolveAndPopulateL1` |
| Live-refresh signal | `internal/cache/refresh_broadcaster.go` | `PublishRefresh`, `PublishEviction` (paced per subscriber: `REFRESH_EVICTION_PUBLISH_RATE_PER_SECOND` / `_BURST`, provisional), `REFRESH_SSE_ENABLED` |
