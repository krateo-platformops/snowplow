---
type: Usage
title: RESTAction — declarative chained REST calls
description: The RESTAction resource — declaratively define chained HTTP calls with jq filters, iterators, endpointRef credentials, in-process resolve of referenced CRs and per-item RBAC refiltering, executed via the snowplow /call endpoint.
resource: snowplow
tags:
  - snowplow
  - restaction
  - jq
  - call
timestamp: 2026-08-06T00:00:00Z
---

# `RESTAction`

**API Group:** `templates.krateo.io`  
**Kind:** `RESTAction`  
**Version:** `v1`  
**Scope:** Namespaced (short name: `ra`)  

## Overview

The `RESTAction` is a Krateo PlatformOps resource that enables users to **declaratively define one or more REST API calls** within Kubernetes.

It allows you to chain HTTP requests, handle dependencies between them, extract data, and use filters to process results — all through a Kubernetes-native manifest.

This approach is particularly useful for integrating external systems or Kubernetes APIs into workflows managed by Krateo PlatformOps.

> `RESTAction` defines one or more declarative HTTP (REST) calls that can optionally depend on other calls.

It allows you to orchestrate a chain of API requests across multiple endpoints using Kubernetes resources.

A `RESTAction` resource declaratively defines one or more HTTP calls (`spec.api`) that can depend on each other.

Each call can produce a JSON response that becomes part of a **shared global context**, enabling subsequent calls to reference previous results using **JQ expressions**, iterators, and filters.

To fully leverage these advanced capabilities — such as resolving JQ expressions, using custom JQ functions or modules, and managing interdependent API calls — the `RESTAction` must be executed through the `snowplow` service endpoint (`/call`).  

Only this endpoint implements the orchestration logic that:
- Executes all HTTP requests defined under `spec.api`, respecting their declared dependencies (`dependsOn`).
- Stores all API responses in a global JSON context.
- Evaluates and resolves any JQ expressions or iterators defined within the resource.
- Returns the computed output in the resource’s `status` field.

When a `RESTAction` is retrieved directly via Kubernetes (e.g. `kubectl get restaction <name>`), the resource is shown **as-is**, without JQ resolution or execution of any API calls.


## `spec`

The `spec` field defines the configuration for the REST action workflow.

| Field | Type | Description | Required |
|--------|------|-------------|-----------|
| `api` | `array` | List of API requests to execute. Each item defines one HTTP call. (Not enforced as required by the CRD schema, but a `RESTAction` without it resolves to nothing.) | ❌ |
| `filter` | `string` | Optional filter to apply to the overall output or results. | ❌ |


### `spec.api[]`

Defines a single HTTP request and its dependencies.

| Field | Type | Description | Required |
|--------|------|-------------|-----------|
| `name` | `string` | A unique identifier for this API call. | ✅ |
| `verb` | `string` | The HTTP method (e.g., `GET`, `POST`, `PUT`, `DELETE`). Defaults to `GET`. | ❌ |
| `path` | `string` | The URI path of the request. | ❌ |
| `payload` | `string` | The request body (for methods like `POST`, `PUT`, etc.). | ❌ |
| `headers` | `array` | Array of custom request headers to include in the request. | ❌ |
| `filter` | `string` | Optional filter to process or extract data from the response. | ❌ |
| `errorKey` | `string` | The key under which this stage's errors are recorded, always as [a list](#what-errorkey-holds-always-a-list). Defaults to `error`. | ❌ |
| `exportJwt` | `boolean` | If `true`, the stage forwards the token of the person who asked to the server it calls. It isn't sent when nobody asked (background work, see [below](#a-stage-that-forwards-the-callers-token)). | ❌ |
| `continueOnError` | `boolean` | Changes the answer when this stage fails (see [When a stage fails](#when-a-stage-fails)). On a write stage it also means "send me even if the stage I depend on did not succeed". | ❌ |
| `endpointRef` | `object` | Reference (`name` + `namespace`) to a Kubernetes [`Endpoint`](endpoints.md) object defining the target service. | ❌ |
| `dependsOn` | `object` | Declares a dependency on another API call defined in this spec. | ❌ |
| `resolve` | `boolean` | When this stage's `path` is a **direct apiserver path to a `RESTAction` or `Widget` CR**, controls whether snowplow runs the fetched CR through the resolver in-process. **Opt-in — defaults to `false`** (the raw stored CR is returned). See [resolving a referenced RESTAction/Widget in-process](#resolving-a-referenced-restactionwidget-in-process). | ❌ |
| `userAccessFilter` | `object` | Dispatch this read stage via snowplow's ServiceAccount and RBAC-refilter the result per item against the requesting user. Read-verb stages only. See below. | ❌ |
| `access` | `object` | Make this stage an RBAC question about the caller (`verb`, `group`, `resource`, `namespace?`, `name?`) with no call; its output is a list of `{…, allowed}`. Exclusive with `path`/`endpointRef`/`payload`/`userAccessFilter`/`verb`. See [`spec.api[].access`](#specapiaccess--ask-what-the-caller-may-do-1730). | ❌ |

### `spec.api[].endpointRef`

Defines the reference to an [`Endpoint`](endpoints.md) resource that this API should call.

| Field | Type | Description | Required |
|--------|------|-------------|-----------|
| `name` | `string` | Name of the referenced [`Endpoint`](endpoints.md) object. | ✅ |
| `namespace` | `string` | Namespace of the referenced [`Endpoint`](endpoints.md) object. | ✅ |

### `spec.api[].dependsOn`

Defines a dependency on another API call within the same `RESTAction` definition.  
Useful for chaining calls where one must complete before another.

| Field | Type | Description | Required |
|--------|------|-------------|-----------|
| `name` | `string` | Name of another API call in the list that this call depends on. | ✅ |
| `iterator` | `string` | Optional field on which to iterate (used for loop-like behavior). | ❌ |

**Stages run one at a time, in a fixed order.** First every stage with no
`dependsOn`, in the order you declare them. Then each stage with a `dependsOn`,
once its dependency has run, in the order they became ready. The same spec always
runs the same way.

`dependsOn` decides order, not success: a read stage still runs when its
dependency failed, and reads the missing value. Only a write stage is withheld
when its dependency failed or was skipped (see below). A stage that reads another
stage's result should declare `dependsOn` on it.

Stages share the page's time budget, so a stage that stalls spends it for the
stages after it, and a stage that starts after the budget ran out fails with
`Timeout`. A stage with no `dependsOn` runs ahead of every stage that has one.

### Resolving a referenced `RESTAction`/`Widget` in-process

A stage may reference **another `RESTAction` or `Widget`** by pointing its
`path` at the CR's **direct Kubernetes apiserver path**, e.g.

```yaml
api:
  - name: inner
    path: /apis/templates.krateo.io/v1/namespaces/krateo-system/restactions/my-inner-ra
    verb: GET
    resolve: true   # opt-in — omitted means false (raw CR)
```

With `resolve: true` snowplow fetches that CR from the in-process informer
(cacheable, dependency-tracked) and then **runs it through the resolver
in-process** — `RESTAction`s through the RESTAction resolver, `Widget`s through
the widget resolver — substituting the **resolved** envelope for the stage
output. The result is byte-identical to what an HTTP `/call` of that referenced
CR would return, but with **no outbound HTTP round-trip**. The referenced CR
becomes a cache dependency of the entry, so editing it re-resolves the
dependent entry.

**When the result is cached.** Before the first stage runs, snowplow looks at every
`RESTAction` and `Widget` that `resolve: true` reaches, directly, through others or through a
widget's `apiRef`, and stores the result only if none of them can write:

| The `path` of the `resolve: true` stages | Result |
|---|---|
| literal, and nothing they reach has a write stage | cached, like any other read |
| literal, and something they reach has a write stage (`POST`, `PUT`, `PATCH`, `DELETE`), whether or not this call sends it | never cached: every call runs it |
| has a `${ ... }` in it, or names an object that does not exist or that snowplow cannot read | never cached: what it would run is not known beforehand |
| literal, and names an object of a type that [is not installed](#a-type-that-is-not-installed) | cached while snowplow is sure that the type is missing and, if the stage runs, only with `continueOnError: true` and for a caller who may read the type. When the type is installed, the result usually leaves the cache, and the next call computes it |
| literal, and names an installed widget type by another name than its plural (`panel` for `panels`) | never cached |

A `RESTAction` is named only by the resource `restactions`. A path with `restaction` or `RESTActions`
resolves nothing: the stage reads it as a type of its own, which is not installed.

So write the `path` of a `resolve: true` stage literally where you can: with a template, the whole
result is computed at every call and gets no live refresh. To read a referenced object that needs no
resolving, leave `resolve` out: such a stage may have a templated `path` and is cached.

| `resolve` value | Behaviour |
|---|---|
| `false` / omitted (**the default**) | Return the **raw** stored CR, unresolved. Aligned with the frontend's progressive rendering — the server returns raw refs/CRs unless a stage explicitly asks for resolution. |
| `true` | Fetch the CR, then resolve it in-process; the stage output is the **resolved** envelope. |
| any value, on a non-`RESTAction`/`Widget` path (e.g. a `ConfigMap`) | No-op — the raw fetched object is returned (resolution is meaningful only for `RESTAction`/`Widget`). |

The in-process resolve is RBAC-gated (the requesting identity must be allowed
to `get` the referenced CR) and depth-capped (a cyclic reference chain
terminates with a bounded error, never a hang).

`resolve: true` is a **transparent fallback**: it returns the **same resolved
data whether the snowplow cache is on or off**. With the cache off, the
referenced CR is fetched over the requesting user's own token (the user's
apiserver RBAC is the authoritative gate) and resolved in-process all the same —
only slower (no informer serve, no memoisation), never a different result.

**Which widgets are resolved.** Every kind of the group `widgets.templates.krateo.io`
(`panels`, `buttons`, `tables`, ...), the same objects a `/call` resolves as widgets. The
nested widget sees only the extras its own `spec.keyExtras` declares.

**A widget that declares `spec.identityContext`** renders the caller's own `username` or
`groups`. The `RESTAction`'s cache cell is shared by every user with the same
permissions, so its result is not cached when a `resolve: true` stage reaches such a
widget: it is served, and computed again on every call. It also gets **no live refresh**:
nothing is stored that a change could refresh, so an open page shows the change on its next
call. Both hold for a widget whose `apiRef` is such a `RESTAction`. An `inline` child is
different: its parent is cached per user.

> **Release note — `resolve` is opt-in (defaults to `false`).** A stage that
> consumes a referenced `RESTAction`/`Widget`'s **resolved** data (e.g. reads a
> child's resolved-only `.status.<field>`) MUST set `resolve: true` explicitly.
> An omitted field is never persisted or defaulted by the apiserver; the
> resolver treats `nil` as `false`.

> **Note — the `/call?resource=…` loopback path is retired.** Earlier versions
> let a stage reference another `RESTAction` by a `/call?resource=…&apiVersion=…`
> loopback URL. That loopback dispatch path has been removed; use the direct
> apiserver path + `resolve: true` form above instead. (The `/call?resource=…`
> URL shape is still used by the frontend SPA and the prewarm walker for
> navigation — only the *RESTAction-stage* loopback path is retired.)

### `spec.api[].userAccessFilter`

When set, the stage is dispatched under snowplow's ServiceAccount (cluster-wide
read) and the returned items are **refiltered per item** through the in-process
RBAC evaluator before being returned to the caller — so a narrow user sees only
the items they may access. Allowed only on read verbs (`GET`/`HEAD`); admission
CEL also forbids `exportJwt: true` on such a stage. Type `UserAccessFilterSpec`
(`apis/templates/v1/core.go`).

| Field | Type | Description | Required |
|--------|------|-------------|-----------|
| `verb` | `string` | Kubernetes RBAC verb checked per item (e.g. `get`, lower-case). | ✅ |
| `group` | `string` | API group of the checked resource (`""` = core group). | ✅ |
| `resource` | `string` | Static plural resource name. Exactly one of `resource` / `resourcesFrom`. | conditional |
| `resourcesFrom` | `string` | jq over the resolve dict yielding a `[]string` of plurals; an item is kept if the user may act on **any** of them (OR). | conditional |
| `namespaceFrom` | `string` | jq evaluated per item to derive the namespace for the RBAC check. Defaults to `.metadata.namespace`. | ❌ |
| `nameFrom` | `string` | jq evaluated per item to derive the object **name** for the RBAC check, so `resourceNames`-scoped grants are honoured on name-specific verbs. Defaults to `.metadata.name`; use `"."` when the items are bare name strings. No effect on collection verbs (`list`/`watch`/…). | ❌ |

### `spec.api[].access` — ask what the CALLER may do (#1730)

A stage with `access` is a stage kind of its own: it asks "may the **caller**
`<verb>` `<group>/<resource>` [in `<namespace>`] [named `<name>`]?" and dials
nothing. It is mutually exclusive with `path`, `endpointRef`, `payload`,
`userAccessFilter` and the HTTP `verb` (CEL rules on the CRD). Type `AccessSpec`
(`apis/templates/v1/core.go`).

| Field | Description | Required |
|--------|-------------|-----------|
| `verb` | Kubernetes RBAC verb (`get`, `list`, `create`, …). | ✅ |
| `resource` | Plural resource. | ✅ |
| `group` | API group (`""` or absent = core group). | ❌ |
| `namespace` | Absent or `""` asks at **cluster scope**. A namespaced grant (RoleBinding) does **not** satisfy a cluster-scope question; a ClusterRoleBinding does. | ❌ |
| `name` | Absent or `""` asks about the kind as a whole; a name asks about that object, so a `resourceNames`-scoped grant answers it. Only for `get`, `update`, `patch` and `delete`: with any other verb the name is shown in the output but is not part of the question, and a rule limited to `resourceNames` answers `false`. | ❌ |

Every field may be a jq `${ … }` template over the dict (like a `path`), rendered
once per planned item, so a `dependsOn.iterator` can fan one stage over a list of
verbs or namespaces.

**Trap: a namespace that renders empty asks about the whole cluster.** A
`namespace` expression that yields `""` is the same as no `namespace`: the answer
is `true` only for a caller with a cluster-wide grant, and `false` for one who
holds the right in single namespaces. An expression that yields `null` (a field
that is not there) asks about a namespace called `null`. Neither is an error. The
output's `namespace` shows which question was asked.

**Output.** `dict[<stage name>]` is always a list, one element per planned item
(one when the stage has no iterator), in iterator order:
`[{verb, group, resource, namespace, name, allowed}]`. An iterator that yields
nothing gives `[]` (an empty list), never an unset key. The stage name is reserved
like any stage's (request extras cannot inject it).

**`filter`.** The stage's `filter` is applied to this list, exactly as another
stage's `filter` is applied to its response (the input is `{<stage>: <list>,
extras, slice}`, so `.<stage> | map(select(.allowed))` works); the filter's result
replaces the list in the dict.

**Errors.** A field that fails to render (a jq error, or a `verb`/`resource` that
renders empty) or an RBAC evaluation that could not be answered fails the stage
the way an iterator failure does: the message is added, as text, to the list under
the stage's `errorKey`, `dict[<stage name>]` stays unset, the other stages still run, and the
result is not cached. An evaluation error is never stored as `allowed: false`.

**`"*"` is the literal RBAC wildcard request, not "any".** `verb: "*"` (or `group`
or `resource` `"*"`) is `true` only when a rule grants `"*"` there. A caller whose
rules list the individual verbs or kinds, with no `"*"` grant, gets `false`.

**Identity and cache.** The answer is computed as the requesting user, with the
same function a widget's `resourcesRefs[].allowed` uses, never as snowplow's
ServiceAccount. A RESTAction's cached result is already keyed by the caller's
bindings and by the last change of the roles behind them, so any change of the
caller's rights rotates the key: the next call answers afresh, with no time limit
and no new key input, and a page that is open is told to refetch. A widget's shared
(identity-free) cell never stores a body that holds an access verdict.

**Leave `verb` out of the stage.** The HTTP `verb` next to `path` has no meaning on
an access stage (the verb asked about is `access.verb`), and the CRD refuses it,
whatever its value. A RESTAction stored before that rule with a write verb left
there, for example from a `verb: POST` access review, answers correctly but is never
cached, because it counts as one that writes. The next edit of its `spec.api` has to
remove the verb. Before Kubernetes 1.30 every update of such a RESTAction is refused
until the verb is removed, also one that only changes a label.

One difference from `resourcesRefs[].allowed`: there an RBAC evaluation error is
logged and reads as `allowed: false`; an access stage reports it as a stage error
instead.

#### An access stage answers from Kubernetes RBAC only

Only roles and bindings are consulted (the same limit as
`resourcesRefs[].allowed`). A cluster can have other authorizers beside RBAC: a
cloud provider's IAM, or any authorization webhook. An access review asks all of
them, an access stage does not, so the two can differ:

- **The other authorizer allows what RBAC does not.** The access review says yes,
  the access stage says `false`: a page hides something the user could do. Give the
  user the right through a role and a binding.
- **The other authorizer denies what RBAC allows.** The access stage says `true`,
  the access review says no. An access stage never grants anything, and a write the
  caller makes still goes to the Kubernetes API server and is refused there. A read
  that snowplow answers from its cache is checked against RBAC only, so it is
  answered although the other authorizer would refuse it.

**How to tell on your cluster.**

1. Is there an authorization webhook? Run

   ```sh
   kubectl auth can-i --list --namespace default
   ```

   The warning `the list may be incomplete: webhook authorizer does not support
   user rule resolution` means yes. GKE always prints it, also where IAM and RBAC
   give the same answers. No warning does not prove RBAC is alone: the `ABAC` and
   `AlwaysAllow` modes print none.
2. Does it change the answer for this user? Ask the API server the same question as
   the stage, naming the user and **all** their groups (`system:authenticated`
   included: nothing is added for you):

   ```sh
   kubectl create -o yaml -f - <<'EOF'
   apiVersion: authorization.k8s.io/v1
   kind: SubjectAccessReview
   spec:
     user: jane
     groups: [developers, "system:authenticated"]
     resourceAttributes:
       verb: create
       group: core.krateo.io
       resource: compositiondefinitions
       namespace: krateo-system
   EOF
   ```

   Creating a `SubjectAccessReview` needs its own permission (`create` on
   `subjectaccessreviews` in `authorization.k8s.io`, cluster-wide), which ordinary
   users do not have.

   `allowed: true` with a `reason` that starts with `RBAC: allowed by` comes from
   RBAC, and the access stage says the same, with two exceptions where it says
   `false`: a rule limited to `resourceNames` asked about with a verb other than
   `get`, `update`, `patch` or `delete`, and a rule on `*/<subresource>` (such as
   `*/scale`). `allowed: true` with any other reason while the stage says `false`
   comes from another authorizer. `denied: true` is always another authorizer: RBAC
   never denies, it only does not allow.

## Passing per-request context

A `/call` may carry `?extras={…}` — a per-request JSON object that **seeds the
resolve dict** (the API stage outputs overwrite it) and is folded into the cache
key. See [extras.md](extras.md).

### The per-stage `filter` sees `extras` as a reserved sibling key

A stage `filter` runs against the wrapped envelope `pig`, which holds the stage
response under the stage `name` plus two **reserved sibling keys**: `slice`
(pagination) and `extras` (the *pure* per-request `?extras=` object). So a
filter can read the request extras directly via `.extras.<key>`:

```yaml
filter: '{items: .things.items, tenant: .extras.tenant}'
```

`extras` is present only when the request carried a non-empty `?extras=` (so a
no-extras resolve is unchanged). The value is the **pure request extras**, not
the accumulated run dict.

**Known asymmetry.** If a stage is literally named `extras`, the **stage
response wins** the collision (a stage's own output is the more specific datum).
This is the opposite of a stage named `slice`, which **loses** to the synthetic
pagination `slice`. The difference is historical, documented, and acceptable —
naming a stage `extras` or `slice` is degenerate. See [extras.md](extras.md) for
the full collision/precedence rules.

## How a Kubernetes list arrives at a stage

A `GET` of a list path (`/apis/<group>/<version>/.../<plural>`, or `/api/v1/...`) gives the
stage exactly three keys, whether snowplow answers it from its cache or asks the API server:

```json
{"apiVersion": "example.io/v1", "kind": "WidgetsList", "items": []}
```

**`kind` is built from the plural in the path**, with its first letter in upper case: `widgets`
gives `WidgetsList`. The API server says `WidgetList`, so a comparison with `<Kind>List` never
matches. Don't use the items' own `kind` either: an empty list has none, and the API server
leaves it out for built-in types.

- With one stage per type, the stage's name says which list it is: read `.widgets.items`.
- With an `iterator` over several types, compare `apiVersion`, and the `kind` built from the
  plural you asked for:

```yaml
filter: |
  "example.io/v1" as $apiVersion | "widgets" as $plural
  | (($plural[:1] | ascii_upcase) + $plural[1:] + "List") as $kind
  | [.lists] | flatten
  | map(objects | select(.apiVersion == $apiVersion and .kind == $kind)) | first
  | if . == null then "not read" else (.items | length) end
```

**The list's own metadata is dropped**: `resourceVersion`, `continue` and `remainingItemCount`.
A stage can't see that `?limit=` cut its list. For example, `.widgets.metadata.continue` is
always `null` after `/apis/example.io/v1/widgets?limit=500`, also when there are 600 widgets.

**Leave `limit` out.** A list with `limit` or `continue` is never answered from the cache, and
the answer of a `RESTAction` or widget that read one is not stored: every visit asks the API
server again. `/apis/example.io/v1/widgets` is complete, and can be answered from the cache and
stored.

## Response body: JSON or YAML

An api stage that targets an external `endpointRef` may receive a **YAML *or*
JSON** response body. snowplow owns the external fetch for these stages
(`api/external_fetch.go`) and accepts a non-JSON `Content-Type` — a plain
upstream client would reject it `406` before the body is read. A YAML body is
converted to JSON **before** any stage `filter`/jq runs, so the jq sees the same
structure either way; a JSON body is passed through unchanged (byte-identical).
This lets a `RESTAction` consume e.g. a Helm repo `index.yaml`. See
[ADR 0006](../docs/adr/0006-snowplow-owned-external-fetch.md).

A body is used **whole or not at all**. It must hold exactly one JSON or YAML
value: one that goes on after its first value (one JSON object per line, a
complete answer with an error text behind it, several YAML documents separated
by `---`) fails the stage with `code: 422` under its `errorKey`, like a body that
is neither JSON nor YAML. Ask such an upstream for one JSON array or object.
Comments, blank lines and an empty document at the end hold no value and change
nothing.

A YAML body from a named endpoint that **uses an alias** (`&name` and `*name`, also in
`<<: *name`) or has a **`%TAG` directive** isn't read: the stage fails with `code: 422`
under its `errorKey`. An anchor without an alias and a tag such as `!!str` are read, and
so are `&x` and `*x` inside a text, except in rare cases. Ask such an endpoint for JSON, or for YAML without aliases.

An **empty** successful body (a `204`, an accepted write) means "no content":
the stage's value is `null`, and it is not an error.

## When a stage fails

A failing **read** stage never stops the stages after it. Its error is
added to the list under its `errorKey` (default `error`): the upstream's `Status`
(`code`, `reason`, `message`) when it answered one, otherwise a message. A
non-2xx answer always keeps its HTTP code, even with an empty body or a body
that is not a `Status`.

### What `errorKey` holds: always a list

`errorKey` holds a **list**, also for a stage that makes a single call. This is a stage
without an iterator that got a 404:

```json
{ "widgetsError": [ { "kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 404, "reason": "NotFound", "message": "..." } ] }
```

- A stage without an iterator adds one entry.
- A stage with an iterator adds one entry for each item that failed. Items whose call could
  not be built (`InvalidPath`, `TemplateError`) come first, then the other failed items, each
  group in the order of the items. Items that succeeded add nothing, and an entry has no
  field for its item.
- A failure of the stage as a whole adds one entry, however many items it has: its iterator
  failed, or it is a write stage with a `userAccessFilter`. `NotSent` is also one entry for the
  whole stage.
- If nothing failed, the key is absent. The reverse is not true. An absent key does not prove
  that a write was sent: one that was skipped because the stage it depends on failed
  ([below](#a-write-stage-waits-for-the-stage-it-depends-on)) adds no entry. The header
  `X-Snowplow-Stage-Outcomes` lists every stage that did not succeed or, if that list is too
  long, only how many there are.
- Stages that share an `errorKey`, or that declare none and so share `error`, add to the same
  list.

So `.widgetsError.code` never works: on a list it is a jq error. Read the entries with
`.widgetsError[]?`. The `?` covers the absent key.

An entry is an object or a text:

| Entry | When |
|---|---|
| a `Status` object with `code`, `reason` and `message` (`reason` can be missing) | the endpoint answered with an error, could not be reached or did not answer in time; Snowplow itself answered with a 403 or a 404; the call was refused before it was sent (`InvalidPath`, `TemplateError`, `NotSent`, `DestinationRefused`) |
| an object with only `reason` and `message` | a write stage in a [dry run](../docs/howto-frontend-call-dryrun-raw.md) (`StageNotExecuted`), or a `userAccessFilter` on a write stage |
| a text | the stage could not be computed (its iterator or an `access` field failed); a write that background work or an export did not send; a failed read of `/api`, `/apis`, `/api/<version>` or `/apis/<group>/<version>` of this cluster, also when it is a 404 (a missing `/apis/<group>` gives a `Status`); a `resolve: true` stage whose `RESTAction` or widget could not be resolved, also when the caller may not read it or it does not exist; an error inside Snowplow, such as a stage's `filter` that failed on data Snowplow already held |

Two exceptions to the last row. If the time for the request ran out during a read or a
`resolve: true`, the entry is a `Status` with code 504. If a `resolve: true` stage names an
object that does not exist, the entry can also be a `Status` with code 404: Snowplow gives that
answer when its own copy of the data shows that the object is missing and the caller may read it.

This top-level `filter` tests the code. It works with and without an iterator, and for a text
entry, which counts as code 0:

```yaml
filter: |
  [.widgetsError[]? | (.code? // 0)] as $codes
  | if $codes == [] then "read"
    elif any($codes[]; . == 403) then "not allowed"
    elif all($codes[]; . == 404) then "not there"
    else "failed" end
```

With an iterator, `"not there"` means that every item that **failed** was a 404. Others may have
been read.

This one collects the messages:

```yaml
filter: '[.widgetsError[]? | if type == "object" then (.message // .reason) else . end] | join("; ")'
```

### A list the caller may not make is `Forbidden`, whichever path answers it

A read stage without `endpointRef` runs as the caller. Snowplow answers it
either from its own copy of the data (the cache) or by asking the Kubernetes
API server, depending on what it holds at that moment. A `GET` of a list gets
the same answer either way:

Snowplow authorizes the list the way Kubernetes does:

- A **namespaced** list (`.../namespaces/team-a/...`) needs a `list` grant in
  that namespace: a `ClusterRoleBinding`, or a `RoleBinding` in `team-a`.
- A **cluster-wide** list needs a `ClusterRoleBinding`. `RoleBinding`s in some
  (or all) namespaces do not authorize it, whatever the resource.

If the caller may not make the list, the stage fails with `Forbidden`:
the list under `errorKey` gets a `Status` with `"reason":"Forbidden"` and `"code":403`, and the
stage-outcome header lists the stage as `Forbidden`. The message names the
resource and the scope ("at the cluster scope", or "in the namespace
"team-a""), never the caller. A `RESTAction` that branches on a 403 sees it on
every path, not only when the cache is cold.

If the caller may make the list, the stage gets `200` with the items. An empty
collection is `200` with `items: []`, not a 403.

The decision comes from the caller's RBAC rules, never from how many items
happen to be visible. To show a caller "everything I may see across
namespaces", list as snowplow's ServiceAccount with a
[`userAccessFilter`](#specapiuseraccessfilter). A cluster-wide list made as
the caller is refused when the caller holds only namespace grants.

### A write stage waits for the stage it depends on

A **write** stage (any verb but `GET`, `HEAD`, `OPTIONS`, `TRACE`) whose
`dependsOn` stage **failed or was skipped** is **not sent**, unless the write
stage itself sets `continueOnError: true` ("send me even if what I depend on
did not succeed"). `continueOnError` on the stage it depends on does not
change this.

Each stage ends in exactly one outcome:

- **succeeded**: it ran, and every item it sent succeeded. An `iterator` that
  yields **zero items** succeeded: it had nothing to do;
- **failed**: at least one item failed, or the stage could not be built (its
  iterator errored, its endpoint could not be resolved);
- **skipped**: a write stage not sent because of this rule. A skipped stage
  leaves no value in the result and blocks its own dependent writes, so a
  chain `read → detach → delete` stops at the first failure;
- **not executed**: a write stage snowplow did not send on purpose, because
  of what the request is: a dry run (`StageNotExecuted`), an export or
  background work (`WriteRefused`). It does not block its dependent writes:
  they are not sent for the same reason and report the same reason, not
  `Skipped`, unless the dependent's `iterator` runs over the refused stage's
  output, which then yields zero items: it has nothing to send and succeeds
  (not listed). So `Skipped` always follows a real failure. A write stage
  with an item that failed on its own (`InvalidPath`, `TemplateError`) as
  well as refused items reads that failure, not `WriteRefused` or
  `StageNotExecuted` (#1347). It failed, so its dependent writes read
  `Skipped`, in a dry run, an export or background work exactly as in the
  real run.

Example: a delete lifecycle where `delete.dependsOn` is `detachVolumes`
(an iterator over the server's data volumes), and `delete` has no
`continueOnError`:

- a detach fails → `delete` is skipped;
- the server has no data volumes (empty iterator) → `detachVolumes` succeeded
  → `delete` is sent.

### The stage-outcome header

Every `/call` answer of a RESTAction carries `X-Snowplow-Stage-Outcomes`: a
compact JSON array, in dependency order, of every stage that did **not**
succeed. `[]` means every stage succeeded.

The header has exactly two shapes:

- a JSON **array** of rows (above); `[]` is the only "all succeeded";
- the object `{"truncated":true,"failed":N}` when the array would exceed
  4 KiB: N stages did not succeed, and which ones cannot be told.

A reader must treat anything else — a header it cannot parse, a JSON value
that is neither, a missing header — as **not** succeeded, never as `[]`.

```
[{"name":"detachVolumes","ok":false,"reason":"Error"},
 {"name":"delete","ok":false,"reason":"Skipped","dependsOn":"detachVolumes"}]
```

- `reason` is a code: `Forbidden`, `NotFound`, `NotFoundForRequester` (#1319:
  a watched named object that does not exist for this requester, #1080),
  `NotInstalled` (#1882: the type is not installed on this cluster),
  `Unauthorized`, `Error`,
  `Skipped`, `NotRun` (the resolve stopped before this stage),
  `StageNotExecuted` (a dry run), `WriteRefused` (a write stage an export or
  background work does not send, #903/#970; before #1288 it read `Error`),
  and for a write stage snowplow refused to
  send (#1112) `InvalidPath`, `TemplateError` or `NotSent` (see "A write
  that is not sent fails" below), and `DestinationRefused` for an endpoint
  address snowplow refuses to dial (see "Which addresses an endpoint can
  dial" below). `dependsOn` is set on a `Skipped` row.
- One row has one `reason`, even when the stage's items failed with
  different codes (an `iterator`). The codes are in three groups: **cut /
  failed** (every code not listed below), **denied** (`Forbidden`,
  `NotFoundForRequester`, `NotInstalled`) and **by design** (`StageNotExecuted`,
  `WriteRefused`). The row reads a code of the highest group any item
  recorded: cut / failed, then denied, then by design (#1347). Inside one
  group the most specific code wins, by a fixed order. So a stage with a
  `403` item and an item cut by the page budget reads `Timeout`, not
  `Forbidden`. A stage with a refused item and an item that failed on its own
  (`InvalidPath`, `TemplateError`) reads that failure, not `WriteRefused` or
  `StageNotExecuted`, and it blocks its dependent writes. A widget `/call`
  header uses the same rule
  ([docs/howto-frontend-widget-stage-outcomes.md](../docs/howto-frontend-widget-stage-outcomes.md)).
- A resolve that runs no stage at all (its `dependsOn` graph names a stage
  that does not exist or has a cycle) answers a resolve-level row
  `{"name":"","ok":false,"reason":"Aborted"}` followed by every stage as
  `NotRun`, never `[]`.
- It carries stage names and codes only: no error text, path, identity or
  data.
- The HTTP status is unchanged (see below), so a controller that drives a
  write lifecycle through `/call` reads this header to tell a half-done
  sequence from a done one, even when the RESTAction's `filter` hides the
  error keys. A cached answer carries the header of the resolve that stored
  it. Most cached answers carry `[]`; two kinds of resolve are stored with
  a non-`[]` header: one whose only failures are certain, which are per-identity
  forbiddens (#681) and reads that Snowplow did not send because of their path
  (below), and one that ran no stage (`Aborted`) — it is stored with its
  `Aborted` / `NotRun` header and answered with it until the RESTAction is
  edited (an edit evicts the cell).

### The HTTP status

What `continueOnError` changes is what happens when the top-level `filter`
**cannot produce a value**: it yields nothing (jq `empty`), or it fails because
it read the stage that has no data.

| | the filter yields a value | the filter yields nothing or fails |
|---|---|---|
| a stage **without** `continueOnError` failed | `200`, the error under `errorKey` | the **first** such stage's upstream status: a `404` stays a `404` (`reason: NotFound`), with a message that names the RESTAction, the stage and the missing resource |
| no such stage failed | `200` | yields nothing: `200`, `status: null`. Fails: `500` with the filter error |

The same answer reaches a widget whose `apiRef` is that RESTAction. An error
answer is never cached. Its message is built from the status code and the
stage's own request (resource, namespace, name), never from the upstream's
text, which can name the requester. The upstream's full text stays under the
stage's `errorKey` and in the logs.

### A type that is not installed

A page may read a type that some clusters don't have, for example the CRDs of an optional
feature. Give that stage `continueOnError: true` and an `errorKey`: a type that is not there
is then an answer, not a failure (#1882).

- The list under `errorKey` gets a `Status` with `code: 404`. Test the code, not the text
  ([example](#what-errorkey-holds-always-a-list)).
- The answer is stored like any other, and costs no request. Installing the type, by a CRD or
  by an extension API server, refreshes it, also in a tab that is open.
- The stage's outcome is `NotInstalled`.
- Without `continueOnError` the stage fails, as for any `404`.
- A requester who may not read the type gets the `403` they always got.

Snowplow is sure of this only while it watches the CRDs and APIServices. It starts to do so at
the first `404` it can't explain. Until both have loaded, and whenever it can't be sure, it asks
the API server, and that `404` is not stored. That stays so for a missing type of a group and
version that the API server serves itself (`v1`, `apps/v1`) or that an extension API server serves:
nothing tells Snowplow when such a type appears.

## Write stages run only on a user's request

A **write** stage (any verb but `GET`, `HEAD`, `OPTIONS`, `TRACE`) is sent
only when a user (or a controller, with its own credential) calls `/call`.
Snowplow's own background work — the cache refresher, the prewarm walks and
seeds, the content prewarm, the pagination drain, and the revalidation of a
stale cached answer — resolves the same RESTActions but **never sends their
write stages**, whatever credential the stage uses (snowplow's
ServiceAccount, an `endpointRef` Secret, an external URL). The refused stage
gets an entry, a text, in the list under its `errorKey`, and that background result is never
stored or served.

- A RESTAction that **declares** a write stage is never stored, whether or
  not a given `/call` sent the write (an iterator with no items, a resolve
  that stopped early because an `endpointRef` Secret is missing). Every
  `/call` runs it, and the background never prewarms or refreshes it. This
  holds for a widget that uses it too, including a widget that opted into the
  external cache (`krateo.io/external-cache-ttl-seconds`, #915).
- The external cache (`krateo.io/external-cache-ttl-seconds`) applies only when
  every stage that reached an endpoint used a named `endpointRef` with its own
  credential. A stage with no `endpointRef`, a stage with `exportJwt: true` and a
  call to snowplow itself all carry the requester, so the answer can differ per
  user: the widget is not cached, even if its other stages are eligible (#1221).
- A `/call` that snowplow makes to itself on behalf of background work
  carries `X-Snowplow-Background: 1`, so that call refuses write stages too.
  Snowplow sends the header only to itself and strips it from every other
  request.

## A stage that forwards the caller's token

A stage with `exportJwt: true` forwards the token of the person who asked. Snowplow's
background work was asked by nobody, so such a stage **isn't sent** then (#1870): not
with snowplow's own token, and not without a token. Snowplow uses its own token for
its calls to itself.

- The list under the stage's `errorKey` gets a `401` whose message says that the stage
  was not sent. The other stages run as usual.
- An answer that lacks the stage is never stored or served, so a page that needs one
  is built when a person opens it, with their token. A stage that has nothing to call
  (an iterator with no items) lacks nothing, and that answer can be stored.
- A `/call` that snowplow makes to itself with its own token carries
  `X-Snowplow-No-Caller: 1`, so the stages of that call that forward a caller's token
  aren't sent either. Snowplow adds the header to its calls to itself and removes it
  from calls to other servers.
- For the services that the install lists, the stage presents a token made out to that
  service instead: [target-tokens.md](target-tokens.md).

## A write that is not sent fails

A write stage that snowplow refuses to send never reads as a success
(#1112). Before any request leaves, snowplow refuses a call whose `path`,
`payload` or a header did not render (a jq error, e.g. `tonumber` on a
non-number, or an unrendered `${…}`), and a rendered path that lost a segment
its template meant to fill (#288): an empty namespace (`/namespaces//`), or
an empty last segment on a `PUT`/`PATCH`/`DELETE` (a trailing `/`, which would
turn a by-name delete into a collection delete). That holds for every stage,
a named `endpointRef` to another cluster's apiserver included. Only on a
stage with no `endpointRef` (this cluster's apiserver) is a name or namespace
that is not a valid Kubernetes name refused as well: an external API's ids
(`/api/v2/tickets/Ab_12`) are not judged as Kubernetes names. Constrain caller
input in the template itself.

For a **read** the refused call is skipped and the page renders what it can.
The stage fails with the same reasons as a write (#1116). On a stage with
`continueOnError` and no `endpointRef`, a refused path (`InvalidPath`, or an
unrendered `${...}`) does not stop the answer from being cached: it stays the
same until the RESTAction or the data it read changes, and then it is
refreshed. A jq error does stop it.
For a **write** each refused call (one item of an iterator
included) fails the stage with reason `InvalidPath` or `TemplateError` in
`X-Snowplow-Stage-Outcomes`, an entry of its own in the list under the stage's
`errorKey` (code 400), and, without `continueOnError`, the resolve's status (see
"The HTTP status"). A write stage that sent fewer calls than planned, with no
other failure recorded, fails the same way with reason `NotSent` and code 500,
but adds one entry for the whole stage. A write stage that depends on a failed
one is `Skipped`. An iterator write with **zero** items has nothing to send and
succeeds.

## Redirects and credentials

A stage's request never goes to another host (#1106). When an endpoint
answers a redirect to another origin (scheme, host and port), snowplow does
not follow it, whatever the endpoint's credential (token, basic auth, client
certificate, AWS signature) and whatever the stage's `headers`: any header
can carry a credential (`X-Api-Key`, `PRIVATE-TOKEN`, an `exportJwt` bearer),
and the HTTP client would forward it. The stage fails with `502`, naming the
redirect. A redirect within the endpoint's own origin is followed. A stage
with no `endpointRef` (this cluster's apiserver, a snowplow-held credential)
follows no redirect at all (#723). An endpoint that legitimately redirects
elsewhere (a CDN, a moved host) must be given its final URL.

snowplow is stricter here than the plumbing library other Krateo components
use, on purpose, so a RESTAction that works through plumbing can still fail
here:

- plumbing lets a credential follow a redirect from `http` to `https` on the
  same host. snowplow refuses it like any other change of origin: give the
  endpoint its `https` URL.
- the endpoint Secret's `pass-credentials-on-redirect` key has no effect in
  snowplow. A redirect to another origin is refused with or without it.

## Which addresses an endpoint can dial

snowplow refuses to dial these addresses, on every stage and every `/call`, with
or without a credential (#1131):

| Refused | Why |
| --- | --- |
| `169.254.0.0/16`, `fe80::/10` | link-local, including the cloud metadata service |
| `0.0.0.0`, `::` | unspecified |
| `224.0.0.0/4`, `ff00::/8` | multicast |

The v4-mapped IPv6 spellings of these are refused too. Loopback and private
ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7`) are allowed:
in-cluster services (`*.svc.cluster.local`) and on-prem endpoints live there.

The check runs on the address actually dialled, after DNS. A hostname that
resolves to a refused address is refused, however it is spelled, and a name that
changes its answer is checked again on each dial. If a name resolves to several
addresses, a refused one is skipped and the others are tried. A name that does not
resolve is never dialled, and fails as a DNS error.

A refused stage fails with reason `DestinationRefused` in
`X-Snowplow-Stage-Outcomes` and an entry with code `502` in the list under its `errorKey`, naming the address
and its range. Without `continueOnError`, the same `502` and text answer the
`/call`. Nothing is sent and the dial is not retried. A write that depends on the
stage is `Skipped`. A background refresh of a refused stage stops at its first
attempt: the cached entry stays resident as known-stale, the failure counts as
`destination_refused` in `snowplow_refresh_failed`, and the next change to its
data tries again. There is no setting and no allowlist: to fix it, point the
endpoint at an address the policy allows.

With a proxy (the Secret's `proxy-url`, or the process's `HTTP_PROXY`), the address
checked is the proxy's, because that is the address dialled.

## jq templating of `path`, `payload` and `headers`

A stage's `path`, `payload` and each `headers` entry may embed a **jq template**
delimited by `${ ... }`. The template is evaluated against the shared resolve
dict (previous stage outputs + `extras`) before the request is issued; a plain
string without the delimiter is passed through verbatim. (`endpointRef.name`
supports the same templating. Whether literal or templated, it may never
name a per-user credential Secret; see below.)

### A value in a `path` is one segment (#1123)

The `path` template is a **template**: its string literals are what you wrote,
and every value it splices in (`+ .x`, `"\(.x)"`, or a whole `${ .path }`) is
**exactly one path segment** — or, after the template's `?`, **exactly one query
value**. Values come from the caller (`extras`), from earlier stages and from
iterator elements, and the request goes out with the stage's credential, so a
value must never decide what that credential is used for.

| A value spliced into… | is rendered as | and refused (not dialed) when |
|---|---|---|
| the path (before the template's `?`) | one segment, escaped like `url.PathEscape` (`?` → `%3F`, `#` → `%23`, `%` → `%25`, space → `%20`) | it contains `/`, or the segment it lands in is `.` or `..` |
| the query (after the template's `?`) | one query value: `&`, `=`, `+`, `;`, `#`, `%`, space and non-query characters are escaped | never |

A clean value (a name, a namespace, a number, a UUID, `system:admin`) renders as
itself. For an apiserver path (`/api/…`, `/apis/…`) a value that needed an
escape is refused too: the apiserver decodes the path before it reads the
namespace, resource and name, and no valid one contains `%`.

What counts as **your text** rather than a value: a string literal, an
interpolated string, `+` of those, parentheses, an `if` whose branches are
those, the right side of `|` or of `E as $x | …`, and a variable bound to one of
those (`(if .range == "1h" then "1%20HOUR" else "6%20HOUR" end) as $iv` keeps
`$iv` your text), or a literal key of an object of them (`$w.bk`). Anything
else — `.x`, `.x // "default"`, `(.x | f)`, a function call, a variable bound to
a value — is a value.

**A value that holds several segments must be declared.** Either split it into
single values (the right form for an `apiVersion`, which is `group/version`):

```yaml
path: ${ (.apiVersion | split("/")) as [$g, $v] | "/apis/" + $g + "/" + $v + "/" + .resource }
```

or declare it with `segments(E)`, which keeps `/` between pieces and still
escapes each piece and refuses a `.` or `..` piece:

```yaml
path: ${ segments(.path) }      # the iterator yields a whole path
```

`segments()` lets the value choose **how many** segments it is. Never use it on
caller input for a stage whose credential the caller does not hold (an
`endpointRef`, or a `userAccessFilter` stage, which dials with the
ServiceAccount): split the known shape instead. `segments()` is valid only
spliced into the path, never in the query.

**A value you encoded yourself is not encoded again.** `.x | @uri` (and
`@uri "...\(.x)..."`) renders as jq wrote it, so `"/search?q=" + (.q | @uri)`
sends one value, escaped once. In the path it is still one segment: an encoded
`/` is refused like a `/`. Any other format (`@base64`, `@sh`, …) is a value.

**A query parameter is declared in the template:**
`"/events?limit=200&composition_id=" + .uid` encodes `.uid` as one value. A
whole path that carries its own query (`${ .path }` with `?…` inside) is
refused; move the query into the template and pass only the values.

A refused value makes no call. Like every refused item (#1116) it **fails its
stage** with `InvalidPath` and an entry with code 400 in the list under the stage's
`errorKey`; without
`continueOnError` it fails the RESTAction. It is counted in `/debug/vars`
`snowplow_malformed_dial_skipped_total.path_value_refused`.

**Edge cases of `segments(E)`:**

| `E` is… | renders | |
|---|---|---|
| `null`, missing or `""` | refused: one empty piece is an empty segment | `"/" + segments(.p)` and `"/a/" + segments(.p) + "/z"` make no call |
| `a//b`, `a/` or `/` | refused: every piece is one segment, so an empty piece is an empty segment | |
| `/a/b` where it opens the path | `/a/b`: that leading `/` is the root, not an empty piece | `${ segments(.path) }`. After other text it is an empty piece: `"/x/" + segments(.p)` is refused |
| a number, boolean, array or object | a template error: nothing is sent, the stage fails with `TemplateError` | convert it yourself: `segments(.n \| tostring)` |

`segments()` in the query is refused for every `E`, `null` included.

**An expression that leaves a path segment empty makes no call.** `"/v2/tickets/"
+ .id` with `.id` empty, null or missing would name the collection, not one
ticket, and a write there could reach every ticket. So it is refused, on every
verb, for a stage with an `endpointRef` and for one that dials this cluster
alike. It doesn't matter where the empty comes from: a value, an `if` branch, or
a literal `""`.

| With `.x` empty, null or missing | |
|---|---|
| `"/a/" + .x`, `"/a/" + .x + "/z"`, `"/" + .x + "/z"`, `.x + "/z"` | refused: the segment holds nothing |
| `"/a/" + .x + "?q=1"` | refused: the path ends at the `?` |
| `"/a/" + .x + "-b"`, `"/a" + .x` | sent: the segment has other text, so `.x` is empty *inside* it |
| `"/a?q=" + .x` | sent: a query value is not a segment |
| `"/a/\(.x)"` with `.x` null | sent as `/a/null`: jq's interpolation of null is the text `null`. `""` is refused |
| `"/a/" + (if (.x // "") == "" then "" else .x end)` | refused: the `""` branch leaves the segment after `/a/` empty |
| `(if (.x // "") == "" then "/a/" else "/a/" + .x end)` | refused: the `/` is in the branch, and the segment after it is still empty |
| `"/a" + (if (.x // "") == "" then "" else "/" + .x end)` | sent as `/a`: the `/` is inside the branch, so no segment is empty |
| `(if (.x // "") == "" then "" else "/" + .x end) + "/z"` | sent as `/z`: nothing comes before the path's first `/`, so no segment is empty |
| `(if (.x // "") == "" then "" else "/" + .x end) + "?q=1"`, the same with `"/"` or `"/?q=1"`, `"" + "/"` | refused: no path follows the root, so the request would read the endpoint's root |
| `(if (.x // "") == "" then null else "/" + .x end) + "/z"` | refused: `null` is a value, not your text, so write `""` here |

The rule asks whether an expression contributed to a segment and left it empty,
not what the rendered text looks like. An expression is a value, the text of an
`if` branch, or a literal `""`, which writes nothing. A `/` or a `//` in a string
literal outside an `if` is your own text: this rule neither refuses nor excuses
it, and the checks every literal path goes through still apply (a stage that
dials this cluster refuses a `//`, and a write that ends in `/`). The same text
in an `if` branch counts as that branch's, so `(if .c then "/a//b" else "/c" end)`
is refused when the branch is taken.

A value of spaces is not empty: it renders `%20`, one segment. A stage that
dials this cluster refuses it like any other escape, and a named endpoint
receives `/a/%20`. Check for it yourself if it can occur.

**An optional part holds its own `/`.** `segments()` does not make a value
optional: the `/` before it is your text and stays, so `"/v2/tickets/" +
segments(.x)` would still name the collection, and an `if` around the value
alone leaves that `/` behind in the same way. Use one of:

```yaml
# Put the "/" inside the branch, so that the part is absent as a whole.
path: ${ "/apis/g/v1/things" + (if (.name // "") == "" then "" else "/" + .name end) }
```

```yaml
# Or gate the stage: an iterator with no elements has nothing to call and succeeds.
dependsOn:
  iterator: '[ {name: .name} | select((.name // "") != "") ]'
path: ${ "/apis/g/v1/things/" + .name }
```

**A template that renders no path makes no call.** `${ segments(.path) }` with
`.path` null or `""` renders nothing, and so does a template with no output
(`${ empty }`). Dialling that would read the endpoint's root with the stage's
credential.

Both are refused on every stage. The stage fails with `InvalidPath` and a 400,
which is the same failure as a refused value above: nothing is stored for it, and
it is counted as `snowplow_malformed_dial_skipped_total.empty_interp`. A prewarm
runs with no `extras`, so a stage whose path comes only from `extras` fails
there. To make that stage quiet rather than failed, gate it with an iterator
that yields no element when the value is absent.

A stage that has no `path` at all has no template and is unchanged. `${ .path }`
without `segments()` is one value, and jq's `tostring` of null is the text
`null`.

### jq builtins snowplow adds (#1664)

Every jq program snowplow runs (a stage `filter`, an iterator, a `path`,
`payload`, `headers` or `endpointRef.name` template, and a widget's
`widgetDataTemplate` / `resourcesRefsTemplate`) is compiled with the same set of
extra builtins, so each is available everywhere with one meaning:

| builtin | input | output |
|---|---|---|
| `sha256` | a string | the lowercase hex SHA-256 of its UTF-8 bytes (64 characters). Any other input (`null`, number, boolean, array, object) is a jq error: nothing is converted. |

`sha256` is pure: the same string always gives the same digest.

#### Reading the caller's own object by a hashed username (the S7 pattern)

A per-user object can be named by a digest of the username, for example a
dashboard layout in ConfigMap `krateo-user-layouts/dashboard-<first 16 hex of
sha256(username)>`. The username reaches the RESTAction as a widget's declared
identity, never as client input:

```yaml
# the Widget: declares the identity it depends on, and points at the RESTAction
spec:
  identityContext: [username]
  apiRef: { name: dashboard-layout, namespace: demo-system }
---
# the RESTAction: the stage reads the caller's own ConfigMap
spec:
  api:
    - name: layout
      path: ${ "/api/v1/namespaces/krateo-user-layouts/configmaps/dashboard-\(.username | sha256 | .[0:16])" }
      errorKey: layoutError      # a missing ConfigMap maps to a default
      continueOnError: true
```

The security contract:

- **The stage is dialled as the caller.** Give it no `endpointRef` and no
  `userAccessFilter`. The Kubernetes apiserver then answers the GET with the
  caller's own credential, so RBAC on that ConfigMap name is the authorization.
- **The username is a lookup key, not an authorization.** A widget with
  `identityContext: [username]` gets `username` from the authenticated JWT; a
  `?extras=username=...` the client sends is replaced. A direct `/call` of the
  RESTAction with a forged `?extras=username=...` computes another user's name,
  and the apiserver answers that GET with a 403 for the caller, never with the
  other user's data.
- With an `endpointRef` (a ServiceAccount or third-party credential) or a
  `userAccessFilter` stage the read is no longer made as the caller, and the
  contract does not hold: do not use this pattern there.
- The cell is per user (the declared `username` is folded into the cache key),
  a ConfigMap created or updated later marks the cell for refresh, and an RBAC
  grant for the caller rotates the caller's key, so a cached 403 is not served
  after a grant.

### `endpointRef` never names a per-user credential

A stage's `endpointRef` may never name a per-user credential Secret: the
session `<user>-clientconfig` or the step-up `<user>-clientconfig-stepup`.
This holds for every RESTAction, stored or sent inline as a draft, for both
literal and templated names (a templated name is checked after it is
rendered and normalised), and for every stage, including a
`userAccessFilter` stage, which does not use its `endpointRef` at all. Snowplow refuses such a stage before it reads the
Secret: the stage fails, the resolve stops there, and the refusal is logged
as `endpointRef refused: it names a per-user credential Secret` (with the
RESTAction and the stage, never the Secret or its namespace) and counted in
`snowplow_endpointref_per_user_refused_total{provenance}` at `/debug/vars`.

To call the Kubernetes API as the requesting user, omit `endpointRef`.
Snowplow then uses the caller's own credential: the step-up one when the
caller has stepped up, the session one otherwise.

## Example

```yaml
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata:
  name: example-restaction
spec:
  api:
    - name: get-user
      endpointRef:
        name: user-endpoint
        namespace: default
      verb: GET
      path: /users
      continueOnError: false

    - name: update-user
      dependsOn:
        name: get-user
      endpointRef:
        name: user-endpoint
        namespace: default
      verb: PUT
      path: '${ "/users/" + (.["get-user"].items[0].id | tostring) }'
      headers:
        - "Content-Type: application/json"
      payload: '${ {status: "active"} }'

  filter: ""
```
