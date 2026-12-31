# Frontend integration: pages served without a token (the public identity, #1334)

This guide is for the frontend session building a page that must load with no
sign-in, such as a public "request access" page. When the install opts in,
snowplow serves a request that carries no `Authorization` header as one
dedicated identity, the **public identity**. What that identity may read is
decided by ordinary Kubernetes RBAC. Snowplow has no allowlist of pages, paths
or widget kinds.

Everything below comes from the code: the middleware
`internal/handlers/middleware/public_identity.go` and `userconfig.go`, the
passthrough in `internal/handlers/call.go`, the route wiring in `main.go`, and
the chart value `publicIdentity.enabled` (`helm/snowplow`). The tests named in
each section are the proof.

## 1. What a token-less request gets

Send the request with **no `Authorization` header at all**.

| Install | Answer |
|---|---|
| `publicIdentity.enabled: false` (the default) | `401`, cause `TokenMissing`, exactly as before (`howto-frontend-credential-401-causes.md`) |
| `publicIdentity.enabled: true` | the request is served as the public identity: `200` for what RBAC grants it, `403` for anything else |
| enabled, but snowplow may not impersonate the identity (the grant is missing, for example mid-roll) | `503` |

A `503` on a token-less request means **the page is temporarily unavailable;
try again**. It is never a sign-in problem: don't send the visitor to log in.
Show a page-level "temporarily unavailable" state and retry. Snowplow refused
the request before dispatching anything, so a retry is safe.

The public identity requires the cache. The chart refuses
`publicIdentity.enabled: true` unless `env.CACHE_ENABLED` is `"true"`, and a
binary started with the cache off answers `503`.

Tests: `TestIssue1334_PublicIdentityOff_TokenlessIs401`,
`TestIssue1334_PublicIdentityUnavailableIs503NeverTheServiceAccount`.

## 2. Never send a stale or empty token to mean "public"

The public identity applies only when the header is **absent**. Any
`Authorization` header keeps its 401: an empty value, `Basic ...`, `Bearer `
with nothing after it, a malformed token, a token signed by another issuer, an
expired token, a token signed by a retired key, or a valid token whose session
was revoked. A broken sign-in never silently turns into the public view.

So on a public page, **drop the header**; don't send an empty or old one. On a
signed-in page, a 401 still means "log in again".

Test: `TestIssue1334_BadCredentialNeverFallsBackToPublic`.

## 3. Nothing on the request changes the identity

A token-less request is the public identity, whatever else it carries.
`Impersonate-*` headers, `X-Remote-User` and similar proxy headers, a
`krateo-session` cookie (even one holding a valid token), query parameters and
`extras` keys such as `username` aren't read. If the page needs the visitor's
own identity, the visitor must sign in.

Test: `TestIssue1334_TokenlessRequestCannotNameAnotherIdentity`.

## 4. Which routes accept it

One: `GET /call`. A public page's reads must all be `GET /call`.

Every other route that works for a caller needs a token: `POST /call/read`, the
`/call` write verbs and `/call/dry-run`, `GET`/`POST /export`, `GET /list`,
`POST /jq` and `GET /rbac`. Without an `Authorization` header each answers
`401`, cause `TokenMissing`, whether the public identity is on or not.
`/refreshes` (live refresh) uses its own token-or-cookie check and is not served
to the public identity either.

What that means for a public page:

- **Values from the link.** Frontend 1.8.250 is the minimum for a public page
  that takes values from the part of the link behind the `#`. Older ones read
  them with `POST /call/read` and get the `401`.
- **What doesn't work without a sign-in:** export buttons, actions that hand
  values to the page, values worked out by `/jq`, live refresh, and forms that
  write through snowplow. The request-access form described in #1334 posts to
  identity-lifecycle, not to snowplow.

A route added to snowplow later needs a token too, unless it is opened on
purpose.

Tests: `TestIssue1334_PublicPassthrough_ImpersonatedAndDecidedByRBAC`,
`TestIssue1334_RouteTable_OnlyGetCallServesThePublicIdentity`,
`TestIssue1334_RouteTable_JQNeverServesThePublicIdentity`,
`TestIssue1334_RouteTable_RBACNeverServesThePublicIdentity`.

## 5. Granting a page (for the page's owner, not the frontend)

The identity is user `krateo:public` with the single group
`system:unauthenticated`. Bind a Role to the **user** `krateo:public`, with
`get` and `resourceNames` on the page's widgets and RESTActions (and on what
those read), in the page's namespace (by convention `krateo-public`). Never bind
the group: `system:unauthenticated` is also what an anonymous caller of the
apiserver itself is.

The namespace convention is shared with the frontend. Its short URL
`/public/:slug` resolves the page in the namespace named by a frontend config
value whose chart default is `krateo-public`. Snowplow itself doesn't read that
value: whatever the namespace, RBAC decides.

Grants to `system:authenticated` don't reach the public identity.

A granted RESTAction or Widget runs its stored programs for every visitor, and a
visitor chooses the values they work on: `extras`, `page` and `perPage` are the
request's. Grant only RESTActions written for that: their stages and filters
shouldn't let an `extras` value choose a path or decide how much work is done.
Each value a page really uses has a stored answer of its own, so prefer widgets
that declare no `spec.keyExtras` and don't page. `page` and `perPage` count as
used when a template of the widget or of its RESTAction reads `.slice` or takes
its input as a whole, or when the RESTAction has no `spec.filter`; a RESTAction
that is called directly uses every `extras` value. Snowplow doesn't count requests
per visitor: limit requests per source in front of snowplow, at the gateway.

### Rules for a public page (for operators)

**Nothing checks these rules automatically**: neither snowplow nor the chart
refuses a page that breaks one. Go through the list before a page is granted, and
again when one of its objects changes.

The page's widgets:

1. No `spec.keyExtras`.
2. No reference with `inline: true` in `spec.resourcesRefs`.
3. No template (`spec.widgetDataTemplate`, `spec.resourcesRefsTemplate`) that
   reads `.slice`, takes its whole input (`.`) or calls a function on it
   (`keys`, `del(.x)`, `to_entries`). `.title` and `.rows | length` are fine: the
   function gets a part of the input.
4. No `spec.apiRef`, and no right on a RESTAction. If a page needs one later: its
   `spec.filter` is there and keeps to rule 3, so do the texts of its stages, and
   no stage has `resolve: true`.
5. Nothing in the objects that isn't meant for everybody: a request with
   `raw=true` shows an object as it is stored, with its annotations and `spec`.

The rights:

6. Only for the user `krateo:public`: a Role with `get` and the page's objects in
   `resourceNames`, bound to that user. Never for the group
   `system:unauthenticated`.

The gateway:

7. Without a token it lets through only `GET /call`, and no other route or method.
8. It limits the requests per client address on that route.

A page that breaks rules 1 to 4 still works. But its answers can then depend on the
values of a request, and each value has an answer of its own.

## 6. Caching

The public identity is one cache identity: every visitor shares its cells,
which are keyed like any other identity's and never shared with a signed-in
user's.

Test: `TestIssue1334_CacheKey_OnePublicIdentityFoldingItsGroupSet`.
