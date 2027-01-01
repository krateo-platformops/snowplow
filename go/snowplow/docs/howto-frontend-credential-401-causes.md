# Frontend integration: every 401 snowplow refuses before dispatch says why (#1029, #1076, #1560, #1934)

This guide is for a frontend session, and for any other client of snowplow
(oasgen's RDC, scripts). It answers two questions about a 401 from snowplow:

1. **Was anything dispatched?** Did snowplow refuse the request before sending
   anything upstream, or did the 401 come back from upstream, possibly after a
   write had already happened?
2. **What should the portal do?** Log in again, step up again, exchange a
   delegated token again, or none of these.

The rule is short:

- **A 401 whose `details.causes[0].reason` is one of the ten in section 2**
  is a snowplow refusal **before dispatch**. Nothing was sent upstream: no
  apiserver call, no RESTAction stage, no write.
- **Any other 401** (no `details`, or a reason outside the ten) is one
  snowplow does **not** vouch for. It may have been relayed from upstream
  after the request was dispatched, and a write may already have happened. Do
  **not** drop the token and replay the request on it.

Everything below comes from the handler code:

- `internal/handlers/middleware/userconfig.go` (`UserConfig`: token check,
  Secret selection, the NotFound branch);
- `internal/handlers/middleware/refreshauth.go` (`RefreshAuth`: the
  header-or-cookie token check);
- `internal/handlers/middleware/credential_status.go` (the closed set and the
  Status it writes);
- `internal/credsecret/credsecret.go` (which Secret a token reads, #994 and
  #1560: `Select`);
- `internal/handlers/call.go`, `internal/handlers/dispatchers/restactions.go`
  and `internal/credhttp/upstream_refusal.go` (relays of an upstream 401;
  section 3 lists them all).

The #1029 contract was agreed on that issue: authn emits its causes in
`details.causes[0].reason`, the RFC 9470 header carries no `acr_values`, the
body is the contract and the header is optional. #1076 extends the same shape
to every pre-dispatch 401.

The SPA references are to `frontend-draganddrop/frontend` main as of
`9441551`, which includes frontend #562: `ui/src/utils/authFailureCause.ts`
and `ui/src/hooks/useCatchError.tsx`.

## 1. Where the pre-dispatch 401s come from

Two middlewares run before any handler. Each one either refuses the request
with a cause, or lets it through. Nothing upstream is contacted before they
let it through.

**`middleware.UserConfig`** reads a bearer token from the `Authorization`
header, validates it, then reads the caller's own credential Secret from
AUTHN_NAMESPACE. It guards:

- `GET /call` and `POST /call/read`;
- the `/call` write routes (`POST`, `PUT`, `PATCH`, `DELETE /call`, and
  `/call/dry-run`);
- `GET /list`;
- `GET /export` and `POST /export`;
- `GET /rbac`;
- `POST /jq`;
- `GET /api-info/names`, `GET /capabilities` and `GET /swagger/`.

**`middleware.RefreshAuth`** reads the token from the `Authorization: Bearer`
header or, if there is none, from the session cookie (`REFRESH_SESSION_COOKIE`,
default `krateo-session`). It validates the token and reads no credential; from the
Secrets in memory it asks only whether the sign-in was ended (section 2j). It
guards:

- `GET` and `POST /refreshes` (SSE);
- `POST /telemetry/v1/traces` (browser RUM);
- the `/debug/*` surface.

Which credential Secret `UserConfig` reads depends only on the **validated
JWT's `act` and `groups`**:

| token | Secret read |
|---|---|
| carries `act` (a delegated token, authn `/delegate`, #1560) | the delegated credential for the person, the token's outermost actor (`act.sub`) and the token's set of groups (order and repeats don't matter; two sign-ins of one person whose groups differ read different Secrets), named by plumbing's `endpoints.DelegatedSecretName`: `delegated-` and 64 hex digits |
| no `act`, `groups` contains `krateo:loa:2` (a step-up login, authn `POST /oidc/stepup`) | `<user>-clientconfig-stepup` |
| any other token | `<user>-clientconfig` |

A delegated token has no step-up branch and no fallback: whatever its groups,
it reads only its delegated credential, never the person's session Secret.
The same choice is made by a RESTAction stage that dials the caller's own
credential, so the middleware and the stage never use different credentials
for one token.

A delegated credential is used only when plumbing's
`endpoints.CheckDelegatedCredential` holds for the token: its
`authn.krateo.io/username` and `authn.krateo.io/actor` annotations name the
token's subject and outermost actor; its client certificate's CN is the
subject, the certificate is valid now, and its Organizations are exactly the
token's `groups` as issued (compared as sets). authn writes this Secret with
no labels, and snowplow reads none. If snowplow's informer copy fails the
check (for example, it still holds the version a re-exchange just replaced),
snowplow re-reads that Secret from the apiserver once and uses it if that
copy passes. That happens only right after a re-exchange: while the informer
is current it adds no apiserver read.

`<user>` is the exact username when it is a valid Secret name (authn#140),
and otherwise, or for a Secret written before authn#140, the username made
DNS-1123 compatible (`john.doe` → `johndoe`). Snowplow tries the exact name
first, then the other one where they differ (#1382). A Secret found under
either is used only when it is provably the requester's: its
`authn.krateo.io/username` annotation names the requester and, when it holds
a client certificate, the certificate's CN does too; a Secret without the
annotation counts when its certificate's CN is the requester. Any other
Secret, for example `johndoe`'s Secret when `john.doe` asks, is treated as
missing.

If no such Secret is in snowplow's informer, snowplow re-reads the names from
the apiserver. If none is found there (NotFound, or found but not the
requester's), the credential is missing, and the 401 names the first, exact,
name.

- **Step-up case.** Two facts here come from authn, and snowplow cannot verify
  them:
  - Per authn, the step-up credential lives about 15 minutes, so the usual
    reason is that it expired and authn removed it.
  - Per authn, the step-up JWT expires no later than the credential (its `exp`
    is clamped to the certificate's NotAfter). So an expired step-up JWT is
    normally `TokenExpired`, not `StepUpRequired`.
- **Session case.** The session Secret was deleted, for example by an admin or
  by a logout on another device.
- **Delegated case.** The delegated credential is absent, or is not authn's
  credential for this person through this actor
  (`DelegatedCredentialMissing`); or it is theirs but has expired (authn
  issues it for about 600 seconds) or carries other groups than the token
  (`DelegatedCredentialMismatch`). Either way, the client exchanges the token
  again through authn's `/delegate`.
- **Ended.** The person's sign-in was ended after the token was issued
  (`SessionEnded`, any kind of token; section 2j).

## 2. The closed set

Snowplow emits exactly these ten reasons, and every one of them means
**nothing was dispatched**:

| reason | emitted when | middleware | `WWW-Authenticate` | portal outcome |
|---|---|---|---|---|
| `TokenMissing` | no bearer token: no `Authorization` header, one whose scheme is not `Bearer`, or `Bearer ` with an empty token (and, on `RefreshAuth` routes, no session cookie either) | both | `Bearer` (no error code) | **log in** |
| `TokenInvalid` | the token failed validation: malformed, bad signature, wrong algorithm | both | `Bearer error="invalid_token"` | **log in again** |
| `TokenExpired` | the token is correctly signed but expired | both | `Bearer error="invalid_token"` | **log in again** (the session-resume flow) |
| `KeyNotPublished` | the token names a signing key (`kid`) that authn no longer publishes: authn's key set, fetched after the token was issued, does not hold it. The key was retired, for example to revoke the tokens it signed. No retry makes the token valid | both | `Bearer error="invalid_token"` | **log in again** |
| `TokenAudienceMismatch` | the token verified, but its `aud` names other recipients only, or is an empty list (a token with no `aud` is accepted); section 2i | both | `Bearer error="invalid_token"` | **configuration fault**: tell the admin; never "log in again" |
| `SessionCredentialMissing` | a valid token without `krateo:loa:2`; its session credential Secret is missing. On `GET /refreshes` without a query (section 2j): the person has neither a session nor a step-up Secret, whatever kind the token is | `UserConfig`; `RefreshAuth` for that question only | `Bearer error="invalid_token"` | **log in again** |
| `StepUpRequired` | a valid token with `krateo:loa:2`; its step-up credential Secret is missing | `UserConfig` | `Bearer error="insufficient_user_authentication"` | **prompt to step up** |
| `DelegatedCredentialMissing` | a valid token with `act`; its delegated credential Secret is missing, or is not authn's credential for this person through this actor | `UserConfig` | `Bearer error="invalid_token"` | **exchange the token again** (`/delegate`) |
| `DelegatedCredentialMismatch` | a valid token with `act`; its delegated credential is this person's and actor's, but its certificate has expired or its groups are not the token's | `UserConfig` | `Bearer error="invalid_token"` | **exchange the token again** (`/delegate`) |
| `SessionEnded` | a valid token issued before the person's sign-in was ended, whatever kind it is; or one that cannot be compared with that moment (section 2j) | both | `Bearer error="invalid_token"` | **log in again**, never step up |

`TokenExpired` is only reported once the signature has been verified. An
expired token signed with the wrong key is `TokenInvalid`.

`KeyNotPublished` is reported before the signature or the expiry is looked
at: a token signed with a retired key is `KeyNotPublished` whether or not it
has also expired. It needs plumbing v1.36.0 (krateo-platformops/plumbing#63);
before it, the same token was a `503` (section 4). A retired key still in
snowplow's cached key set keeps verifying until the set is refreshed, so a
revocation reaches snowplow within the cache TTL (`jwt.cacheTTL`, `5m` by
default).

Each example below is byte-identical to the wire (a snowplow test checks
it). `alice` stands for the caller's username.

### 2a. TokenMissing

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"missing authorization header","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"TokenMissing","message":"no bearer token was presented; log in"}]}}
```

The challenge is a bare `Bearer`: RFC 6750 §3.1 says a request that carried
no authentication information gets no error code.

The `message` field differs by case, and is not a contract:

| case | `UserConfig` routes | `RefreshAuth` routes |
|---|---|---|
| no header | `missing authorization header` | `missing credentials: no bearer header or session cookie` |
| a non-Bearer scheme | `invalid authorization header format` | `missing credentials: no bearer header or session cookie` |
| `Bearer ` with an empty token | `token is invalid` (unchanged from before) | `missing credentials: no bearer header or session cookie` |

### 2b. TokenInvalid

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"token is invalid","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"TokenInvalid","message":"the bearer token is not valid; log in again"}]}}
```

### 2c. TokenExpired

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"token is expired","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"TokenExpired","message":"the bearer token has expired; log in again"}]}}
```

### 2d. KeyNotPublished

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"token is invalid: token is unverifiable: error while executing keyfunc: token signing key is not published: JWKS at http://authn.example/.well-known/jwks.json, fetched at 2026-11-10T09:30:00Z, holds no key for kid \"key-1\"; the token was issued at 2026-11-10T09:00:00Z","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"KeyNotPublished","message":"the bearer token's signing key is no longer published; log in again"}]}}
```

The `message` is plumbing's error text, as for every cause: here it names
authn's JWKS URL, when snowplow fetched the key set, the token's `kid` and when
the token was issued. It is not a contract; do not parse it. (The snowplow test
substitutes the URL and the two times, after checking each against what the
test set up.)

### 2e. SessionCredentialMissing

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"secrets \"alice-clientconfig\" not found","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"SessionCredentialMissing","message":"the session credential is missing; log in again"}]}}
```

Before #1076 this case sent no `WWW-Authenticate` header. It now sends
`Bearer error="invalid_token"`. The body is unchanged.

### 2f. StepUpRequired

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="insufficient_user_authentication"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"secrets \"alice-clientconfig-stepup\" not found","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"StepUpRequired","message":"the step-up credential is missing or expired; step up again"}]}}
```

### 2g. DelegatedCredentialMissing

`alice`'s delegated token, issued through the actor `my-agent`:

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"secrets \"delegated-a4d6011698e0658a0df9755b91f9ff6c82b3b20bf9df2e39c78bdd0d462e7b8d\" not found","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"DelegatedCredentialMissing","message":"the delegated credential is missing; exchange the token again"}]}}
```

The `message` names the delegated Secret, a SHA-256 of the username, the actor and the token's set of
groups. It goes only to the caller holding that token. Snowplow scrubs the name
from its own logs. A Secret that exists but is someone else's gets the same
answer, under the same name.

### 2h. DelegatedCredentialMismatch

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the delegated credential does not match the token's groups","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"DelegatedCredentialMismatch","message":"the delegated credential has expired or does not match the token; exchange the token again"}]}}
```

For an expired credential the `message` is `the delegated credential has
expired`. Neither names a Secret or an identity.

### 2i. TokenAudienceMismatch

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"token is invalid: token is for another audience","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"TokenAudienceMismatch","message":"the bearer token was issued for another recipient; this is a configuration fault, not a login problem"}]}}
```

The token verified, and its `aud` claim names other recipients only (or is an
empty list). Snowplow is called `<service>.<namespace>` (`snowplow.krateo-system`
in the standard install; the chart's `TOKEN_AUDIENCE`). A token with **no**
`aud`, which every sign-in, step-up and service-account token is, is accepted,
and so is one whose `aud` lists snowplow's name, alone or among others. Neither
`message` names an audience, a service or a caller. Signing in again does not
help: it is the same kind of token again, so the portal shows it as a
**configuration fault** (tell the administrator; the token was issued for
another recipient), never as "log in again", and it is not in
`LOGIN_REPLAY_CAUSES`. Snowplow counts these refusals
(`snowplow_token_audience_mismatch`, by the token's signed actor class) and,
on an audited route, writes one audit row: denied, reason `audience_mismatch`
(audit v0.17.0), naming the sender and its signed class from the token, which
verified. A token that does not verify is counted and never a row.

### 2j. SessionEnded

```http
HTTP/1.1 401 Unauthorized
Content-Type: application/json
WWW-Authenticate: Bearer error="invalid_token"

{"kind":"Status","apiVersion":"v1","status":"Failure","message":"the sign-in was ended after this token was issued","reason":"Unauthorized","code":401,"details":{"causes":[{"reason":"SessionEnded","message":"the sign-in was ended; log in again"}]}}
```

authn can end a person's sign-in (authn#260), for example when they are removed
from a group. It writes the moment on the person's credential Secrets
(`authn.krateo.io/valid-after`), takes the credential out, and keeps the moment
there at every later sign-in. Snowplow refuses a token whose `iat` is before that
moment, also after the person has signed in again: the older token would
otherwise work again, with the groups it was issued with. From authn 0.88.0 the
moment is one second after the write, rounded up to a full second, so it can lie
up to 2 seconds ahead when snowplow sees it. Snowplow compares it with the
token's `iat` only, never with the clock: an older token is refused at once, and
one issued at the written moment or later is served. authn itself refuses a
sign-in before the moment, so signing in again can fail for up to 2 seconds after
a sign-out, and works then. Refused too, with this cause: a token without an
`iat` once there is such a moment, and every token of a person whose moment
cannot be read (the `message` then says so). A person with no such moment is
served as before.

- **Any kind of token.** A session, a step-up and a delegated token are refused
  alike. A new sign-in is what helps, so the portal treats the cause as
  absolute: it signs in again even when the request carried the step-up token. A
  delegated client needs the person to sign in again before it exchanges. authn
  also deletes the delegated credential, so a delegated token can still get
  `DelegatedCredentialMissing` when nothing about the person is in memory. A new
  exchange writes that credential again, so a delegated token is always compared
  with the person's own Secrets: in memory, or on the apiserver when the memory
  can't be trusted.
- **authn answers the same reason** at its own endpoints, for a sign-in that was
  ended while it was under way.
- **On both middlewares.** `/debug/*` and the browser telemetry intake check only
  the token, and refuse it as well: `/debug/*` authorizes by the groups written
  in the token, and one rule for every token is simpler than a list of
  exceptions. The check is done in memory and adds no apiserver call.
- **An open `/refreshes` stream is closed** when the moment arrives. There is no
  special event: the stream ends as a lost connection does, the client connects
  again, and that request answers `SessionEnded`. The client must not go on
  reconnecting on this cause.
- **It ends with its token as well**, armed or idle, with or without an end of the
  sign-in: the reconnect with the same token is then the ordinary `TokenExpired`.
- **A credential that disappears without such a moment** (its Secret deleted by
  hand, for example) is `SessionCredentialMissing` on the next `/call`. The routes
  that check only the token have nothing to compare: `/refreshes`, open or new,
  `/debug/*` and the telemetry intake accept it until it expires. authn's "end" and
  "block" write the moment in the same update that takes the credential out, so
  neither leaves a person in that state.
- **The portal is ready for it:** frontend main maps `SessionEnded` to
  `reauthenticate` in `BY_REASON` (`ui/src/utils/authFailureCause.ts`).
- **How soon.** When snowplow's watch on the credential Secrets has delivered the
  change: normally well under a second. There is no guaranteed maximum while that
  watch is broken. Until snowplow has noticed the break, every request is judged
  by what was last seen. Once it has, a request that needs the caller's
  credential is checked on the apiserver each time, for a delegated token with
  one more read for the person's session Secret; an open stream, a new stream,
  `/debug/*` and the telemetry intake are still judged by what was last seen. A
  stream carries only cache keys, never content. With `CACHE_ENABLED=false` those
  routes check the token alone; the others read the apiserver as above.
- **Another service can ask** whether a sign-in still stands: `GET /refreshes` without a query
  ([the live-refresh guide](howto-frontend-live-refresh-sse.md), §12). That question has answers of its
  own: a person without a credential Secret gets `SessionCredentialMissing`, and while
  snowplow can't tell, the answer is `503`.
- **Counted, without a name:** `snowplow_sign_in_refusals` (`session-ended`,
  `sign-in-undated` for a token without an `iat`, `sign-in-unreadable`) and `snowplow_refresh_streams_ended_sign_in`. A
  `sign-in-unreadable` above zero means a broken annotation on a credential
  Secret: that person cannot use snowplow until it is repaired. On an audited
  route the row is denied, `session_ended` (audit v0.31.0); a token without an
  `iat`, and a moment that cannot be read, are `session_credential_missing`.

### 2k. What is guaranteed

- **The body is the contract.** Read `details.causes[0].reason`.
- **The set is closed.** Snowplow writes no other reason on a 401. A future
  reason would be a contract change, announced like this one.
- **The cause is chosen by snowplow, never copied.** It comes from what the
  middleware itself established: whether a token was presented, the token
  validator's typed error, and the validated token's groups and `act` (the same input
  that chose the Secret), and, for a delegated token, the outcome of
  `endpoints.CheckDelegatedCredential`, and what `endpoints.CheckValidAfter` said
  of the token's `iat`. It is never taken from the request
  body or from an upstream answer. A token without `krateo:loa:2` can never
  receive `StepUpRequired`, and a token without `act` can never receive a
  `Delegated*` cause; a token of either kind can receive `SessionEnded`.
- **Existing readers are unaffected.** `kind`, `apiVersion`, `status`,
  `message`, `reason:"Unauthorized"` and `code:401` are byte-identical to the
  plumbing Status snowplow sent before, in the same order. `details` is
  appended after them. `error.data.message` in `useCatchError` reads exactly
  what it read before.
- **`causes[0].message` is for humans.** It is a fixed English sentence with no
  identity in it. Do not branch on it.
- **`message` is unchanged.** For the credential causes it still names the
  caller's own Secret (as before, and only ever sent to that caller), except
  `DelegatedCredentialMismatch` and `SessionEnded`, whose messages name nothing.
  Do not parse it.
- **The header is optional.** A bare `Bearer` (no token presented) and
  `Bearer error="invalid_token"` (a token presented and refused) are the RFC
  6750 §3.1 challenges. `Bearer error="insufficient_user_authentication"` is the RFC 9470
  step-up challenge, with **no `acr_values`**: `krateo:loa:2` is authn's group,
  not an IdP ACR value. Portal behaviour must never depend on the header. Most
  401s reach `useCatchError`, which has no headers. Only `useWidgetQuery.ts`
  and `sseClient.ts` hold the `Response`.
- **The header is readable same-origin only.** `WWW-Authenticate` is
  deliberately not in snowplow's CORS `ExposedHeaders` (`snowplowCORSOptions`
  in `main.go`). The portal is served same-origin through the gateway, where
  the header is readable. A cross-origin caller gets `null` from
  `res.headers.get('WWW-Authenticate')`. That is fine, because nothing may
  depend on the header; the body carries the cause either way.

## 3. A 401 without a snowplow cause: snowplow does not vouch that nothing was dispatched

A 401 with no `details`, or with a reason outside the ten, is one snowplow
does not vouch for. It may be an upstream 401 snowplow relayed, a route
mounted without its auth middleware (no route is, today), or a hop in front
of snowplow.

Snowplow relays an upstream 401 in five places. Each one writes a Status whose
`details` is cut down to Kubernetes' documented field causes and
`retryAfterSeconds` (the 13 reasons of `metav1.CauseType`; see
`howto-frontend-call-dryrun-raw.md`, section 3a). So a relayed 401 **never**
carries a snowplow pre-dispatch cause (the ten) or a `WWW-Authenticate`
header, even when the upstream body or headers carry one; it may carry a
documented Kubernetes field cause the upstream gave. Snowplow tests send a
forged cause and challenge from upstream on the first two paths and check that
both are dropped. The relays are:

- **A raw `/call` passthrough** (`internal/handlers/call.go`). The apiserver
  answered 401 to the call snowplow sent with the caller's credential. On a
  write, the call was sent and audited before the 401 came back.
- **A RESTAction stage** (`internal/handlers/dispatchers/restactions.go`,
  #709). A stage without `continueOnError` got a 401 from upstream, and the
  filter needs that stage's value. The stage's 401 then becomes the `/call`'s
  own 401. Earlier stages **have already run**, including any write stage (a
  `POST` stage before it, for example).
- **A widget dependency**
  (`internal/handlers/dispatchers/widgets_resolve_error.go`;
  `docs/howto-frontend-widget-dependency-status.md`). It answers with the
  dependency's 401 and no pre-dispatch cause.
- **An export** (`passThroughCallFailure` in `internal/handlers/export.go`).
  It passes through the inner `/call` lane's failure, and that lane runs
  without the auth middleware, so its 401 can only be one of the relays
  above.
- **The discovery of `GET /list`** (`internal/handlers/list.go`). The apiserver
  answered 401 to a discovery read sent with the caller's own credential. The
  body has none of the upstream's text. Nothing was written. For a request
  without a token (the public identity) the 401 is about snowplow's own token,
  and `/list` answers 500.

What this means for a client:

- **Do not drop the token and replay** the request because of a 401 without a
  snowplow cause. On a write, a replay can send the write twice.
- The portal may keep its current handling of such a 401 (the session-resume
  flow). That flow re-authenticates; it must not re-send the failed write by
  itself.

## 4. Edge cases and fallback

- **A 503** means the JWT signing key could not be resolved: authn's JWKS is
  unreachable or malformed, or the token names a key id that the key set may
  simply predate (the token was issued after snowplow last fetched the set, as
  at a key rotation; the next fetch finds the key), or the token has no `iat`,
  or snowplow's latest fetch of the set failed. Its message is always
  `token signing key unavailable`. It carries no cause and no
  `WWW-Authenticate` header, and it is retryable. Nothing was dispatched. A
  key id absent from a set fetched successfully **after** the token was issued
  is not a 503: it is the 401 `KeyNotPublished` (section 2).
- **A 503 with `Retry-After`** on `/refreshes`, the browser telemetry intake or
  `/debug/*` means snowplow can't tell at the moment whether the token still
  counts. Ask again; it says nothing about the person, so it carries no cause and
  must not start a new sign-in. `/call` is not affected.
- **A 500 with no `details`** from the credential re-read: the apiserver
  answered 403 or 5xx, the snowplow pod cannot build its in-cluster config, or
  the Secret is malformed. Snowplow does not know the credential is missing,
  so it invents no cause. Treat it as today's 500.
- **A credential deleted after the middleware read it.** The middleware reads
  the credential once, before the handler runs. If the Secret disappears while
  the request is already being resolved (for example, the step-up credential
  expires mid-request), a stage that dials the caller's own credential gets a
  401 from upstream. That 401 is **relayed**, so it carries no pre-dispatch cause
  (section 3):
  - if the stage has `continueOnError`, or the filter does not need it, the
    failure shows inside the response: in the RESTAction's stage outcomes, or
    as a failed widget dependency;
  - otherwise it **becomes the `/call`'s own 401**, without a cause, and
    earlier stages have already run.

  The next request gets the pre-dispatch 401 with its cause.
- **An unknown `causes[0].reason`** (a future value, `""`, `null`, or a
  reason from something other than snowplow): the portal gives it the plain
  401 handling (sign in again). It is **never** a reason to replay a request
  automatically: snowplow does not vouch that nothing was dispatched (section
  3). Never prompt for step-up on an unknown reason.
- **A burst of concurrent 401s** from one expired credential: every in-flight
  request gets the same cause. Raise one prompt, the same way
  `raiseSessionExpired` already de-duplicates.

## 5. One parser for snowplow and authn

The authn reasons are authn's. They come from authn's own endpoints, never
from snowplow. They are listed here only so that one parser covers both
components. Keep them distinct; never collapse them into one.

| reason | emitted by | HTTP | portal outcome |
|---|---|---|---|
| `TokenMissing` | **snowplow** | 401 | log in |
| `TokenInvalid` | **snowplow** | 401 | log in again |
| `TokenExpired` | **snowplow** | 401 | log in again (session resume) |
| `KeyNotPublished` | **snowplow** | 401 | log in again |
| `TokenAudienceMismatch` | **snowplow** | 401 | **configuration fault**: tell the admin; never log in again |
| `SessionCredentialMissing` | **snowplow** | 401 | log in again (session resume) |
| `StepUpRequired` | **snowplow** | 401 | **prompt to step up** |
| `DelegatedCredentialMissing` | **snowplow** | 401 | the delegated client exchanges the token again |
| `DelegatedCredentialMismatch` | **snowplow** | 401 | the delegated client exchanges the token again |
| `SessionEnded` | **snowplow**, and **authn** at its own endpoints | 401 | log in again, never step up |
| `InsufficientAssurance` | **authn** (`POST /oidc/stepup`) | 403 | prompt to step up |
| `StaleAuthentication` | **authn** (`POST /oidc/stepup`) | 403 | **re-authenticate** |
| `StepUpNotEnabled` | **authn** | 403 | **configuration fault**: tell the admin; never prompt |
| `StepUpMisconfigured` | **authn** | 500 | configuration fault: tell the admin; never prompt |
| `IssuanceFailed` | **authn** (its login endpoints) | 500 | **server fault**: the caller authenticated, but authn could not issue the credential or sign the token; retrying may work |

## 6. Code example (TypeScript)

### 6a. The portal: `ui/src/utils/authFailureCause.ts`

Frontend main already classifies a 401 by `details.causes[0].reason`
(frontend #562):

- `CatchError.data.details.causes` carries the body's cause into
  `useCatchError`;
- `authFailureCauseOf(body, { origin, tokenKind })` maps the reason to an
  `AuthFailureAction` (`reauthenticate`, `step-up`, `configuration-fault`,
  `server-fault`) through `BY_REASON`;
- `useCatchError` calls `raiseSessionExpired(cause)`.

It already knows `SessionCredentialMissing`, `StepUpRequired` and authn's
reasons, including `IssuanceFailed`. An unknown or absent reason falls back
to `reauthenticate`.

The one change left for the portal is the four token reasons. Today they
fall to that default, which is the right action for a session token.

They need a rule of their own, not four more `BY_REASON` rows, because they
are a different kind of cause. **The classification rule:**

- **An absolute cause** names a fault that is the same whoever asked:
  `StepUpRequired`, `SessionCredentialMissing`, `SessionEnded`, and authn's `StepUpNotEnabled`
  and `InsufficientAssurance`. The reason alone is the answer, so a table
  keyed on the reason (`BY_REASON`) is right for it.
- **A relative cause** says only that the credential **this request
  presented** was absent, invalid, expired or signed with a retired key:
  `TokenMissing`, `TokenInvalid`, `TokenExpired`, `KeyNotPublished`. The
  right action depends on which credential that was. A
  table keyed on the reason alone is wrong for it; the client must combine
  the reason with the token kind it sent.

The concrete case is an expired **step-up** JWT. It now answers
`TokenExpired`, because it is rejected at token validation, before any
Secret is chosen. (The `authFailureCauseOf` comment still expects it to
arrive with no reason at all.) `authFailureCauseOf` lets a recognised reason
win over `tokenKind`. So a `BY_REASON` row `TokenExpired → reauthenticate`
would show a full sign-in for a session that is still valid, when the right
action is to step up again.

So let `tokenKind` decide every relative cause:

```ts
// ui/src/utils/authFailureCause.ts

export const AUTH_FAILURE_REASONS = {
  // ...the existing entries, unchanged...
  /** snowplow: no bearer token was presented (#1076). */
  tokenMissing: 'TokenMissing',
  /** snowplow: the bearer token failed validation (#1076). */
  tokenInvalid: 'TokenInvalid',
  /** snowplow: the bearer token is correctly signed but expired (#1076). */
  tokenExpired: 'TokenExpired',
  /** snowplow: the bearer token's signing key is no longer published (plumbing v1.36.0). */
  keyNotPublished: 'KeyNotPublished',
} as const

/**
 * RELATIVE causes: about the token the request presented, not about the
 * caller. The reason alone does not decide the action; tokenKind does.
 * Every other reason is ABSOLUTE and stays in BY_REASON.
 */
const TOKEN_STATE_REASONS: ReadonlySet<string> = new Set([
  AUTH_FAILURE_REASONS.tokenMissing,
  AUTH_FAILURE_REASONS.tokenInvalid,
  AUTH_FAILURE_REASONS.tokenExpired,
  AUTH_FAILURE_REASONS.keyNotPublished,
])

// in authFailureCauseOf, right after `reason` is computed:
if (reason !== null && TOKEN_STATE_REASONS.has(reason)) {
  return { action: tokenKind === 'step-up' ? 'step-up' : 'reauthenticate', reason }
}
```

**Not reachable yet.** Today's portal sends no step-up token. According to
the frontend owner, no caller on frontend main `9441551` passes
`tokenKind: 'step-up'`, so every request carries the session token. Two
things follow:

- `StepUpRequired` cannot reach the portal yet: snowplow emits it only for a
  token carrying `krateo:loa:2`;
- the `step-up` branch above is dormant: every relative cause resolves to
  `reauthenticate`.

Both become live once the portal sends step-up tokens. Adopting the rule now
means that change needs no second edit here.

### 6b. Automatic replay: oasgen's RDC, or any client that retries

A client that re-sends a request by itself must gate the replay on
**membership** in the closed set, never on "a cause is present". Only the
six reasons a fresh login fixes may trigger "drop the token, log in, replay":

```ts
// The ten snowplow pre-dispatch causes (#1029, #1076, plumbing v1.36.0, #1560, #1596, #1934): nothing was dispatched.
export const SNOWPLOW_PRE_DISPATCH_CAUSES = [
  'TokenMissing',
  'TokenInvalid',
  'TokenExpired',
  'KeyNotPublished',
  'TokenAudienceMismatch',
  'SessionCredentialMissing',
  'StepUpRequired',
  'DelegatedCredentialMissing',
  'DelegatedCredentialMismatch',
  'SessionEnded',
] as const

// The six a fresh login fixes. StepUpRequired is NOT one of them: a login does
// not restore a step-up credential, so re-login-and-replay would loop, or would
// re-send the request under the session credential instead.
export const LOGIN_REPLAY_CAUSES = [
  'TokenMissing',
  'TokenInvalid',
  'TokenExpired',
  'KeyNotPublished',
  'SessionCredentialMissing',
  'SessionEnded',
] as const

const has = (set: readonly string[], c: string | null): c is string => c !== null && set.includes(c)

/** The cause as a non-empty string, or null (absent, "", null, not a string). */
export function causeOf(body: unknown): string | null {
  const causes = (body as { details?: { causes?: { reason?: unknown }[] } } | null | undefined)?.details?.causes
  const r = Array.isArray(causes) ? causes[0]?.reason : undefined
  return typeof r === 'string' && r.length > 0 ? r : null
}

/** True only for a 401 whose cause is one of snowplow's ten: nothing was dispatched. */
export function refusedBeforeDispatch(status: number, body: unknown): boolean {
  return status === 401 && has(SNOWPLOW_PRE_DISPATCH_CAUSES, causeOf(body))
}

/** True only when a fresh login fixes it AND nothing was dispatched. */
export function replayAfterLogin(status: number, body: unknown): boolean {
  return status === 401 && has(LOGIN_REPLAY_CAUSES, causeOf(body))
}
```

```ts
// the client's 401 handling
if (replayAfterLogin(res.status, body)) {
  await dropTokenAndLogin()
  return retryOnce() // safe: snowplow sent nothing upstream; a second 401 is surfaced, not replayed
}
if (res.status === 401 && causeOf(body) === 'StepUpRequired') {
  return startStepUp() // the step-up flow owns what happens next; never re-login-and-replay
}
// Anything else (no cause, an unknown cause, "", null): surface it. A cause outside
// snowplow's ten (a FieldValueInvalid, say) belongs to the upstream: display it, and
// never treat it as a login instruction. Never replay:
// snowplow does not vouch that nothing was dispatched, and a write may have happened.
```

At the two sites that hold the `Response` (`useWidgetQuery.ts`,
`sseClient.ts`), you may additionally log
`res.headers.get('WWW-Authenticate')` for diagnostics (same-origin only; see
section 2k). Do not branch on it.

**A delegated client** (an agent holding a token from authn's `/delegate`)
handles the two `Delegated*` causes the same way, with "exchange again" in
place of "log in": nothing was dispatched, so it may exchange the person's
token for a fresh delegated token and retry once. They are not in
`LOGIN_REPLAY_CAUSES`, because a fresh login does not mint a delegated
credential; only a new exchange does.

## 7. How to see it

Token causes, with no setup:

```sh
curl -si "$SNOWPLOW/call?apiVersion=templates.krateo.io/v1&resource=restactions&namespace=ns&name=ra" \
  | sed -n '1p;/^WWW-Authenticate/p;$p'
```

The output is `HTTP/1.1 401`, a bare `WWW-Authenticate: Bearer`, and a body
whose `details.causes[0].reason` is `TokenMissing`. Send
`-H "Authorization: Bearer not.a.jwt"` for `TokenInvalid` (with
`WWW-Authenticate: Bearer error="invalid_token"`), or an expired JWT for
`TokenExpired`. A JWT that authn signed with a key it has since stopped
publishing gives `KeyNotPublished` once snowplow's key set has been refreshed
(within `jwt.cacheTTL`).

Credential causes: against a test user, with a valid step-up JWT, delete the
user's `<user>-clientconfig-stepup` Secret in AUTHN_NAMESPACE and call any
`UserConfig` route:

```sh
curl -si -H "Authorization: Bearer $STEPUP_JWT" "$SNOWPLOW/call?apiVersion=templates.krateo.io/v1&resource=restactions&namespace=ns&name=ra" \
  | sed -n '1p;/^WWW-Authenticate/p;$p'
```

The reason is `StepUpRequired`, with the step-up challenge. Repeat with a
session JWT whose session Secret is deleted: the reason is
`SessionCredentialMissing`, with the `invalid_token` challenge.

The snowplow tests that pin all of the above:

- `internal/handlers/middleware/predispatch_401_1076_test.go` (token causes on
  both middlewares, the six Status fields against upstream, the 503);
- `internal/handlers/middleware/predispatch_401_keynotpublished_test.go`
  (`KeyNotPublished` on both middlewares against a real JWKS key source, a
  rotation that revokes the old key, and the neighbours that stay a 503 or
  `TokenInvalid`);
- `internal/handlers/middleware/credential_status_1029_test.go` (credential
  causes, and every example in section 2 against the wire);
- `internal/handlers/middleware/credential_status_closedset_1076_internal_test.go`
  (the set is closed);
- `internal/handlers/dispatchers/predispatch_401_relay_1076_test.go` (a stage
  401 after a write carries no pre-dispatch cause, even a forged one);
- `internal/handlers/call_401_relay_1076_test.go` (a passthrough 401 carries
  no pre-dispatch cause, even a forged one);
- `internal/handlers/middleware/userconfig_delegated_1560_test.go` (a
  delegated token reads its delegated credential from the informer and the
  apiserver, a stale informer copy is re-read once, and each outcome gets its
  cause);
- `internal/handlers/middleware/session_ended_1934_test.go`,
  `internal/handlers/refreshes_sign_in_1934_test.go`,
  `internal/handlers/refreshes_token_expiry_1934_test.go` and
  `internal/handlers/dispatchers/session_ended_l1_hit_1934_test.go`
  (`SessionEnded` on both middlewares, an open stream that closes, and no stored
  answer for an ended token);
- `internal/resolvers/restactions/api/delegated_credential_1560_test.go` (a
  RESTAction stage under a delegated token dials the same delegated
  credential, and a named `endpointRef` to a delegated Secret is refused).
