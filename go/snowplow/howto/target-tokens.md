---
type: Guide
title: Tokens made out to a target
description: The chart value targetTokens, with which a stage that forwards the caller's token presents one that authn made out to the service it calls.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [authn, restaction, configuration]
timestamp: 2026-12-29T00:00:00Z
---

# Tokens made out to a target

A RESTAction stage with `exportJwt: true` forwards the token of the person who asked.
For the services listed in the chart value `targetTokens`, it presents another token of
the same person instead, which authn issues for that service. Off by default: with an
empty list every such stage forwards the person's own token.

## Set it

```yaml
targetTokens:
  - address: http://reports.reporting.svc.cluster.local:8080
    audience: reports.reporting
```

- `address` is the scheme, host and port of the `server-url` in the service's endpoint
  Secret. No path. Upper and lower case, a missing default port, a dot after a full name and the
  short forms of a Service (`reports.reporting`, `reports.reporting.svc`) are the same
  address. A short form with a dot after it is not the Service. Any other name or IP
  address of the service is another address: list each one that an endpoint uses. Two
  addresses can have the same audience.
- `audience` is what the token's `aud` holds: a DNS name such as `<service>.<namespace>`,
  or an `https` URI. In authn, the `ServiceAccount` mapping of snowplow must name it too
  (next section).
- snowplow doesn't start when an entry is not valid, when an address is there twice, or
  when an entry is snowplow itself. The log says which entry and why.

A RESTAction can't choose the audience, and the name of its endpoint plays no part.

## The mapping in authn

The mapping is the `ServiceAccount` object of authn (`serviceaccount.authn.krateo.io`) for
snowplow's ServiceAccount. The chart makes it as `snowplow-seed`, without the part below. Add
it there. It allows delegation and names the audience in two lists:

```yaml
spec:
  delegation:
    allowed: true
    audiences: [reports.reporting]
    tokenOnlyAudiences: [reports.reporting]
```

`tokenOnlyAudiences` needs authn and authn-crds 0.118.0 or later. With `audiences` alone, authn
also makes a client certificate and a Secret at each exchange. The service doesn't use them,
and the 2 seconds of an exchange are often too short for them.

## What a stage does

- It asks authn (`POST /delegate`) when it sends, and uses the token until shortly
  before it ends. Requests for the same person and service at the same moment share one
  exchange. Tokens are held in memory only.
- When there is no token, the call isn't sent. The stage fails under its `errorKey` with
  a `502` that says why. A stage with several items doesn't ask again for the others.
- An exchange ends after 2 seconds. When authn answers `429` or `503` with `Retry-After`,
  that person's exchange for that service isn't sent again before that time, but the wait
  is never longer than 10 seconds. A stage that needs it before then fails at once. Other
  people and other services don't wait. So when authn has reached its limit for everybody
  (`signInLimit`), each person still sends one request per service and wait.
- A token that was issued is valid until it ends, after at most 15 minutes. A person who
  signed out, or is blocked, gets no new one.
- A call with such a token follows no redirect. The stage fails with `502`; under its
  `errorKey` is the code of the redirect, without where it goes.
- An endpoint of a listed address that names a proxy (`proxy-url`) gets no token: nothing
  is sent, and the stage fails with `502`.
- A write that isn't sent has an audit record that says so.
- Background work has no caller, so the stage isn't sent
  ([restactions.md](restactions.md#a-stage-that-forwards-the-callers-token)).
- The answer is the person's own, as with their own token: it is never stored.

## A proxy for the whole pod

snowplow's requests follow the `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` of its pod. That
holds for the exchange with authn, which carries the person's own token and snowplow's, and
for the call to the service, which carries the token made out to it. When the pod has a
proxy, put the hosts of authn and of the listed services in `NO_PROXY`.

## Check that a service gets no other token

An endpoint that reaches a listed service by a name that is not listed gets the person's
own token. While the list is not empty, `snowplow_caller_token_calls_total` counts the calls
that carry the caller's own token to a server that is neither listed nor snowplow itself.
The first such call of a stage logs at WARN `calls of a stage carry the caller's own token`,
with the names of the RESTAction and the stage.

1. Open the pages that use the service.
2. The figure stays at 0: nobody's own token went to another server.
3. The figure is above 0: look up each RESTAction and stage of those lines, and the
   `server-url` of its endpoint. When it is the service, list that address too.

The figure is one for all servers: when other services get the own token as intended, check
the lines, not the figure. A line is written once per stage while the pod runs, and only
with the cache on. A RESTAction that isn't stored in the cluster (a draft) is counted only.

## Watch it

`snowplow_target_token_exchanges_total{outcome}` counts the exchanges, and
`snowplow_target_token_exchange_ms{outcome}` says how long they took.

| `outcome` | Meaning |
|---|---|
| `issued` | authn issued a token |
| `refused` | authn answered `4xx`. The code is in the stage's error, the cause in authn's log (table below) |
| `rate_limited` | authn answered `429` |
| `unavailable` | no connection, or a `5xx`. A `503` without `Retry-After`: authn couldn't read the person's session again |
| `timeout` | no answer within 2 seconds |
| `unusable` | the answer held no token for this person and service |
| `deferred` | not sent: the wait that authn asked for, for this person and service, was not over |

What a `4xx` can mean:

| Code | Cause in authn's log | What to do |
|---|---|---|
| `400` | `InvalidTarget`: the mapping doesn't list the audience | Add it to the mapping |
| `401` | `SessionEnded`: the sign-in was ended | The person signs in again |
| `401` | `SubjectTokenInvalid`: the person's token is not valid, or too old | The person signs in again |
| `403` | `DelegationNotAllowed`: the mapping doesn't allow delegation | Set `spec.delegation.allowed` |
| `403` | `AccountBlocked`: the person is blocked | An administrator of authn decides |
| `403` | another cause: often one of authn's rules on names or groups, or snowplow has no mapping | Look up the cause in authn's documentation |
