# Frontend integration: figures from services outside Kubernetes, shown at once and then renewed

A `/call` whose RESTAction asks a service outside Kubernetes (a stage with an
`endpointRef`) takes as long as that service. Snowplow keeps the last good
response of such a service for up to one hour. A page that opens may ask for an
answer made with it, and then ask again for the live one.

Only the service's response is reused. What the caller may read and the data of
the cluster are determined again for each `/call`. A widget whose author
lets its answer be stored for a time is the exception: openings with the same
permissions that wait for the same computation share its answer, with `Age`.
A stored answer isn't ended by a write, so the annotation doesn't belong on a
widget that shows what a person has just changed.

The code: `internal/resolvers/restactions/api/external_response_kept.go`.

## 1. Gate on the capability

Send the header only where `GET /capabilities` lists `call.olderResponse`. An
older snowplow doesn't allow a browser to send `Cache-Control`, and the browser
then refuses the whole call.

## 2. The two reads

| Read | Request header | Answer |
|---|---|---|
| Opening | `Cache-Control: max-stale` | At once, with the kept response where there is one. `Age` says how many seconds old the oldest one is. Where there is none, the service is asked. |
| Second, only if the opening's answer had `Age` | `Cache-Control: stale-if-error=3600` | The service is asked. If it fails, the kept response is used, and `Age` says so. |
| Any other | none | Live. |

- The second read's answer is final, with `Age` or without: don't follow it with
  another one. So there is no loop and no timer.
- `Age` is absent when the answer has no kept response in it.
- Both words take a number of seconds. More than one hour counts as one hour.
- These words are for `GET /call` and `POST /call/read`, for RESTActions and
  widgets.

## 3. What the page has to do

- An answer with `Age` never counts as fresh in the page's own store.
- Keep the figures of the opening, with their time, until the second read has
  brought new ones. Keep them too when the second read fails, or when it is a
  200 with a failed stage (`X-Snowplow-Stage-Outcomes`).
- Show the time: now minus `Age`.
- After its own write a page reads without `max-stale`.

## 4. When there is no kept response

Nobody has got a good answer to exactly the same request within the last hour;
the endpoint's Secret changed; the service answered 401 or 403 to that Secret
since; a write went through snowplow to that endpoint since (only the copy of
snowplow that made it knows of it; every request but a read method counts, also a `POST`
that only reads); the response said `no-store` or `private`; snowplow restarted; or the
request contains the current time to the second, so that no two are the same. A
stage that sends the caller's own sign-in is always live.
