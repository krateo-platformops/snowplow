## 2027-01-02: the allowed origins can be set

New chart value `cors.allowedOrigins` (`CORS_ALLOWED_ORIGINS`): the origins whose pages may read snowplow's answers in a browser. The default is `["*"]`, every origin, as before.

- Each entry is written as a browser sends it: `https://portal.example.com`, with the port only if it isn't the usual one, and without a `/` at the end. The chart refuses anything else when it is rendered, and snowplow doesn't start with it. Both name the entry.
- With a list, a page of a listed origin gets its own origin in `Access-Control-Allow-Origin`, so it can use the session cookie too (`/refreshes`, `/telemetry/v1/traces`, for people with its grant `/debug/*`). Pages of other origins can't read the answers.
- `Access-Control-Allow-Credentials` goes only to listed origins, no longer with `*`, so an install where a page at another address uses the session cookie has to add that page's origin to the list.
- A gateway in front of snowplow with a CORS policy of its own decides: give it the same origins, and let it allow credentials for them if a page at another address uses the session cookie.
- Requests that don't come from a page in a browser are answered as before.

How to set it: `docs/configuration.md`, "The allowed origins".
