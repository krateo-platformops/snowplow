## 2027-01-02: the allowed origins can be set

New chart value `cors.allowedOrigins` (`CORS_ALLOWED_ORIGINS`): the origins whose pages may read snowplow's answers in a browser. The default is `["*"]`, every origin, and with it the answers have the same headers as before.

- Each entry is written as a browser sends it: `https://portal.example.com`, with the port only if it isn't the usual one, and without a `/` at the end. The chart refuses anything else when it is rendered, and snowplow doesn't start with it. Both name the entry.
- With a list, a page of a listed origin gets its own origin in `Access-Control-Allow-Origin`, so it can use the session cookie too (`/refreshes`, `/telemetry/v1/traces`, `/debug/*`). Pages of other origins can't read the answers.
- Requests that don't come from a page in a browser are answered as before.

How to set it: `docs/configuration.md`, "The allowed origins".
