## 2026-12-25 — a complete RESTAction answer is stored when its client has left (#2024, #1358)

A `/call` whose client leaves is answered 499 and its work was thrown away, also when every read had
ended and only the final filter or the encoding was left. The next call then did all of it again.

- The top-level resolve now says whether its context was still alive after the last stage
  (`restactions.ResolveOptions.ReadsComplete`). Only then can no stage, page, item, nested resolve or
  permission filter have been cut. Such an answer goes through the unchanged store rules without the
  cancel, and a waiting identical call finds it. Anything else is stored nowhere, as before.
- Nothing runs longer: a stage still stops when the client leaves. If storing would first have to
  start an informer, nothing is stored.
- The client still gets 499 and no body.
- `snowplow_customer_serves_total` and its cold and declined series no longer count a call whose client
  left, for RESTActions and widgets.
- A widget's own answer is not kept: its template, its references and its status check run after the
  RESTAction and stop with the client.
- #1358: a stage error for a resolve stopped early exists since #1902; its tests now also cover a
  client's leaving.
