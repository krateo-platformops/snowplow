## 2026-12-25 — a complete answer is stored when its client has left (#2024, #1358)

A `/call` whose client leaves is answered 499 and its work was thrown away, also when every read had
ended and only the final filter or the encoding was left. The next call then did all of it again.

- RESTAction: the resolve says whether its context was still alive after the last stage
  (`restactions.ResolveOptions.ReadsComplete`). Only then can no stage, page, item, nested resolve or
  permission filter have been cut.
- Widget: the same for the RESTAction of its `apiRef`. What follows then goes on without the client as
  far as it needs no new read: the templates (they only compute), the references and their permission
  checks, and the status check, when the kinds and the compiled schema they need are in memory. The
  answer counts as complete only if every step ended without an error
  (`widgets.ResolveOptions.ReadsComplete`).
- Such an answer goes through the unchanged store rules, and a waiting identical call finds it. The key
  is the caller's own, as always. The RESTAction inside a widget gets no entry of its own.
- No new read starts for a client that left (`pagebudget.CallerLeft`): neither the discovery of a type
  nor the read of a CRD's schema. A check or a reference that the leaving may have cut fails the whole
  widget; it never becomes "not allowed" or a failed reference.
- Stored nowhere, as before: an answer whose client left before the last read had ended; a widget
  without an `apiRef`, or served from a stored full list, whose client left before its templates; a
  widget with inline children whose client left before they had ended; an answer for which an informer
  would have to be started.
- The widget's templates end at the longest a customer resolve may run (the server's write timeout).
  The 10 s page budget bounds the network, not computing, and has run out by then. The RESTAction's
  final filter has no bound of its own, as before.
- A widget is finished without its client only when the store can take the answer: not with the cache off,
  and not for a caller without a usable key. Then its templates stop at once, as before.
- The client still gets 499 and no body.
- `/api-info/names` starts no lookup for a client that left, and answers 499 like `/call`, not 500.
- `snowplow_customer_serves_total` and its cold and declined series no longer count a call whose client
  left, for RESTActions and widgets.
- #1358: a stage error for a resolve stopped early exists since #1902; its tests now also cover a
  client's leaving.
