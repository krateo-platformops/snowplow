## 2026-12-23 — the in-memory credential lookup recovers after a failed LIST or WATCH start (#1959)

snowplow keeps the Secrets of authn's namespace in memory. One failed LIST, or one WATCH that could
not be started, turned that copy off until the pod restarted: from then on every signed-in request
read its Secret from the apiserver, stored answers included, and so failed when the apiserver did.
The copy is now used again after the next successful list, by the rule the other informers have
(`watchHealed`). It is used only once what is in memory was built from that list, so a sign-in ended,
or a Secret changed or deleted, during the gap is seen first. If no Secret in the cluster changed in
between, the new list can carry the same position as before; the copy then waits for the next change or
the apiserver's next bookmark (about once a minute), and the apiserver is asked until then.

New state `secrets_watch_broken` (0 or 1) on `snowplow_informer_servable`. `cache.secrets.watch.broken`
is now logged once per such period instead of once per pod; `cache.secrets.watch.recovered` (Info) ends
it. Controller health had the same flag, but nothing in production read it: it now only keeps its
warning to one line per pod.
