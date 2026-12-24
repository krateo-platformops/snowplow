## 2026-12-24 — a stored answer that a refresh replaces while it is being served is labelled `stale`, not `fresh` (#1972)

`X-Snowplow-Serve-Outcome` could say `fresh` on an old answer. A request took the stored answer; before it wrote the header, a refresh stored the new one and removed the mark "out of date"; the request then looked for the mark and found none. It was rare. Now the mark is read together with the answer, under the store's lock, and the header, `stale_served_total` and the stale-push ledger all use what was read there. The old answer can still be served in that moment, now as `stale`; the report on `/refreshes` follows as before.

Three rarer cases removed the mark although the old answer stayed:

- the object behind an answer is gone (404 on every retry): the mark went shortly before the answer did. Both go together now, and the window counts as `dirty_ended_unfresh_evicted`, no longer as `dropped`;
- a rebuild that was refused leaves the answer known as out of date: the next read starts the repair, and the window counts as `declined`, no longer as `evicted`;
- an answer that was stored and marked while its key was being taken from the queue keeps its mark, and the key runs again.

One rare case stays open and is tracked in #1973: an answer whose data changed while it was being built is stored a moment before it is marked, and a read in that moment gets `fresh`.
