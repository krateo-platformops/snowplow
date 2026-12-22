## 2026-12-22 — an answer that stopped early is never stored as a whole one (#1902)

A RESTAction resolve that stopped before its last stage could be stored as if it were complete.
When the time limit of a prewarm unit, a prewarm pass or a renewal passed between two stages, or
when a stage's `endpointRef` Secret could not be read (on a customer's `/call` too), the later
stages were skipped, no stage error was recorded, and a filter that tolerates missing input turned
the rest into an answer. The stages that never ran left no dependency, so nothing refreshed it.
The same happened when the limit passed while a `userAccessFilter` was checking a list: every item
not yet checked was dropped as if denied. Now each of these is a stage error, which every store
site already declines: the answer is still served to whoever asked, and it is not stored. An answer
whose every stage ran is stored even if the limit passed during the last one. Two follow-ons: a
failed resolve is no longer shared with the other widgets of its RESTAction through the resolve memo
(per-identity denials, declared writes and external answers still are), and a paginated list records
no "sliceable or not" verdict from a resolve that ended early or failed a stage.

Visible effect: a RESTAction whose `endpointRef` Secret is missing for good is resolved on every
visit instead of answering from a stored partial cell. An aborted resolve (a `dependsOn` that names
no stage, or a cycle) is still stored with its `Aborted` outcome.
