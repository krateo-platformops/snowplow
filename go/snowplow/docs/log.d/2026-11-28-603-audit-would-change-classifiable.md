## 2026-11-28 — #603 audit: every would_change case is now classifiable

The shadow audit's `deps.list_narrow.would_change` line carried only the key hash, the two
digests and the sizes, so 52,883 lines over 7 days could not be told apart. It now also carries
the cell (class, dispatched CR and `namespace/name`), the avoided edges, the trigger GVRs with the
field paths that differed between the old and new object, and the first differing JSON path of the
body. Paths only, never values, bodies or identity, and an object key is named only if a schema
snowplow holds declares it (otherwise `[*]`); every list is bounded and says when it was cut
([observability](../go/snowplow/docs/architecture/observability.md), "Key `slog` events"). No
behaviour change: the shadow still marks exactly as before.
