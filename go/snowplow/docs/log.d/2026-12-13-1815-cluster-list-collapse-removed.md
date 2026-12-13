## 2026-12-13 — the cluster-list collapse and its boot prewarm are removed; cluster-wide lists stay fresh (#1815)

Two defects. First, an iterator stage that lists a resource namespace by namespace was
answered with ONE cluster-wide list (the "collapse"), so each item got every namespace the
caller may list instead of only its own. Second, the cluster-wide cell that the collapse and
the boot prewarm wrote was not refreshed after an object was added or changed in another
namespace, so a direct cluster-scope list kept answering the old set.

The collapse is removed: each iterator item is its own call, answered from that namespace's
cell. When the resource is informer-served, that cell is incremental and no item dials the
apiserver. The Step 7.5 cluster_list boot prewarm is removed with it. The only writer of a
cluster-wide cell is now the normal content fill, which keeps it incremental when the
resource is informer-served. The refresher's cluster_list queue now wakes an idle worker
when work arrives.

Removed log lines: `cluster_list.*` (dispatch, cell warm and cold fallback, gate denials,
shape checks, async populate, `cluster_list.prewarm.*`). `/readyz` and
`snowplow_phase1_readiness_exit` still publish `cluster_list_prewarm_ms`, which is now always
`-1`. The `cluster_list_gvr_probe` key is removed from `snowplow_nondial_jq_error_total`.

Before the full resolves, the content pass now warms each distinct literal stage call (a GET
of a fixed path on this cluster) once, through the content layer. The warm never sends the
stage's call to the apiserver. It may start the type's informer (its LIST and WATCH, plus one
discovery confirm for a LIST), as a customer's first read of the type would; no Secret informer
is ever started. A call whose type's informer has not synced yet (the warm itself started it)
is warmed once more after the full resolves, once the type has synced, within the phase-1
budget. New log line `content.prewarm.literal_stages` (counts: `restactions`, `stages`,
`calls`, `warmed`, `not_servable`, `not_synced`, `error`, `retried`, `retried_warmed`; times:
`elapsed_ms`, `retry_ms`). New field `literal_stages_ms` in `/readyz` and
`snowplow_phase1_readiness_exit`: the time that warm took (both rounds, the sync wait
included), part of `content_prewarm_ms`.
