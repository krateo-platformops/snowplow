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
is ever started. A call whose type's informer has not synced yet (typically the warm itself
started it) is warmed once more after the full resolves: the pass waits for those types
together, bounded like one sync pass of the Step 7 barrier (`PHASE1_SYNC_PASS_GRACE_SECONDS`,
`PHASE1_SYNC_QUIESCENCE_SECONDS`), confirms each type not yet confirmed as soon as it has
synced (at most one discovery read per group/version, each group/version on its own), waits for those confirms only for what is
left of that pass, and retries every call whose type is then servable.
Types the Step 7 barrier already waited on are not waited on again. A call whose type's
informer could not be registered at all (a retired CRD version, a type discovery says cannot
be watched) is counted `not_servable`. New log line
`content.prewarm.literal_stages` (counts: `restactions`, `stages`, `calls`, `warmed`,
`not_servable`, `not_synced`, `error`, `waited_types`, `unsynced_types`, `retried`,
`retried_warmed`, `dropped`; `confirm_late`: a discovery confirm was still running when the
round stopped waiting; times: `confirm_budget_ms`, how long it waited for the confirms after the
sync wait, 0 when a type used the whole pass, so `confirm_late` with 0 means no time was left,
not a slow discovery; `elapsed_ms`, `retry_ms`). It is Info, or Warn exactly when the second round left cells cold
(`dropped` > 0 or `retried_warmed` < `retried`). New fields
in `/readyz` and `snowplow_phase1_readiness_exit`: `literal_stages_ms` (the first round) and
`literal_stages_retry_ms` (the second round: its sync wait, discovery confirm and retries),
both parts of `content_prewarm_ms`.
