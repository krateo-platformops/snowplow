## 2026-11-29 — dirty marks and the events behind them, by GVR (#1659)

A change in refresh load could not be traced to the resource that caused it: no dirty-mark series carried the GVR.
`snowplow_deps_dirty_mark_events_by_gvr_total{gvr}` and `snowplow_deps_dirty_mark_marks_by_gvr_total{gvr}` now count,
at the point where a watch event becomes marks, the events that marked at least one key and the keys marked, by the GVR of
the changed object (a fan-out is `marks / events`). The label is the GVR alone. The series set is the watched-GVR set plus one
closed bucket `__other__` for an unwatched or unknown GVR. `/debug/vars` shows the same rows under
`by_gvr`, replacing the old marks-only map. The hot path stays lock-free.
