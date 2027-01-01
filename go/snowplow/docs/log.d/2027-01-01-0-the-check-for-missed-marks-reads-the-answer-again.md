## 2027-01-01: the periodic check no longer counts an answer that was renewed while it ran

`missed_mark_healed_total` counts answers that were not told of a change of what they read. The check that finds them goes over the stored answers while the pod works. An answer that was renewed in the meantime, or whose change was still being handled, was counted too, and was refreshed once more for nothing. Now the check looks at the stored answer again before it counts it, and leaves a change that is still being handled to its next run. A mark that is really lost, also one that a panic took, is counted and healed as before.

A check that finds some writes one WARN line, `cache.missed_marks.healed`: how many (`found`), and how many of each class (`by_class`).
