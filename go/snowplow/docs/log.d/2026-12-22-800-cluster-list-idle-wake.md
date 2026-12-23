## 2026-12-22 — a shared list is refreshed at once, also when the refresher is idle (#800)

A change to a cluster_list cell (a cluster-wide list many users share) was queued on its own
priority tier, but idle workers sleep on the normal tier and nothing woke them. The list stayed
stale until an unrelated refresh happened to arrive: three minutes in the comparison run of #1883,
and #1883 removes much of the work that woke the workers by accident. Every add to the tier (a mark,
a rate-floor release, a retry) now wakes an idle worker, as for the tier of open pages. Keys that
arrive together share one wake, so a woken worker wakes the next one while more waits than it takes
itself. The order of the tiers, the places each side may hold and the rate floor are unchanged, and
nothing polls.
