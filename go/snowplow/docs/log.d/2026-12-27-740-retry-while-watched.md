## 2026-12-27 — a refresh that failed is tried again while a page is open (#740)

When the refresh of a part fails for good (the source did not answer five times, or refused at once, or one stage failed),
it is tried again while a page shows the part: after 1 second, then 2, 4 and so on up to a minute. When an attempt
succeeds the page gets one event, with the new content behind it. With no page open nothing is tried; a page that opens
starts it again at once. An attempt takes none of the refresher's workers. It waits until a core is free after people,
refreshes and running attempts, but at most 5 s once it is at the head of the line. No refresh of another answer waits
for an attempt.

**Changed:** a change to the same answer is refreshed when its running attempt has ended, after 5 minutes at most by default.

`snowplow_stale_retry_total` counts the attempts under the source `background`. `snowplow_refresher_capped_total` also
counts attempts that waited those 5 s, so it can climb although no counter leaks and people do not hold every core.
