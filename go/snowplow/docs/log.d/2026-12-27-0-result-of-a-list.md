## 2026-12-27: a stored result is reused only while the list it was cut from is unchanged

A widget that shows a page of a RESTAction's list is cut from the stored full list, and snowplow keeps such results for other widgets with the same page, when it refreshes them and when it prepares them at the start. A kept result is now used again only while that list is the stored one. While the list is unchanged, as much is reused as before.

`snowplow_resolve_memo_lookups_total{outcome="stale_miss"}` counts these lookups too.
