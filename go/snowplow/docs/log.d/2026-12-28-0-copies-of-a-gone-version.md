## 2026-12-28: the shared copies of an API version that is gone leave the store

When a component is updated, its CRD often drops the old API version. Snowplow stops watching that version, so the shared copies of its objects and lists can no longer be refreshed, and since #1921 no answer is built from them any more. They stayed in the store all the same: snowplow tried six times to refresh each one, gave up, and tried again in every five-minute pass until nobody had read the copy for an hour. An update of the platform changes the version of some thirty components at once, so this was about two hundred failed tries in each pass.

Now such a copy leaves the store when its refresh is due, without a try. A copy that is being read while the version goes is not stored afterwards. The same holds when the CRD itself is deleted. The answers that were built from the copy are marked and refreshed as before.

A type that is only missing for a moment keeps its copies and its tries: a list that is refused, a discovery that fails or is incomplete, a CRD that is registered anew before the refresh is due. A version that is served again later is treated like a new one.
