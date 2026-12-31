## 2026-12-31: a stage with `resolve: true` whose type is not installed is stored too

A stage with `continueOnError` that reads a type the cluster doesn't have is answered and stored (#1882). With `resolve: true` the answer was the same, but it was computed at every call. The check for nested writes (#943) took the missing object for one that may write, and a page with no other such read never made snowplow watch the CRDs and APIServices.

Now an object whose type is not installed counts as one that can't write, and the missing type starts the watch. The answer depends on what would install the type. When the type arrives, the answer is removed or refreshed, an open tab is told, and the next call shows the object. As long as snowplow can't be sure that the type is missing, nothing is stored, as before.
