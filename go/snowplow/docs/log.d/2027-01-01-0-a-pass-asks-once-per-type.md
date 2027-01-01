## 2027-01-01: a prewarm pass asks once per type for whom it prepares

Before a prewarm pass prepares answers, it finds out for whom. It did that again for every widget and every RESTAction, although the answer depends only on the type: the rights that count here are kept per type, whatever the namespace, and a right to single named objects isn't among them. Now a pass asks once per type and uses the answer for all units of that type. That holds for the pass after a change of rights, after a sign-in, at the start and for the planned one. What is prepared, for whom and in which order is as before.

Nothing is kept from one pass to the next. A right that changes while a pass runs starts another pass, as before.

`snowplow_prewarm_base_targets` and the log line `prewarm.enumerate.dedup` now count once per type and pass instead of once per unit, so both grow more slowly.
