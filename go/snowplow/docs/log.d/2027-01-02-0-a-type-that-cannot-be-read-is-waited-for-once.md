## 2027-01-02: a type that can't be read isn't waited for at every read

When snowplow prepares answers, a LIST first waits up to 5 s for the type's informer and then asks the apiserver. A type that exists but can't be read, for example because its conversion webhook is gone, never fills its informer, so every read of it waited 5 s and then got the same error. At a start with many such reads that added up to minutes.

Now snowplow notes it when the wait ran out and the apiserver couldn't list the type either. While the note stands, a read asks the apiserver at once.

- A LIST that succeeds removes the note if it covers the one that failed: a LIST of the whole type, or of the same namespace, without a selector. A namespace without objects of the type can be listed while the type can't be read. After such a success the next read waits again.
- An informer that has synced is used at once, note or not.
- A type whose first LIST is only slow is waited for as before, as long as the apiserver's LIST succeeds. One that fails because it is slow, such as a 504, sets the note.
- A 403 or another answer about the request or the account notes nothing. Neither does a caller that leaves.
- A type that is removed and comes back starts without the note.
- People's requests never waited here, and nothing changes for them. The start still waits for all informers together (`PHASE1_SYNC_PASS_GRACE_SECONDS`), as before.

The start is shorter now, so it can be over before a type that fails for a minute or two can be read again. What needs that type isn't prepared by then. So when a type that had the note is watched for the first time, snowplow queues one prewarm pass. It walks the pages again and prepares what is missing. That includes what hangs below a page whose resolve failed (for example because the filter of its RESTAction needs the list): the start could not find it. What hangs below a page that was resolved without the list was found as usual, unless the list itself names it.

- Types that come back together share the pass. A type that comes back while a pass runs gets one more after it.
- A type that no prepared page reads never gets the note, so it queues nothing.
- Until the pass is over, whoever opens such a page waits for it to be computed.
- The pass doesn't prepare the later pages of a long list. Those are computed when somebody opens them.
- It is one pass each time the type is registered: if the type fails again after that, the next pass is the usual one. A LIST that fails only after the type is watched may queue another.
- If that pass can't read the navigation roots or runs out of time while it walks, the pages that are known already are prepared first, and then a pass walks again. The pauses between the passes grow. A walk that runs out of time is repeated only as long as it finds something new.

`snowplow_internal_dispatch_informer_serve_miss_total` has a new reason, `wait_skipped`: a read that didn't wait because of the note. `sync_timeout` no longer counts those. It counts the waits that ended without the informer and without a refusal of its LIST, also when the caller left. The log line `prewarm.engine.unreadable_type_watched` names the type that queued a pass.
