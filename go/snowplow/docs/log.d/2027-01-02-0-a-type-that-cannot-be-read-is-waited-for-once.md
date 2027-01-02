## 2027-01-02: a type that can't be read is waited for once

When snowplow prepares answers, a LIST first waits up to 5 s for the type's informer and then asks the apiserver. A type that exists but can't be read, for example because its conversion webhook is gone, never fills its informer, so every read of it waited 5 s and then got the same error. At a start with many such reads that added up to minutes.

Now snowplow notes it when the wait ran out and the apiserver couldn't list the type either. While the note stands, a read asks the apiserver at once.

- The first LIST that succeeds removes the note, and an informer that has synced is used at once, note or not.
- A type whose first LIST is only slow is waited for as before: the apiserver can list it.
- A 403 or another answer about the request or the account notes nothing. Neither does a caller that leaves.
- A type that is removed and comes back starts without the note.
- People's requests never waited here, and nothing changes for them. The start still waits for all informers together (`PHASE1_SYNC_PASS_GRACE_SECONDS`), as before.

`snowplow_internal_dispatch_informer_serve_miss_total` has a new reason, `wait_skipped`: a read that didn't wait because of the note. `sync_timeout` counts only waits that ran out.
