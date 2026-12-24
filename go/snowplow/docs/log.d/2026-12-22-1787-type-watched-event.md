## 2026-12-22 — "snowplow now watches this type" refreshes what was read before (#1787)

A type's informer starts at the first read of the type. Objects of its first LIST raise no event, so
an answer that a background resolve read from the apiserver before that LIST stayed old when one of
them was created or changed in between. Since #1724 such an answer has no time limit.

The first time a type is servable after its registration, every cell that depends on it is now marked,
once per registration. A resolve that is still running then is refreshed after its Put. This replaces
the mark at the registration, which came before the first LIST and only reached list dependencies. The
dirty-mark cause `crd_add` is now `type_watched`.

A type that is not servable after its first LIST (discovery did not list it yet, or the first LIST
failed once) is confirmed at once, not up to 30 s later.

The end of the first LIST is now noticed when it happens; it was looked for every 50 ms. The event is
raised right then, and whoever waits for the type (its registration's channel, `WaitForCacheSync`)
goes on after the event. If discovery does not know the type yet when the LIST ends, they go on then,
and the event comes later, with the confirmation.

Several passes can ask discovery about a type at the same time. A "not there" that was asked before
the last "there" arrived no longer counts: right after an install it made the type unready again,
until the next pass, up to 30 s later. Such an answer is counted in `confirm_late_absent_total`.

A panic during the event ends the event, not the process. It is counted in `delete_worker_panics_total`
with the other dependency events.

Until the event, such an answer is still served. #1787's second part changes that.
