## 2026-12-23 — a Secret change that arrives as a rebuild ends is no longer left waiting (#687)

The snapshot of authn's Secrets is rebuilt after each change. A change that arrived between the
rebuild's last check and its end was not picked up until the next change of any Secret in that
namespace. The window is a few instructions wide, but there was no upper limit on the wait: a changed
or removed credential, or an ended sign-in (#1934), could be noticed late. The rebuild now checks once
more after it has given up its slot, as the RBAC snapshot has done since #687. A rebuild that panics
is retried after 10 ms, doubling up to 5 s, instead of waiting for the next change.

The first snapshot takes the same slot as every later one, so there is one writer. The start ends
although its rebuild panics, and servable needs a published copy as well as a synced informer.
