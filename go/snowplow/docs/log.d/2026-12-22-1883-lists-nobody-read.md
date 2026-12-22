## 2026-12-22 — A list the user was refused, or never asked for, refreshes nothing (#1883)

In bench run 35e, 98 to 99% of the accepted refreshes stored the bytes that were
already there. Of these refreshes that changed nothing, at least 88% in one arm and
75% in the other were asked for by events on lists the bench's users may not read:
the dashboard's RESTAction names alerts and incidents, snowplow refuses them, and
the cell depended on them all the same.

A cell now depends on what its resolve read:

- **A list snowplow refused to the requester has no dependency edge.** The
  refusal comes from the RBAC rules alone, and those are in the cache key. When
  the right arrives, the requester gets another key and a fresh answer, and an
  open tab gets a refresh frame on the key it holds.
- **A stage whose iterator yielded nothing has no edge on its target.** It
  depends on what the iterator was computed from. The target's edge stays when
  the resolve made any read that cannot refresh the cell itself: a discovery
  document, another cluster, a type with no informer, a 403 of the apiserver that
  snowplow's RBAC evaluation does not explain, an object resolved in process.

The edge stays for a list that is allowed and empty, a check that could not be
decided, and every call the apiserver answered. Bodies, headers and log lines do
not change. A user who may read these lists sees no difference. A cell that
already holds such an edge keeps it until it is evicted or the pod restarts.

A result that depends on the current time loses the refreshes it got by accident
from such lists (#1897).

New: `snowplow_refresh_cycle_put_by_trigger`, `snowplow_list_dependency_total`,
the gauge `unneeded_list_edge_resident`, and in `/debug/deps` the fields
`unreadLists`, `unneededListEdges` and, on `filter=missing-backing-edges`,
`nothingToRead`: cells with no backing edge by design are no longer reported.
