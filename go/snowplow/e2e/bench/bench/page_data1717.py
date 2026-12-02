"""#1717 item 7: the SIZES of the lists the incidents, alerts, reviews and reconciliation pages read, with where each comes from.

These are the kit's stated sizes for the pages' data (the generator that creates the objects is NOT in this change: see the PR's item 7
section for why, per page). Two tiers, never called production:

  "057 (dev/demo)"       the live krateo-057 counts frontend read on 2026-12-02. 057 is a dev/demo cluster, not a customer: its
                         counts say what a real portal install holds today, not what a customer's will.
  "10x 057 (synthetic)"  ten times each count, to show how the uncached resolve (jq `now` rebuilt on every view, #1704) scales with
                         list size, which is what the per-page decision needs. Synthetic by construction, and labelled so in every
                         verdict.

Each size carries `source`: "read" (counted on 057 by frontend, or by this change on 057's ClickHouse, read-only) or "assumed" with its
reason. Nothing here is a production scale; the production scale is unknown to the bench and is said so.
"""

from __future__ import annotations

TIER_057 = "057 (dev/demo)"
TIER_10X = "10x 057 (synthetic)"
FACTOR = 10

#: kind -> (count on 057, where the count comes from, namespace shape)
READ_057 = {
    "incidents.observability.krateo.io": (228, "read by frontend on krateo-057, 2026-12-02", "one namespace"),
    "alerts.observability.krateo.io": (38, "read by frontend on krateo-057, 2026-12-02", "one namespace"),
    "proposals.review.krateo.io": (436, "read by frontend on krateo-057, 2026-12-02", "one namespace"),
    "reviewruns.review.krateo.io": (107, "read by frontend on krateo-057, 2026-12-02", "one namespace"),
    "compositiondefinitions.core.krateo.io": (88, "read by frontend on krateo-057, 2026-12-02 (CompositionDefinitions and "
                                                  "composition CRDs: 88)", "cluster"),
}
#: what 057's ClickHouse says of the reconciliation page's other read (otel_traces, composition-dynamic-controller `reconcile` spans),
#: counted read-only by this change on 2026-12-02: 7-day daily spans 66,983 (a partial first day), then 132-144k a day, over 94-103
#: distinct composition objects (the daily distinct count rose from 94 to 103 in the week)
RECONCILE_SPANS_PER_DAY_057 = (132_424, 144_294)
RECONCILE_OBJECTS_057 = 103


def tiers() -> dict[str, dict]:
    """tier -> {kind: {count, source, namespaces}}; the 10x tier's source says it is the 057 count times FACTOR."""
    out: dict[str, dict] = {TIER_057: {}, TIER_10X: {}}
    for kind, (n, src, ns) in READ_057.items():
        out[TIER_057][kind] = {"count": n, "source": src, "namespaces": ns, "production": False}
        out[TIER_10X][kind] = {"count": n * FACTOR, "source": f"{FACTOR} x the 057 count ({n}): synthetic, not a measurement "
                               f"of anything", "namespaces": ns, "production": False}
    return out


def table() -> list[str]:
    """The kit's lines."""
    lines = []
    for tier, kinds in tiers().items():
        lines.append(f"{tier}: " + ", ".join(f"{k.split('.')[0]} {v['count']}" for k, v in kinds.items())
                     + "; none of it is production scale")
    return lines
