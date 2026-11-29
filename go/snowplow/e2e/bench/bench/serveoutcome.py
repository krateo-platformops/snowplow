"""Snowplow's cache outcome per /call serve, as the clients saw it: REPORT ONLY, never judged.

Run 32 failed "zero cold navigations" (87 page loads over 1 s, 71 of them a brand-new user's dashboard right
after sign-in) and the record could not say whether those widgets were served from snowplow's cache or built on
demand: no call carried its cache outcome. Snowplow already says it: every counted /call serve carries
`X-Snowplow-Serve-Outcome: fresh | stale | cold` (handlers/dispatchers/customer_serves.go; in CORS
ExposedHeaders), absent on a refused or an uncounted response.

The browser driver (k6/pageload.js) records the header's value on every /call (call_timing metadata
`serve_outcome`: fresh | stale | cold | none, `none` = no header). The k6 load driver (k6/navigate.js) has no
per-call record: it counts each answer by outcome (metric call_serve_outcome, tags serve_outcome and kind). This
module reports, and judges nothing:

  by_visit_route   per visit class (first / warm) and per route, the share of /call serves that were fresh,
                   stale or cold. The share's denominator is the COUNTED serves (fresh + stale + cold); the calls
                   with no header are counted apart (`none`), never as a serve of any outcome
  over_bar         the page loads whose wall time is over the zero-cold bar (max_nav_ms_for_zero_cold): how many
                   had at least one cold serve, how many had none, how many recorded no call, and the widgets
                   that were cold in them (resource/namespace/name -> loads where it was cold)
  wall_by_outcome  per visit class, the loads' wall time split by what their calls were: any cold serve, all
                   fresh, or neither (no cold serve, not every call fresh)
  load_driver      the k6 load driver's aggregate by outcome (and by the load's kind)

A call a browser.js from before this change recorded has no `serve_outcome`: it is `unrecorded`, never `none`
(the two mean different things: the header was not read / the header was not there). A section with no
recorded call reads UNMEASURED with why, never zero. Only a load's own calls (during=load) count; a live update's
re-fetch (call_timing `live`) is not the load's.

Never an identity: the header is one of four words, and a call is named by the resource / namespace / name
parameters the bench already records.
"""

from __future__ import annotations

from collections import defaultdict

from bench import calltiming

UNMEASURED = calltiming.UNMEASURED
COUNTED = ("fresh", "stale", "cold")
OUTCOMES = COUNTED + ("none",)
UNRECORDED = "unrecorded"
VISITS = ("first", "warm")


def outcome_of(meta: dict | None) -> str:
    """One call's recorded serve outcome (a point's call_timing metadata): one of OUTCOMES, or UNRECORDED when the
    metadata carries none (a browser.js before this field). A value outside the closed set is `none`."""
    m = calltiming.timing_of(meta)
    if m is None or "serve_outcome" not in m:
        return UNRECORDED
    v = m["serve_outcome"]
    return v if v in OUTCOMES else "none"


def _shares(c: dict) -> dict:
    counted = sum(c.get(o, 0) for o in COUNTED)
    out = {"calls": counted + c.get("none", 0), "counted": counted, "none": c.get("none", 0)}
    for o in COUNTED:
        out[o] = c.get(o, 0)
        out[f"{o}_share"] = round(c.get(o, 0) / counted, 4) if counted else None
    return out


def _wall(vals: list[float]) -> dict | str:
    return calltiming._dist(vals)


def _kind_of(calls: list[tuple[str, str]]) -> str:
    """How a load's calls read: any_cold / all_fresh / other (no cold serve, not every call fresh) / no_calls."""
    if not calls:
        return "no_calls"
    outs = [o for o, _ in calls]
    if "cold" in outs:
        return "any_cold"
    return "all_fresh" if all(o == "fresh" for o in outs) else "other"


def report(browser: dict | None, over_ms: float, k6: dict | None = None) -> dict:
    """verdict.json's serve_outcome_report_only. `browser`: the browser pod's stream (k6eval.read_k6_out);
    `over_ms`: the zero-cold bar on a load's wall time; `k6`: the k6 load driver's stream."""
    out: dict = {"result": "INFO", "over_bar_ms": over_ms}
    out["browser"] = _browser(browser, over_ms)
    out["load_driver"] = _load_driver(k6)
    out["lines"] = lines(out)
    return out


def _browser(o: dict | None, over_ms: float) -> dict:
    if o is None:
        return {"status": UNMEASURED, "why": "no browser stream (not the k6 browser driver, or not collected)"}
    calls = calltiming._aligned(o, "browser_call_ms")
    if not calls:
        return {"status": UNMEASURED, "why": "no browser_call_ms point: no /call was recorded"}
    # a load's id -> its visit class, route, wall time (the page-load points)
    loads: dict[str, dict] = {}
    for v, t, md, _ in calltiming._aligned(o, "browser_page_load_ms"):
        lid = md.get("load_id")
        if lid and calltiming._num(v) is not None:
            loads[str(lid)] = {"visit": t.get("visit"), "route": t.get("route"), "wall_ms": float(v), "calls": []}
    by: dict[tuple, dict] = defaultdict(lambda: defaultdict(int))
    unrecorded = unplaced = 0
    for _, t, md, _ in calls:
        if t.get("during") != "load":
            continue
        oc = outcome_of(md)
        if oc == UNRECORDED:
            unrecorded += 1
            continue
        m = calltiming.timing_of(md) or {}
        if m.get("live"):
            continue
        by[(t.get("visit"), t.get("route"))][oc] += 1
        lid = m.get("load_id")
        if lid is not None and str(lid) in loads:
            loads[str(lid)]["calls"].append((oc, "/".join(str(t.get(k, "")) for k in calltiming.CALL_KEY)))
        else:
            unplaced += 1
    recorded = sum(sum(c.values()) for c in by.values())
    if not recorded:
        return {"status": UNMEASURED, "calls": len(calls), "unrecorded": unrecorded,
                "why": "no /call point carries serve_outcome (a browser.js before it, or no load's own call)"}
    return {"status": "present", "calls": len(calls), "recorded": recorded, "unrecorded": unrecorded,
            "not_placed_in_a_load": unplaced,
            "by_visit_route": {f"{v} {r}": {"visit": v, "route": r, **_shares(c)}
                               for (v, r), c in sorted(by.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1])))},
            "by_visit": {v: _shares(_sum([c for (vv, _), c in by.items() if vv == v])) for v in VISITS},
            "over_bar": _over_bar(loads, over_ms),
            "wall_by_outcome": _wall_by_outcome(loads)}


def _sum(cs: list[dict]) -> dict:
    t: dict[str, int] = defaultdict(int)
    for c in cs:
        for k, v in c.items():
            t[k] += v
    return t


def _over_bar(loads: dict, over_ms: float) -> dict:
    over = {lid: l for lid, l in loads.items() if l["wall_ms"] > over_ms}
    kinds: dict[str, int] = defaultdict(int)
    cold_widgets: dict[str, int] = defaultdict(int)
    by_visit: dict[str, dict[str, int]] = {v: defaultdict(int) for v in VISITS}
    for l in over.values():
        k = _kind_of(l["calls"])
        kinds[k] += 1
        if l["visit"] in by_visit:
            by_visit[l["visit"]][k] += 1
        for w in {w for o, w in l["calls"] if o == "cold"}:
            cold_widgets[w] += 1
    return {"loads": len(loads), "over": len(over), "any_cold": kinds["any_cold"], "all_fresh": kinds["all_fresh"],
            "other": kinds["other"], "no_calls": kinds["no_calls"],
            "by_visit": {v: {k: c[k] for k in ("any_cold", "all_fresh", "other", "no_calls")}
                         | {"over": sum(c.values())} for v, c in by_visit.items()},
            "cold_widgets": dict(sorted(cold_widgets.items(), key=lambda kv: (-kv[1], kv[0]))),
            "note": "any_cold: at least one cold serve; all_fresh: every call fresh; other: no cold serve, not every "
                    "call fresh (stale, or no header); no_calls: the load recorded no own call. cold_widgets: "
                    "resource/namespace/name -> the over-bar loads in which it was served cold"}


def _wall_by_outcome(loads: dict) -> dict:
    out = {}
    for v in VISITS:
        g: dict[str, list[float]] = defaultdict(list)
        for l in loads.values():
            if l["visit"] == v:
                g[_kind_of(l["calls"])].append(l["wall_ms"])
        out[v] = {k: _wall(g[k]) for k in ("any_cold", "all_fresh", "other", "no_calls")}
    return out


def _load_driver(o: dict | None) -> dict:
    if o is None:
        return {"status": UNMEASURED, "why": "no k6 load driver stream (not collected)"}
    pts = (o.get("points") or {}).get("call_serve_outcome") or []
    if not pts:
        return {"status": UNMEASURED, "why": "no call_serve_outcome point: no answer was counted by outcome "
                                              "(a navigate.js before it)"}
    by_outcome: dict[str, int] = defaultdict(int)
    by_kind: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for v, t in pts:
        n = int(v or 0)
        oc = t.get("serve_outcome") if t.get("serve_outcome") in OUTCOMES else "none"
        by_outcome[oc] += n
        by_kind[str(t.get("kind"))][oc] += n
    return {"status": "present", "all": _shares(by_outcome),
            "by_kind": {k: _shares(c) for k, c in sorted(by_kind.items())}}


def _pct(x) -> str:
    return "n/a" if x is None else f"{x:.1%}"


def lines(r: dict) -> list[str]:
    """The run log's lines: INFO only."""
    out: list[str] = []
    b = r["browser"]
    if b.get("status") != "present":
        out.append(f"INFO serve outcome (browser): {b['status']} ({b.get('why')})")
    else:
        for row in b["by_visit_route"].values():
            out.append(f"INFO serve outcome {row['visit']} {row['route']}: {row['counted']} counted serves, "
                       f"fresh {_pct(row['fresh_share'])}, stale {_pct(row['stale_share'])}, "
                       f"cold {_pct(row['cold_share'])} ({row['none']} with no header)")
        ob = b["over_bar"]
        out.append(f"INFO serve outcome over {r['over_bar_ms']:g} ms: {ob['over']} of {ob['loads']} loads; "
                   f"{ob['any_cold']} had a cold serve, {ob['all_fresh']} all fresh, {ob['other']} neither, "
                   f"{ob['no_calls']} no call recorded")
        for w, n in list(ob["cold_widgets"].items())[:10]:
            out.append(f"INFO serve outcome cold widget (over-bar loads): {w} in {n}")
        for v in VISITS:
            w = b["wall_by_outcome"][v]

            def p50(d):
                return d["p50_ms"] if isinstance(d, dict) else "n/a"
            out.append(f"INFO serve outcome {v}-visit wall p50 ms: any cold {p50(w['any_cold'])}, "
                       f"all fresh {p50(w['all_fresh'])}, other {p50(w['other'])}")
    d = r["load_driver"]
    if d.get("status") == "present":
        a = d["all"]
        out.append(f"INFO serve outcome (load driver): {a['counted']} counted serves, fresh {_pct(a['fresh_share'])}, "
                   f"stale {_pct(a['stale_share'])}, cold {_pct(a['cold_share'])} ({a['none']} with no header)")
    else:
        out.append(f"INFO serve outcome (load driver): {d['status']} ({d.get('why')})")
    return out
