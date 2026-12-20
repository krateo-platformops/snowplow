"""#1717: the report side of the instrument gaps run 34 attempt 7 left (REPORT ONLY, never judged, except the one validity
check `families_check`).

  1 nav_report      the history hops of a load (pushState / replaceState / popstate, path only, ms from the load's
                    t0): per route and visit, each hop's offset p50 / p95 and the share of loads with each sequence
  2 nav_report      the krateo:* User Timing marks, per mark, route and visit: p50 / p95 of the first and last
                    fire; "absent" when the browser could observe marks and none fired (a frontend without them),
                    "unobservable" when it could not: never 0
  3 families_report snowplow's first-login lane, build-join and learned-classes unseeded-capacity families, per
                    phase, from mem606's samples; a family the SUT does not publish is "absent", a recorded state
                    (load606.TRACKED_FAMILIES, mem_sample `families`), never a crash and never 0
    families_check  the one validity check: a family the arm DECLARED expected (EXPECTED_EXPVAR_FAMILIES, refused
                    at the preflight when absent) that no sample ever carried
  3b lane_claims_report
                    snowplow #1849: the lane's claim counters (snowplow #1718's one tagged map), per phase: how often a
                    customer /call took over a landing unit the lane had not started
  5 viewed_burst_report
                    the viewed-tier enqueue bursts (run 34: 1,885-5,448 per 15 s): the biggest sampling intervals
                    with every concurrent counter snowplow exposes, and the list of attributions it does not
  6 profiler_cost_report
                    pod CPU inside versus outside profile windows, per phase, from kubectl top, with the resolution
                    it can and cannot claim

Identity rule: a hop is a path ONLY (a `?` or `#` is cut here again, defence in depth), a mark is a name of the closed
form `krateo:[a-z0-9][a-z0-9._-]*` or only counted, a count is never keyed by a user. The page-load points' route tag is
the route's path, as before.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict

from bench import calltiming

UNMEASURED = calltiming.UNMEASURED
MARK_NAME = re.compile(r"^krateo:[a-z0-9][a-z0-9._-]{0,63}$")
HOP_KINDS = ("pushState", "replaceState", "popstate")
#: the order frontend 1.8.175 fires its marks in on a first load (frontend #891): the answer to the navigation, the page's read
#: begins, its answer, its drawing. The deltas between consecutive ones are reported when both fired in a load: nav-answer ->
#: page-read-start is the first fix's saving, the redirect (the wait before the page's read starts) the second's
MARK_SEQUENCE = ("krateo:nav-answer", "krateo:page-read-start", "krateo:page-answer", "krateo:page-drawn")


def _pct(vals, p):
    return calltiming._pct(vals, p)


def _dist(vals, unit="ms"):
    return calltiming._dist(vals, unit)


def _num(v):
    return calltiming._num(v)


def hop_path(p) -> str | None:
    """A hop's path with any query or fragment cut (the page records the pathname alone; this is the second guard)."""
    if not isinstance(p, str):
        return None
    return p.split("?", 1)[0].split("#", 1)[0]


def nav_of(meta: dict | None) -> dict | None:
    """A page-load point's `load_nav` metadata parsed, or None (none recorded, malformed). A hop with an unknown kind
    or a non-numeric offset, and a mark outside the closed name form, is dropped (and the drop counted in `bad`)."""
    raw = (meta or {}).get("load_nav")
    if not isinstance(raw, str):
        return None
    try:
        d = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(d, dict):
        return None
    bad = 0
    hops = []
    for h in d.get("hops") or []:
        if (isinstance(h, list) and len(h) == 3 and h[0] in HOP_KINDS and hop_path(h[1]) is not None
                and _num(h[2]) is not None):
            hops.append((h[0], hop_path(h[1]), float(h[2])))
        else:
            bad += 1
    marks = {}
    for name, v in (d.get("marks") or {}).items() if isinstance(d.get("marks"), dict) else []:
        if (isinstance(name, str) and MARK_NAME.match(name) and isinstance(v, list) and len(v) in (3, 4)
                and all(_num(x) is not None for x in v[:3]) and (len(v) == 3 or isinstance(v[3], str))):
            # [first ms, last ms, fires, endpoint path of the first fire]: a path only (frontend 1.8.175 `detail.endpoint`)
            marks[name] = (float(v[0]), float(v[1]), int(v[2]), (hop_path(v[3]) or "")[:200] if len(v) == 4 else "")
        else:
            bad += 1
    return {"hops": hops, "marks": marks, "rejected": int(_num(d.get("rejected")) or 0),
            "observed": bool(d.get("observed")), "bad": bad}


def _count(xs) -> dict:
    out: dict = {}
    for x in xs:
        out[x] = out.get(x, 0) + 1
    return out


def _sequence_key(hops) -> str:
    return " > ".join(f"{k} {p}" for k, p, _ in hops) or "(no hop)"


def _group_report(items: list[dict]) -> dict:
    n = len(items)
    # --- hops
    by_seq: dict[str, list[list]] = defaultdict(list)
    first_by_hop: dict[tuple, list[float]] = defaultdict(list)
    for x in items:
        by_seq[_sequence_key(x["hops"])].append(x["hops"])
        seen = set()
        for k, p, ms in x["hops"]:
            if (k, p) not in seen:
                seen.add((k, p))
                first_by_hop[(k, p)].append(ms)
    sequences = []
    for key, rows in sorted(by_seq.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        width = len(rows[0])
        sequences.append({"sequence": key, "loads": len(rows), "share": round(len(rows) / n, 4),
                          "hops": [{"i": i, "kind": rows[0][i][0], "path": rows[0][i][1],
                                    "offset": _dist([r[i][2] for r in rows])} for i in range(width)]})
    hops = [{"kind": k, "path": p, "loads": len(v), "share": round(len(v) / n, 4), "first_offset": _dist(v)}
            for (k, p), v in sorted(first_by_hop.items(), key=lambda kv: (_pct(kv[1], 50) or 0, kv[0]))]
    # --- marks
    observed = sum(1 for x in items if x["observed"])
    per_mark: dict[str, list[tuple]] = defaultdict(list)
    deltas: dict[str, list[float]] = defaultdict(list)
    for x in items:
        for name, m in x["marks"].items():
            per_mark[name].append(m)
        for a, b in zip(MARK_SEQUENCE, MARK_SEQUENCE[1:]):
            if a in x["marks"] and b in x["marks"]:
                deltas[f"{a} -> {b}"].append(round(x["marks"][b][0] - x["marks"][a][0], 1))
    if observed == 0:
        marks = {"status": "unobservable",
                 "why": f"none of the {n} loads' pages could observe User Timing marks (PerformanceObserver took no "
                        f"'mark' type): nothing is said about the frontend's marks, not that none fired"}
    elif not per_mark:
        marks = {"status": "absent",
                 "why": f"the pages observed marks in {observed} of {n} loads and no krateo:* mark fired: this "
                        f"frontend version has none; absent, not 0"}
    else:
        marks = {"status": "present", "observed_loads": observed,
                 "by_mark": {name: {"loads": len(v), "share": round(len(v) / n, 4),
                                    "first_ms": _dist([a for a, _, _, _ in v]), "last_ms": _dist([b for _, b, _, _ in v]),
                                    "fires_per_load_max": max(c for _, _, c, _ in v),
                                    "endpoints": dict(sorted(_count(e for _, _, _, e in v if e).items()))}
                             for name, v in sorted(per_mark.items())},
                 "deltas_first_ms": {k: _dist(d) for k, d in deltas.items()},
                 "absent_from_sequence": [n for n in MARK_SEQUENCE if n not in per_mark]}
    return {"loads": n, "sequences": sequences, "hops": hops, "marks": marks,
            "marks_rejected": sum(x["rejected"] for x in items)}


def nav_report(browser: dict | None) -> dict:
    """verdict.json's browser.nav_sequence_report_only, from the browser pod's stream (calltiming's reader)."""
    if browser is None:
        return {"status": UNMEASURED, "why": "no browser stream (not the k6 driver, or not collected)"}
    loads = 0
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for _, t, md, _ in calltiming._aligned(browser, "browser_page_load_ms"):
        if t.get("timeout") == "yes":
            continue
        loads += 1
        nav = nav_of(md)
        if nav is not None:
            groups[(t.get("route"), t.get("visit"))].append(nav)
    if not groups:
        return {"status": "absent", "loads": loads,
                "why": "no settled page-load point carries load_nav: a browser.js before #1717; the hop sequences "
                       "and marks are missing, not empty"}
    by = {f"{route} {visit}": {"route": route, "visit": visit, **_group_report(items)}
          for (route, visit), items in sorted(groups.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1])))}
    seen = sorted({n for g in by.values() if g["marks"]["status"] == "present" for n in g["marks"]["by_mark"]})
    return {"status": "present", "loads": loads, "loads_with_nav": sum(len(v) for v in groups.values()),
            "marks_seen": seen, "by_route_visit": by,
            "note": "report only; a hop is a path alone (never a query), offsets are ms from the load's t0 (the "
                    "sign-in arrival's t0 is the hop that leaves /login, so its first hop is at 0); marks are "
                    "krateo:* only; first_ms / last_ms are a mark's first and last fire in the load"}


# ─── 3. the first-login lane, the build-join and the unseeded-capacity counters ──────────────────────────────────────

def _flat_family(extra: dict, prefix: str) -> dict:
    """Every numeric member of the keys with `prefix`, flat: a scalar by its key; a histogram ({count, sum_sec,
    buckets}) as key/count and key/sum_sec."""
    out: dict[str, float] = {}
    for k, v in extra.items():
        if not k.startswith(prefix):
            continue
        if _num(v) is not None:
            out[k] = v
        elif isinstance(v, dict):
            for m in ("count", "sum_sec"):
                if _num(v.get(m)) is not None:
                    out[f"{k}/{m}"] = v[m]
    return out


def _is_counter(key: str) -> bool:
    return key.endswith("_total") or key.endswith("/count") or key.endswith("/sum_sec")


def families_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """INFO only: per tracked family (load606.TRACKED_FAMILIES), per phase (run_phases): the deltas of its counters
    (a restart's pair counted from 0) and the last and peak value of its gauges. `status`: "present" (some sample
    carried it), "absent" (samples were taken and none carried it: this SUT does not publish it; recorded, not 0)."""
    from bench import load606
    rows = sorted((m for m in mem if m.get("kind") == "mem" and m.get("vars_status", 200) == 200),
                  key=lambda m: m.get("t") or 0)
    out: dict = {"result": "INFO", "samples": len(rows), "families": {}}
    if not rows:
        out["status"] = "no_samples"
        out["why"] = "no mem606 sample read /debug/vars: nothing is said about any family"
        return out
    out["status"] = "sampled"
    for name, prefix in load606.TRACKED_FAMILIES.items():
        with_family = [m for m in rows if (m.get("families") or {}).get(name) is True
                       or _flat_family(m.get("extra") or {}, prefix)]
        recorded_absent = sum(1 for m in rows if (m.get("families") or {}).get(name) is False)
        if not with_family:
            out["families"][name] = {
                "status": "absent", "samples": len(rows), "recorded_absent_samples": recorded_absent,
                "why": f"none of {len(rows)} samples carried {prefix}*: this SUT does not publish the family "
                       f"(an image without it); absent, not 0"}
            continue
        r = load606._phase_counter_report(
            mem, fresh, prefix,
            lambda m, p=prefix: ({k: v for k, v in _flat_family(m.get("extra") or {}, p).items() if _is_counter(k)}
                                 if m.get("kind") == "mem" and _flat_family(m.get("extra") or {}, p) else None))
        gauges = {}
        for m in with_family:
            for k, v in _flat_family(m.get("extra") or {}, prefix).items():
                if not _is_counter(k):
                    g = gauges.setdefault(k, {"last": None, "max": None})
                    g["last"] = v
                    g["max"] = v if g["max"] is None else max(g["max"], v)
        fam: dict = {"status": "present", "samples_with": len(with_family), "samples": len(rows),
                     "gauges": dict(sorted(gauges.items()))}
        if r["status"] == "present":
            fam["by_phase"] = {ph: {"seconds": v["seconds"], **dict(sorted(v["counters"].items()))}
                               for ph, v in r["by_phase"].items()}
            fam["restarts"] = r["restarts"]
            fam["derived"] = _derived(name, r["by_phase"].get("all", {}).get("counters", {}))
        else:
            fam["by_phase"] = None
            fam["note"] = "the family carried gauges only: no counter deltas"
        out["families"][name] = fam
    return out


def _derived(name: str, c: dict) -> dict:
    """The few ratios the issue asks of the lane (whole measure): Secret-to-complete mean, hand-back share."""
    d: dict = {}
    if name == "first_login_lane":
        n = c.get("snowplow_first_login_lane_secret_to_complete_seconds/count")
        s = c.get("snowplow_first_login_lane_secret_to_complete_seconds/sum_sec")
        d["secret_to_complete_mean_s"] = round(s / n, 3) if n and s is not None else None
        enq, done = c.get("snowplow_first_login_lane_enqueued_total"), c.get("snowplow_first_login_lane_completed_total")
        back = c.get("snowplow_first_login_lane_handed_back_total")
        d["handed_back_share_of_enqueued"] = round(back / enq, 4) if enq and back is not None else None
        d["completed_share_of_enqueued"] = round(done / enq, 4) if enq and done is not None else None
    if name == "build_join":
        tot, ft = c.get("snowplow_build_join_total"), c.get("snowplow_build_join_fell_through_total")
        d["fell_through_share_of_joins"] = round(ft / tot, 4) if tot and ft is not None else None
    return d


def _lane_claims(m: dict) -> dict | None:
    """The lane's claim counters of one mem sample (load606.LANE_CLAIMS_STATS of the one tagged map), or None when
    the sample did not carry the map."""
    from bench import load606
    v = (m.get("extra") or {}).get(load606.LANE_CLAIMS_KEY) if m.get("kind") == "mem" else None
    if not isinstance(v, dict):
        return None
    return {s: v[s] for s in load606.LANE_CLAIMS_STATS if _num(v.get(s)) is not None}


def _share(n, d):
    return round(n / d, 4) if d and n is not None else None


def lane_claims_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """INFO only (snowplow #1849): the first-login lane's claim counters (snowplow #1718), per phase, from mem606's
    samples: landing units claimed, built by the lane, taken over by a customer /call before the lane started them
    (promoted: the lane lost the race), released unbuilt; and the customer /calls that joined a claim the lane was
    building, took one over, or found none. `derived` reads the whole measure: the promoted share of the claimed
    units, and the promoted share of the /calls that found a claim. "absent" when no sample carried the map (a SUT
    without #1718, or a capture without the key): absent, not 0. Never a check."""
    from bench import load606
    r = load606._phase_counter_report(mem, fresh, load606.LANE_CLAIMS_KEY, _lane_claims)
    out: dict = {"result": "INFO", "key": load606.LANE_CLAIMS_KEY, "stats": list(load606.LANE_CLAIMS_STATS)}
    if r["status"] != "present":
        return {**out, "status": "absent", "mem_samples": r["mem_samples"], "why": r["note"]}
    c = r["by_phase"].get("all", {}).get("counters", {})
    joined, promoted = c.get("call_joined_claim_total"), c.get("call_promoted_total")
    claim_calls = None if joined is None and promoted is None else (joined or 0) + (promoted or 0)
    return {**out, "status": "present", "samples": r["samples"], "restarts": r["restarts"],
            "by_phase": {ph: {"seconds": v["seconds"], **dict(sorted(v["counters"].items()))}
                         for ph, v in r["by_phase"].items()},
            "derived": {
                "units_promoted_share_of_claimed": _share(c.get("units_promoted_total"), c.get("units_claimed_total")),
                "units_built_share_of_claimed": _share(c.get("units_built_total"), c.get("units_claimed_total")),
                "calls_promoted_share_of_claim_calls": _share(promoted, claim_calls),
            }}


def families_check(preflights: list[dict] | None, mem: list[dict]) -> dict | None:
    """The one validity check of #1717: every family the arm DECLARED expected (the preflight record's
    expvar_families.expected) must appear in at least one mem606 sample. The preflight refuses a run whose SUT lacks
    one; this is the witness from the sampler, on the stream the report is made of. None when nothing was declared
    (or the evidence predates the declaration)."""
    declared: list[str] = []
    for p in preflights or []:
        f = p.get("expvar_families")
        if isinstance(f, dict) and f.get("expected"):
            declared = list(f["expected"])
    if not declared:
        return None
    from bench import load606
    rows = [m for m in mem if m.get("kind") == "mem" and m.get("vars_status", 200) == 200]
    seen = {n: any((m.get("families") or {}).get(n) is True
                   or _flat_family(m.get("extra") or {}, load606.TRACKED_FAMILIES.get(n, "\0"))
                   for m in rows) for n in declared}
    missing = sorted(n for n, ok in seen.items() if not ok)
    c = {"check": "mem606.expected_expvar_families", "value": {"declared": sorted(declared), "missing": missing},
         "bar": "every declared family in at least one mem606 sample"}
    if missing:
        return dict(c, result="FAIL", why=f"declared expected and carried by none of {len(rows)} samples: "
                                          f"{', '.join(missing)}")
    return dict(c, result="PASS")


# ─── 5. what enqueues the viewed tier ────────────────────────────────────────────────────────────────────────────────

VIEWED_ENQUEUE = "snowplow_refresher_viewed_enqueue_total"
#: every viewed-tier / enqueue counter snowplow main publishes (cache/refresher_metrics.go, 513e7213), read beside the
#: viewed enqueue: they are the only attribution snowplow gives. None of them says WHICH path enqueued.
VIEWED_COMPANIONS = {
    "enqueue": "snowplow_refresher_enqueue_total",
    "viewed_promoted": "snowplow_refresher_viewed_promoted_total",
    "viewed_dequeued": "snowplow_refresher_viewed_dequeued_total",
    "viewed_skipped_consumed": "snowplow_refresher_viewed_skipped_consumed_total",
    "viewed_customer_triggered": "snowplow_refresher_viewed_customer_triggered_total",
    "viewed_unsubscribed": "snowplow_refresher_viewed_unsubscribed_total",
    "dropped": "snowplow_refresher_dropped_total",
}
DIRTY_MARK_KEY = "snowplow_deps_dirty_mark_attribution"
#: what the bench cannot attribute, because snowplow does not count it (a snowplow-side counter is its own issue)
VIEWED_MISSING = (
    "viewed enqueues by path (which caller enqueued: a dirty mark, a viewer's arming, a promotion, a re-enqueue)",
    "viewed enqueues by entry class / GVR",
    "viewed enqueues by identity class (only as a count of classes, never an identity)",
)
BURST_TOP = 10


def _marks_by_class(extra: dict) -> dict[str, int]:
    attr = extra.get(DIRTY_MARK_KEY)
    out: dict[str, int] = {}
    for b in (attr.get("by_bucket") if isinstance(attr, dict) else None) or []:
        if isinstance(b, dict) and isinstance(b.get("class"), str) and _num(b.get("count")) is not None:
            out[b["class"]] = out.get(b["class"], 0) + int(b["count"])
    return out


def viewed_burst_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """INFO only: the viewed-tier enqueues per sampling interval (normalised to 15 s), by phase, and the BURST_TOP
    biggest intervals, each with the concurrent deltas of every counter in VIEWED_COMPANIONS and of the dirty-mark
    attribution's classes: the nearest thing to a source snowplow exposes. A restart's pair is counted from 0 (the
    refresher gauges' rule, load606._deltas). No threshold names a burst: the list is the largest intervals, the
    distribution is every interval."""
    from bench import load606
    rows = sorted((m for m in mem if m.get("kind") == "mem"
                   and _num((m.get("extra") or {}).get(VIEWED_ENQUEUE)) is not None), key=lambda m: m.get("t") or 0)
    base = {"result": "INFO", "counter": VIEWED_ENQUEUE, "missing_attribution": list(VIEWED_MISSING),
            "companions": sorted(VIEWED_COMPANIONS.values()) + [DIRTY_MARK_KEY]}
    if len(rows) < 2:
        return dict(base, status="absent",
                    why=f"{VIEWED_ENQUEUE} is in {len(rows)} mem606 samples (needs two): an image without the "
                        f"viewed tier, or mem606 not capturing it; absent, not 0")
    phases = load606.run_phases(mem, fresh)
    pairs = []
    for a, b in zip(rows, rows[1:]):
        dt = (b["t"] or 0) - (a["t"] or 0)
        if dt <= 0:
            continue
        ea, eb = a["extra"], b["extra"]
        names = {k: v for k, v in VIEWED_COMPANIONS.items() if _num(eb.get(v)) is not None}
        ca = {"viewed": _num(ea.get(VIEWED_ENQUEUE)), **{k: _num(ea.get(v)) for k, v in names.items()}}
        cb = {"viewed": _num(eb.get(VIEWED_ENQUEUE)), **{k: _num(eb.get(v)) for k, v in names.items()}}
        d, restarted = load606._deltas(a, b, ca, cb)
        ma, mb = _marks_by_class(ea), _marks_by_class(eb)
        marks = {c: (mb[c] if restarted else mb[c] - ma.get(c, 0)) for c in mb}
        marks = {c: v for c, v in marks.items() if v}
        pairs.append({"t": round(b["t"], 3), "dt_s": round(dt, 1), "phase": load606._phase_of(b["t"], phases),
                      "viewed_enqueue": d["viewed"], "per_15s": round(d["viewed"] * 15.0 / dt, 1),
                      "restart": restarted,
                      "concurrent": {k: v for k, v in d.items() if k != "viewed" and v},
                      "dirty_marks_by_class": dict(sorted(marks.items(), key=lambda kv: -kv[1])[:5])})
    by_phase = {}
    for ph in sorted({p["phase"] for p in pairs}):
        vals = [p["per_15s"] for p in pairs if p["phase"] == ph]
        by_phase[ph] = {"intervals": len(vals), "viewed_enqueues": round(sum(p["viewed_enqueue"] for p in pairs
                                                                              if p["phase"] == ph)),
                        "per_15s": _dist(vals, unit="enq")}
    top = sorted(pairs, key=lambda p: (-p["per_15s"], p["t"]))[:BURST_TOP]
    return dict(base, status="present", intervals=len(pairs), by_phase=by_phase, top_intervals=top,
                note="per_15s = the interval's viewed enqueues scaled to 15 s; the concurrent deltas and the "
                     "dirty-mark classes are what moved in the same interval, not a proven source")


# ─── 6. what the profiler costs ──────────────────────────────────────────────────────────────────────────────────────

_CPU_M = re.compile(r"^(\d+)(m?)$")


def top_cpu_m(raw: str | None) -> int | None:
    """kubectl top's one-pod row (`NAME CPU MEMORY`) -> millicores, None when it is not that."""
    parts = (raw or "").split()
    if len(parts) < 3:
        return None
    m = _CPU_M.match(parts[1])
    return None if m is None else int(m.group(1)) * (1 if m.group(2) else 1000)


def profiler_cost_report(tops: list[dict], win: dict | None, phases: list[tuple[str, float, float]],
                         phase_of) -> dict:
    """The snowplow pod's CPU (kubectl top) in samples that fall inside a CPU profile's window against samples that do
    not, WITHIN the same phase. Resolution caveat said in every verdict: kubectl top is metrics-server's average over
    its own window, taken every sampler period, not an instant; a profile lasts 30 s. A phase with no sample on one
    side (the storm, profiled back to back) cannot be separated: said, never 0."""
    if win is None:
        return {"status": UNMEASURED, "why": "the stream announced no CPU-profile plan"}
    iv = [(p["t_start"], p["t_end"]) for p in win["profiles"]]
    out: dict = {"status": "measured", "profiles": len(iv), "by_phase": {}}
    rows = [(t["t"], top_cpu_m(t.get("raw"))) for t in tops if t.get("t") is not None]
    rows = [(t, m) for t, m in rows if m is not None]
    out["samples"] = len(rows)
    out["resolution"] = ("kubectl top is metrics-server's average over its own window, sampled every top period; a "
                         "profile lasts profile_s: a difference below that resolution is not a finding")
    if not rows:
        return dict(out, status=UNMEASURED, why="no kubectl top sample carries the snowplow pod's CPU")
    for ph in sorted({phase_of(t, phases) for t, _ in rows}):
        inside = [m for t, m in rows if phase_of(t, phases) == ph and any(a <= t < b for a, b in iv)]
        outside = [m for t, m in rows if phase_of(t, phases) == ph and not any(a <= t < b for a, b in iv)]
        e: dict = {"inside_profile": _dist(inside, unit="m") if inside else None,
                   "outside_profile": _dist(outside, unit="m") if outside else None}
        if inside and outside:
            e["median_difference_m"] = round(_pct(inside, 50) - _pct(outside, 50), 1)
        else:
            e["not_separable"] = ("every sample of the phase is inside a profile" if inside
                                  else "no sample of the phase is inside a profile")
        out["by_phase"][ph] = e
    return out
