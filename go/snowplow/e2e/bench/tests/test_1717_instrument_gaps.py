"""#1717: the instrument gaps run 34 attempt 7 left.

  1 the URL sequence of a sign-in arrival (pushState / replaceState / popstate, path only, ms from the load's t0)
  2 the krateo:* User Timing marks (absent / unobservable are not 0)
  3 the first-login lane, build-join and unseeded-capacity families (absent in this SUT is a recorded state; a
    declared one is refused at the preflight)
  4 mutate_failed samples are not "never converged"
  5 the viewed-tier enqueue bursts, with what snowplow exposes beside them and what it does not
  6 the CPU profiler: kept out of the gated phases (the bench's choice), what it cost where the evidence can say

`tests/fixtures/verdict_1717.json` is the new fields of a verdict.json produced from synthetic evidence (the run 34
attempt 7 shapes); the test regenerates it and compares (UPDATE_1717_FIXTURE=1 rewrites it, on purpose).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from bench import instr1717, k6eval, load606, load606_job
from tests.test_k6_830 import _write_out
from tests.test_cpu_profiles_run12 import FakeClock, ProfSnow, TOKEN

BENCH_DIR = Path(__file__).resolve().parent.parent
NODE = shutil.which("node")
needs_node = pytest.mark.skipif(NODE is None, reason="node is not installed")
FIXTURE = BENCH_DIR / "tests" / "fixtures" / "verdict_1717.json"


# ─── 1 + 2. the page's observer, under node ─────────────────────────────────

_DRIVER = r"""
import { readFileSync } from 'node:fs'
import * as pl from './pageload.mjs'
const cases = JSON.parse(readFileSync(process.argv[2], 'utf8'))
let clock = 0
Object.defineProperty(globalThis, 'performance', { value: { now: () => clock, timeOrigin: 1e12 }, configurable: true })
const listeners = {}
const observers = {}
globalThis.window = { location: { href: 'http://localhost:8080/login', pathname: '/login', search: '' },
                      fetch: () => Promise.resolve({ ok: true }), performance: globalThis.performance,
                      addEventListener: (k, f) => { listeners[k] = f } }
globalThis.history = { pushState () {}, replaceState () {} }
globalThis.document = { addEventListener () {}, querySelectorAll: () => [], body: null }
globalThis.MutationObserver = class { observe () {} }
window.PerformanceObserver = class {
  constructor (cb) { this.cb = cb }
  observe (o) {
    if (cases.noMarks && o.type === 'mark') throw new Error('unsupported')
    observers[o.type] = { cb: this.cb, buffered: o.buffered }
  }
}
;(0, eval)(pl.OBSERVER)
const b = window.__bench
const at = (t, f) => { clock = t; f() }
const go = (kind, path) => { window.location.pathname = path; if (kind === 'popstate') listeners.popstate(); else history[kind]({}, '', path) }
const marks = (entries) => { if (observers.mark) observers.mark.cb({ getEntries: () => entries }) }
for (const step of cases.steps) {
  at(step.t, () => {
    if (step.arm) { b.armLogin = true; b.submitAt = step.t; b.signinMs = null }
    if (step.go) go(step.go[0], step.go[1])
    if (step.click) { b.armClick = true; document.addEventListener = () => {}; }
    if (step.marks) marks(step.marks.map(([name, startTime, endpoint]) => ({ name, startTime, detail: endpoint === undefined ? undefined : { endpoint } })))
  })
}
clock = cases.read
const nav = pl.navOf(b, b.markFrom, clock)
process.stdout.write(JSON.stringify({
  nav, navT0: b.navT0, markFrom: b.markFrom, observed: b.marksObserved, markObserver: !!observers.mark,
  buffered: observers.mark ? observers.mark.buffered : null, hasResource: !!observers.resource,
  json: pl.loadNavOf({ nav }), marksOf: cases.names.map((n) => pl.markNameOf(n)),
  paths: cases.locs.map((l) => pl.hopPathOf(l)), nullJson: pl.loadNavOf({ ms: 1 }),
  sources: [pl.navOf.toString(), pl.markNameOf.toString(), pl.hopPathOf.toString()],
}))
"""

NAMES = ["krateo:nav-answer", "krateo:page-read-start", "krateo:page-answer", "krateo:a.b_c-1",
         "krateo:", "krateo:Upper", "krateo:with space", "krateo:/dashboard?user=alice", "krateo:" + "x" * 80,
         "react:render", "", None, 5]


def _observer(tmp_path, steps, read, **kw):
    (tmp_path / "pageload.mjs").write_text((BENCH_DIR / "k6" / "pageload.js").read_text())
    (tmp_path / "drv.mjs").write_text(_DRIVER)
    (tmp_path / "cases.json").write_text(json.dumps(
        {"steps": steps, "read": read, "names": NAMES, "locs": [{"pathname": "/a/b"}, {}, None], **kw}))
    p = subprocess.run([NODE, str(tmp_path / "drv.mjs"), str(tmp_path / "cases.json")],
                       capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


@needs_node
def test_a_sign_in_arrival_records_each_hop_from_the_one_that_leaves_login(tmp_path):
    out = _observer(tmp_path, [
        {"t": 100, "arm": True},
        {"t": 130, "go": ["replaceState", "/login"]},                 # still on /login: no load yet, not a hop
        {"t": 400, "go": ["pushState", "/"]},                         # leaves /login: t0, the first hop at 0
        {"t": 640, "go": ["replaceState", "/dashboard"]},
        {"t": 700, "go": ["popstate", "/dashboard"]}], read=900)
    assert out["navT0"] == 400 and out["markFrom"] == 100            # marks count from the submit
    assert [(k, p) for k, p, _ in out["nav"]["hops"]] == [("pushState", "/"), ("replaceState", "/dashboard"),
                                                         ("popstate", "/dashboard")]
    assert [ms for _, _, ms in out["nav"]["hops"]] == [0, 240, 300]


@needs_node
def test_a_route_click_starts_its_own_sequence_and_a_hop_before_it_is_not_in_it(tmp_path):
    out = _observer(tmp_path, [
        {"t": 100, "arm": True}, {"t": 400, "go": ["pushState", "/"]}, {"t": 700, "go": ["pushState", "/dashboard"]},
        {"t": 1000, "go": ["pushState", "/compositions"]}], read=1500)
    # the page's click listener restarts the clock in the real page; under this fake it is the second restart that
    # matters: a hop recorded after the sign-in's t0 belongs to that load until the next restart
    assert [p for _, p, _ in out["nav"]["hops"]] == ["/", "/dashboard", "/compositions"]
    assert out["nav"]["hops"][-1][2] == 600


@needs_node
def test_the_marks_are_krateo_only_named_in_the_closed_form_and_relative_to_t0(tmp_path):
    EP = "http://localhost:8081/call?apiVersion=widgets.templates.krateo.io%2Fv1beta1&resource=flexes&name=page-dashboard&extras=%7B%22username%22%3A%22alice%22%7D"
    out = _observer(tmp_path, [
        {"t": 100, "arm": True}, {"t": 400, "go": ["pushState", "/"]},
        {"t": 450, "marks": [["krateo:nav-answer", 430.5, "/call?resource=menus&name=sidebar-nav&u=alice"],
                             ["react:render", 431], ["krateo:Upper", 432],
                             ["krateo:/dashboard?user=alice", 433]]},
        {"t": 900, "marks": [["krateo:page-read-start", 520, EP], ["krateo:page-answer", 880, EP],
                             ["krateo:page-answer", 890, "/other"], ["krateo:page-drawn", 910, EP],
                             ["krateo:before-submit", 50]]}], read=950)
    n = out["nav"]
    assert n["marks"] == {"krateo:nav-answer": [30.5, 30.5, 1, "/call"],
                          "krateo:page-read-start": [120, 120, 1, "/call"],
                          "krateo:page-answer": [480, 490, 2, "/call"],      # the first fire's endpoint, path only
                          "krateo:page-drawn": [510, 510, 1, "/call"]}       # first, last, count; the mark before the submit is out
    assert n["rejected"] == 2 and n["observed"] is True              # two krateo:* names outside the form, counted
    assert out["markObserver"] and out["buffered"] is True and out["hasResource"]
    assert "alice" not in json.dumps(out) and "react" not in json.dumps(n) and "extras" not in json.dumps(n)
    assert out["marksOf"] == ["krateo:nav-answer", "krateo:page-read-start", "krateo:page-answer", "krateo:a.b_c-1",
                              None, None, None, None, None, None, None, None, None]
    assert out["paths"] == ["/a/b", "", ""]


@needs_node
def test_a_page_that_cannot_observe_marks_says_so_and_a_page_with_none_says_none(tmp_path):
    blind = _observer(tmp_path, [{"t": 100, "arm": True}, {"t": 400, "go": ["pushState", "/"]}], 500, noMarks=True)
    assert blind["observed"] is False and blind["nav"]["marks"] == {} and blind["nav"]["hops"][0][:2] == ["pushState", "/"]
    seeing = _observer(tmp_path, [{"t": 100, "arm": True}, {"t": 400, "go": ["pushState", "/"]}], 500)
    assert seeing["observed"] is True and seeing["nav"]["marks"] == {}
    assert seeing["nullJson"] is None
    assert json.loads(seeing["json"]) == {"hops": [["pushState", "/", 0]], "marks": {}, "rejected": 0, "observed": True}
    # shipped into the page as text: never an export keyword
    assert not any(s.lstrip().startswith("export") for s in seeing["sources"])


def test_browser_js_ships_navof_with_the_load_read_and_clears_hops_at_every_clock_start():
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    # #1775: the read ships with the settle (pageload.settleReadSource), in one page turn
    assert "${navOf.toString()}" in (BENCH_DIR / "k6" / "pageload.js").read_text() and "settleReadSource(arg)" in src
    assert "loadNavOf(res.load)" in src and "md.load_nav = nav" in src
    assert "delete md.load_nav" in src
    assert src.count("b.hops = []; b.markFrom = b.navT0") == 2     # markStart, and the history fallback
    assert "load_nav" in (BENCH_DIR / "bench" / "instr1717.py").read_text()   # the evaluator reads it back


# ─── 1 + 2. the report, from page-load points' metadata ─────────────────────

def _nav(hops, marks=None, observed=True, rejected=0):
    return json.dumps({"hops": hops, "marks": marks or {}, "rejected": rejected, "observed": observed})


def _load(route, visit, ms, nav, i):
    return {"metric": "browser_page_load_ms", "type": "Point",
            "data": {"time": "2026-11-30T10:00:00Z", "value": ms,
                     "tags": {"session": "s1", "route": route, "visit": visit, "method": "click",
                              "skeleton": "yes", "timeout": "no", "t0": str(1000 + i)},
                     "metadata": {"load_id": f"1:{i}", **({"load_nav": nav} if nav is not None else {})}}}


def _browser(tmp_path, points):
    d = tmp_path / "browser"
    _write_out(d, "browser", points, None, 0)
    return k6eval.read_k6_out(str(d), "browser")


SEQ_A = [["pushState", "/", 0], ["replaceState", "/dashboard", 240]]
SEQ_B = [["pushState", "/", 0], ["replaceState", "/dashboard", 360], ["popstate", "/dashboard", 365]]


def test_the_nav_report_gives_each_hops_offsets_and_the_share_of_each_sequence(tmp_path):
    pts = ([_load("/dashboard", "first", 2500, _nav(SEQ_A, {"krateo:nav-answer": [120, 120, 1],
                                                           "krateo:page-answer": [900, 950, 2]}), i) for i in range(3)]
           + [_load("/dashboard", "first", 3500, _nav([["pushState", "/", 0], ["replaceState", "/dashboard", 360],
                                                      ["popstate", "/dashboard", 365]],
                                                     {"krateo:nav-answer": [200, 200, 1]}), 3)]
           + [_load("/compositions", "warm", 400, _nav([["pushState", "/compositions", 2]]), 4)])
    r = instr1717.nav_report(_browser(tmp_path, pts))
    assert r["status"] == "present" and r["loads_with_nav"] == 5
    g = r["by_route_visit"]["/dashboard first"]
    assert [s["sequence"] for s in g["sequences"]] == [
        "pushState / > replaceState /dashboard", "pushState / > replaceState /dashboard > popstate /dashboard"]
    assert [s["share"] for s in g["sequences"]] == [0.75, 0.25]
    assert g["sequences"][0]["hops"][1]["offset"]["p50_ms"] == 240 and g["sequences"][0]["hops"][1]["offset"]["n"] == 3
    hop = {(h["kind"], h["path"]): h for h in g["hops"]}
    assert hop[("replaceState", "/dashboard")]["first_offset"] == {
        "n": 4, "p50_ms": 240.0, "p95_ms": 342.0, "max_ms": 360.0, "sum_ms": 1080.0}
    assert hop[("pushState", "/")]["share"] == 1.0
    assert g["marks"]["status"] == "present"
    assert g["marks"]["by_mark"]["krateo:page-answer"]["loads"] == 3
    assert g["marks"]["by_mark"]["krateo:page-answer"]["share"] == 0.75
    assert g["marks"]["by_mark"]["krateo:page-answer"]["last_ms"]["p50_ms"] == 950
    assert g["marks"]["by_mark"]["krateo:page-answer"]["fires_per_load_max"] == 2
    assert r["marks_seen"] == ["krateo:nav-answer", "krateo:page-answer"]
    w = r["by_route_visit"]["/compositions warm"]
    assert w["marks"]["status"] == "absent" and "not 0" in w["marks"]["why"]


def test_no_mark_is_absent_a_blind_page_is_unobservable_and_an_old_browser_js_is_absent_not_empty(tmp_path):
    r = instr1717.nav_report(_browser(tmp_path, [_load("/a", "first", 1, _nav(SEQ_A, observed=False), 1)]))
    assert r["by_route_visit"]["/a first"]["marks"]["status"] == "unobservable"
    r = instr1717.nav_report(_browser(tmp_path, [_load("/a", "first", 1, None, 1)]))
    assert r["status"] == "absent" and "not empty" in r["why"]
    assert instr1717.nav_report(None)["status"] == instr1717.UNMEASURED


def test_the_report_cuts_a_query_drops_a_bad_hop_and_a_bad_mark_and_never_keys_by_a_user(tmp_path):
    nav = json.dumps({"hops": [["pushState", "/dashboard?user=alice#x", 5], ["teleport", "/x", 1], ["pushState", 7, 1],
                               ["pushState", "/ok", "soon"]],
                      "marks": {"krateo:ok": [1, 2, 3], "krateo:/p?user=alice": [1, 1, 1], "other": [1, 1, 1],
                                "krateo:bad": ["a", 1, 1]}, "rejected": 4, "observed": True})
    n = instr1717.nav_of({"load_nav": nav})
    assert n["hops"] == [("pushState", "/dashboard", 5.0)] and list(n["marks"]) == ["krateo:ok"]
    assert n["bad"] == 6 and n["rejected"] == 4
    assert instr1717.nav_of({"load_nav": "not json"}) is None and instr1717.nav_of({}) is None
    assert instr1717.nav_of({"load_nav": "[1]"}) is None
    r = instr1717.nav_report(_browser(tmp_path, [_load("/dashboard", "first", 1, nav, 1)]))
    assert "alice" not in json.dumps(r) and r["by_route_visit"]["/dashboard first"]["marks_rejected"] == 4


# ─── 4. mutate_failed ────────────────────────────────────────────────────────

def _f(label, n, ms=100, conv=True, **kw):
    return [dict({"kind": "fresh", "label": label, "converged": conv, "latency_ms": ms if conv else None,
                  "polls": 5 if conv else 300}, **kw) for _ in range(n)]


def _lost(label, n, cls="ConnectionRefusedError", status=0, err="mutate failed"):
    return [{"kind": "fresh", "label": label, "converged": False, "latency_ms": None, "polls": 0, "error": err,
             "poll_ms": 100, "write_status": status, "write_error": "dial tcp 10.0.0.1:8081: refused",
             "write_error_class": cls} for _ in range(n)]


def test_a_failed_write_is_not_a_sample_that_never_converged():
    fresh = _f("list_dep@10", 38) + _lost("list_dep@10", 2)
    r = load606.evaluate([], fresh, [])
    c = {x["check"]: x for x in r["checks"] + r["validity"]} if "validity" in r else {x["check"]: x for x in r["checks"]}
    assert c["fresh_p95_ms[list_dep@10]"]["result"] == "PASS"            # was FAIL: "2/40 samples never converged"
    v = next(x for x in (r.get("validity") or r["checks"]) if x["check"] == "fresh_samples[list_dep@10]")
    assert v["value"] == 38 and v["mutate_failed"] == 2 and "2 sample(s) lost to a failed write" in v["note"]
    rep = r["report"]["fresh_mutate_failed_report_only"]["list_dep@10"]
    assert rep["lost"] == 2 and rep["of"] == 40 and rep["by_error_class"] == {"ConnectionRefusedError": 2}
    assert rep["by_write_status"] == {"0": 2} and "refused" not in json.dumps(rep)   # the class, never the message


def test_a_sample_that_polled_and_never_converged_still_fails_and_the_phases_probe_spelling_counts():
    r = load606.evaluate([], _f("list_dep@10", 37) + _f("list_dep@10", 1, conv=False) + _lost("list_dep@10", 2), [])
    c = {x["check"]: x for x in r["checks"]}
    assert c["fresh_p95_ms[list_dep@10]"]["result"] == "FAIL" and "1/38 samples never" in c["fresh_p95_ms[list_dep@10]"]["why"]
    assert load606.is_mutate_failed({"error": "mutate_failed", "polls": 0})
    assert not load606.is_mutate_failed({"error": "mutate failed", "polls": 3})
    assert not load606.is_mutate_failed({"converged": False, "polls": 0})
    # the curve (a label that is not the gate) carries the count beside its own
    r = load606.evaluate([], _f("list_dep@10", 40) + _f("list_dep@1", 38) + _lost("list_dep@1", 2), [])
    assert r["report"]["fresh_curve_report_only"]["list_dep@1"]["mutate_failed"] == 2
    assert r["report"]["fresh_curve_report_only"]["list_dep@1"]["samples"] == 38


def test_too_many_lost_samples_leave_too_few_to_judge_and_the_verdict_says_how_many():
    r = load606.evaluate([], _f("list_dep@10", 10) + _lost("list_dep@10", 30), [])
    v = next(x for x in r["validity"] if x["check"] == "fresh_samples[list_dep@10]")
    assert v["result"] == "FAIL" and v["mutate_failed"] == 30 and r["verdict"] == "INVALID"


def test_the_probe_keeps_the_write_failures_class_not_only_its_message():
    class W:
        ok, status, error, error_class = False, 0, "dial tcp refused", "ConnectionRefusedError"
    recs = load606.freshness_probe(None, "t", "/p", lambda m: W(), samples=1, sleep=lambda s: None)
    assert recs[0]["write_error_class"] == "ConnectionRefusedError" and recs[0]["polls"] == 0
    assert load606.is_mutate_failed(recs[0])


# ─── 3. the families ─────────────────────────────────────────────────────────

LANE = "snowplow_first_login_lane_"
JOIN = "snowplow_build_join_"
UNSEEDED = "snowplow_learned_classes_unseeded_capacity"
T0 = 1_793_000_000.0
HIST = {"count": 0, "sum_sec": 0.0, "buckets": {"0.01": 0, "+Inf": 0}}


def _lane(k, with_lane=True, with_join=True):
    """The expvar members a SUT with PR #1648 publishes, at sample k."""
    x = {UNSEEDED: 2 if k > 10 else 0}
    if with_lane:
        x.update({LANE + "enqueued_total": 3 * k, LANE + "started_total": 3 * k, LANE + "completed_total": 2 * k,
                  LANE + "handed_back_total": k, LANE + "rejected_total": k // 5, LANE + "no_units_total": k // 10,
                  LANE + "units_total": 40 * k, LANE + "running": k % 3, LANE + "queue_depth": k % 4,
                  LANE + "secret_to_complete_seconds": {"count": 2 * k, "sum_sec": 1.5 * k,
                                                        "buckets": {"0.01": 0, "+Inf": 2 * k}}})
    if with_join:
        x.update({JOIN + "waiting": k % 2, JOIN + "total": 7 * k, JOIN + "fell_through_total": k,
                  JOIN + "cancelled_total": 0, JOIN + "wait_seconds": {"count": 7 * k, "sum_sec": 0.7 * k}})
    return x


VIEWED = "snowplow_refresher_viewed_enqueue_total"
MARKS = "snowplow_deps_dirty_mark_attribution"


def _mem(profile_gated=False, with_lane=True, with_join=True, n=41, plan_extra=None):
    """mem606's stream shaped like run 34 attempt 7: 15 s samples, the load seen at the 2nd; a storm of 60 s, the
    composite burst at +300 s (window +240 .. +420 s); viewed enqueues steady, with two bursts."""
    plan = {"profile_s": 30, "storm_s": 60.0, "every_s": 300.0, "burst_at_s": 300.0, "burst_pre_s": 60.0,
            "burst_post_s": 120.0, **({} if profile_gated is None else {"profile_gated": profile_gated}),
            **(plan_extra or {})}
    recs = [{"kind": "mem_start", "t": T0, "cpu_plan": plan}]
    viewed = 0
    for k in range(n):
        t = T0 + 15 * k
        viewed += {20: 1885, 21: 5448}.get(k, 40)
        extra = {VIEWED: viewed, "snowplow_refresher_enqueue_total": viewed * 3 + 7 * k,
                 "snowplow_refresher_viewed_promoted_total": 2 * k + (900 if k >= 20 else 0),
                 "snowplow_refresher_viewed_customer_triggered_total": k,
                 "snowplow_refresher_viewed_unsubscribed_total": 0,
                 MARKS: {"by_bucket": [{"class": "list_dep", "count": 100 * k + (1500 if k >= 21 else 0)},
                                       {"class": "get", "count": 3 * k}]},
                 **_lane(k, with_lane, with_join)}
        rec = {"kind": "mem", "t": t, "vars_status": 200, "readyz": 200, "num_gc": 10 + k,
               "families": {"first_login_lane": with_lane, "build_join": with_join,
                            "learned_classes_unseeded_capacity": True},
               "extra": extra}
        if k == 1:
            rec["load_detected"] = True
        recs.append(rec)
    recs.append({"kind": "mem_end", "t": T0 + 15 * n})
    return recs


ANCHOR = T0 + 15                                  # the load seen at the 2nd sample
BURST = (ANCHOR + 240, ANCHOR + 420)


def _profiles(starts):
    return [{"kind": "cpu_profile", "t": s + 30, "t_start": s, "t_end": s + 30, "seconds": 30,
             "window": "burst" if BURST[0] <= s < BURST[1] else "storm" if s < ANCHOR + 60 else "periodic",
             "status": 200, "profile": f"cpu-{i:02d}.pb.gz", "bytes": 100, "prof_start": s, "prof_duration_s": 30.0}
            for i, s in enumerate(starts, 1)]


def _tops(cpu_by_k):
    """kubectl top's one-pod rows (`NAME CPU MEMORY`), one per sample index k, 7 s after the mem sample."""
    return [{"kind": "top", "t": T0 + 15 * k + 7, "raw": f"snowplow-6f9c {m}m 9000Mi"} for k, m in cpu_by_k.items()]


def test_a_sut_without_the_lane_is_a_recorded_state_not_a_crash_and_not_zero():
    r = instr1717.families_report(_mem(with_lane=False))
    assert r["status"] == "sampled" and r["samples"] == 41
    lane = r["families"]["first_login_lane"]
    assert lane["status"] == "absent" and lane["recorded_absent_samples"] == 41 and "not 0" in lane["why"]
    assert r["families"]["build_join"]["status"] == "present"
    assert r["families"]["learned_classes_unseeded_capacity"]["gauges"][UNSEEDED] == {"last": 2, "max": 2}
    # a stream with no sample at all says so, per family, never "absent in this SUT"
    none = instr1717.families_report([{"kind": "mem_start", "t": T0}])
    assert none["status"] == "no_samples" and none["families"] == {}


def test_the_lane_and_build_join_counters_are_deltas_per_phase_and_their_gauges_last_and_peak():
    r = instr1717.families_report(_mem())
    lane = r["families"]["first_login_lane"]
    allp = lane["by_phase"]["all"]
    assert allp[LANE + "enqueued_total"] == 3 * 40 and allp[LANE + "completed_total"] == 2 * 40
    assert allp[LANE + "handed_back_total"] == 40 and allp[LANE + "rejected_total"] == 8 and allp[LANE + "no_units_total"] == 4
    assert allp[LANE + "secret_to_complete_seconds/count"] == 80
    assert lane["derived"] == {"secret_to_complete_mean_s": 0.75, "handed_back_share_of_enqueued": 0.3333,
                               "completed_share_of_enqueued": 0.6667}
    assert lane["gauges"][LANE + "running"]["max"] == 2 and lane["gauges"][LANE + "queue_depth"]["max"] == 3
    assert lane["by_phase"]["all"]["seconds"] == 600.0 and lane["restarts"] == 0
    assert set(lane["by_phase"]) >= {"storm", "burst", "steady", "all"}
    join = r["families"]["build_join"]
    assert join["by_phase"]["all"][JOIN + "total"] == 280 and join["derived"] == {"fell_through_share_of_joins": 0.1429}
    assert join["gauges"][JOIN + "waiting"] == {"last": 0, "max": 1}


def test_a_restart_counts_the_later_sample_from_zero():
    mem = _mem()
    for m in mem:
        if m["kind"] == "mem" and m["t"] >= T0 + 15 * 20:
            for k in list(m["extra"]):
                if k.startswith(LANE) and k.endswith("_total"):
                    m["extra"][k] = 1
            m["num_gc"] = 3
    lane = instr1717.families_report(mem)["families"]["first_login_lane"]
    assert lane["restarts"] == 1


def test_the_sampler_asks_for_all_three_families_and_records_which_the_sut_has():
    pre = load606.RUN8_VARS_PREFIXES
    assert not load606.prefixes_missing(pre)
    assert {LANE, JOIN, UNSEEDED} <= set(pre)
    assert load606.prefixes_missing(("snowplow_refresher_",)) and LANE in load606.prefixes_missing(("snowplow_x",))
    doc = {"memstats": {"HeapInuse": 1048576}, LANE + "enqueued_total": 3, UNSEEDED: 0, JOIN + "total": 1}

    class S:
        def get(self, path, token):
            return load606.Response(200, json.dumps(doc).encode() if path == "/debug/vars" else b"", 1)
    got = load606.mem_sample(S(), TOKEN, tuple(pre))
    assert got["families"] == {"first_login_lane": True, "build_join": True, "learned_classes_unseeded_capacity": True}
    assert got["extra"][LANE + "enqueued_total"] == 3
    del doc[LANE + "enqueued_total"]
    assert load606.mem_sample(S(), TOKEN, tuple(pre))["families"]["first_login_lane"] is False


def test_a_declared_family_is_refused_at_the_preflight_when_the_sut_lacks_it():
    class Snow:
        timeout = 5.0

        def __init__(self, doc, status=200):
            self.doc, self.status = doc, status

        def get(self, path, token, **kw):
            assert path == "/debug/vars"
            return load606.Response(self.status, json.dumps(self.doc).encode(), 1)
    dl = 10 ** 12
    lacks = load606.expvar_families_read(Snow({UNSEEDED: 1}), "t", ["first_login_lane", "build_join"], deadline=dl)
    assert lacks["status"] == "read" and lacks["missing"] == ["build_join", "first_login_lane"]
    has = load606.expvar_families_read(Snow({UNSEEDED: 1, LANE + "running": 0}), "t", ["first_login_lane"], deadline=dl)
    assert has["missing"] == [] and has["families"] == {"first_login_lane": True, "build_join": False,
                                                        "learned_classes_unseeded_capacity": True}
    undeclared = load606.expvar_families_read(Snow({}), "t", [], deadline=dl)
    assert undeclared["missing"] == [] and undeclared["families"]["first_login_lane"] is False      # recorded, not refused
    unread = load606.expvar_families_read(Snow({}, status=403), "t", ["build_join"], deadline=dl)
    assert unread["status"] == "unread" and "403" in unread["why"]


def test_the_preflight_command_refuses_in_its_own_record(monkeypatch, capsys):
    ok = {"ok": True, "refused": [], "routes": []}
    monkeypatch.setattr(load606, "preflight", lambda *a, **k: dict(ok, refused=[]))
    monkeypatch.setattr(load606, "login", lambda *a, **k: "tok")
    monkeypatch.setattr(load606, "expvar_families_read", lambda c, t, exp, deadline: {
        "kind": "expvar_families", "status": "read", "expected": exp, "missing": ["first_login_lane"],
        "unknown": [], "families": {"first_login_lane": False}, "why": None})
    args = ["preflight", "--snowplow-url", "http://s", "--authn-url", "http://a", "--user", "u", "--password", "p",
            "--init", "/x", "--debug-user", "dbg", "--expect-family", "first_login_lane"]
    assert load606.main(args) == 2
    rec = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert rec["ok"] is False and rec["refused"][0] == {
        "path": "(expvar families)", "status": None, "body": "declared expected, absent from this SUT: first_login_lane"}
    assert rec["expvar_families"]["missing"] == ["first_login_lane"]


def test_the_declaration_is_checked_offline_and_a_typo_declares_nothing_so_it_is_refused():
    assert load606.parse_expected_families("build_join, first_login_lane build_join") == ["build_join", "first_login_lane"]
    assert load606.parse_expected_families("") == [] and load606.parse_expected_families(None) == []
    with pytest.raises(ValueError, match="first_login_lan"):
        load606.parse_expected_families("first_login_lan")
    p = subprocess.run(["python3", "-m", "bench.load606", "families-parse", "--declared", "nope"],
                       cwd=BENCH_DIR, capture_output=True, text=True)
    assert p.returncode == 2 and "refusing" in p.stderr
    p = subprocess.run(["python3", "-m", "bench.load606", "families-parse", "--declared", "build_join"],
                       cwd=BENCH_DIR, capture_output=True, text=True)
    assert p.returncode == 0 and p.stdout.strip() == "build_join"


def test_the_preflight_job_carries_the_debug_reader_and_each_declared_family():
    y = load606_job.render_preflight(snowplow_url="http://s", authn_url="http://a", user="u", password="p", init="/x",
                                     frontend_ns="n", builders_ns="n", src="# src", debug_user="dbg",
                                     expect_families=("build_join", "first_login_lane"))
    assert re.search(r'--full-walk \\\n\s+--debug-user "dbg" --expect-family "build_join" --expect-family "first_login_lane"\n', y)
    plain = load606_job.render_preflight(snowplow_url="http://s", authn_url="http://a", user="u", password="p",
                                         init="/x", frontend_ns="n", builders_ns="n", src="# src")
    assert "--debug-user" not in plain and "--expect-family" not in plain
    cli = subprocess.run(["python3", "-m", "bench.load606_job", "--preflight-only", "--snowplow-url", "http://s",
                          "--authn-url", "http://a", "--password", "p", "--init", "/x", "--check-families",
                          "--expect-family", "build_join"], cwd=BENCH_DIR, capture_output=True, text=True)
    assert cli.returncode == 0 and '--expect-family "build_join"' in cli.stdout and "--debug-user" in cli.stdout


def test_a_declared_family_no_sample_carried_makes_the_run_invalid_a_carried_one_passes():
    pre = [{"kind": "preflight", "expvar_families": {"kind": "expvar_families", "expected": ["first_login_lane"]}}]
    assert instr1717.families_check(pre, _mem())["result"] == "PASS"
    c = instr1717.families_check(pre, _mem(with_lane=False))
    assert c["result"] == "FAIL" and c["value"]["missing"] == ["first_login_lane"] and "carried by none of" in c["why"]
    assert instr1717.families_check([{"kind": "preflight"}], _mem(with_lane=False)) is None      # nothing declared
    v = load606.evaluate([], _f("list_dep@10", 40), [], mem=_mem(with_lane=False), preflights=pre)
    assert v["verdict"] == "INVALID"
    assert any(x["check"] == "mem606.expected_expvar_families" and x["result"] == "FAIL" for x in v["validity"])


# ─── 5. the viewed-tier bursts ───────────────────────────────────────────────

def test_the_largest_viewed_intervals_come_with_every_concurrent_counter_snowplow_exposes():
    r = instr1717.viewed_burst_report(_mem())
    assert r["status"] == "present" and r["intervals"] == 40
    top = r["top_intervals"]
    assert [p["viewed_enqueue"] for p in top[:2]] == [5448, 1885] and top[0]["per_15s"] == 5448.0
    assert top[0]["concurrent"]["viewed_customer_triggered"] == 1 and top[1]["concurrent"]["viewed_promoted"] == 902
    assert top[0]["dirty_marks_by_class"] == {"list_dep": 3600, "get": 3} or top[0]["dirty_marks_by_class"]["list_dep"] > 1000
    assert top[1]["dirty_marks_by_class"]["list_dep"] == 100
    assert len(top) == instr1717.BURST_TOP and top[2]["viewed_enqueue"] == 40
    assert r["by_phase"]["burst"]["per_15s"]["max_enq"] == 5448.0       # both bursts fall in the composite burst window
    assert r["by_phase"]["burst"]["viewed_enqueues"] == 7733 and r["by_phase"]["steady"]["per_15s"]["max_enq"] == 40.0
    assert "viewed enqueues by path (which caller enqueued: a dirty mark, a viewer's arming, a promotion, a re-enqueue)" \
        in r["missing_attribution"]
    assert VIEWED in r["counter"] and DIRTY_KEYS <= set(r["companions"])


DIRTY_KEYS = {"snowplow_refresher_viewed_promoted_total", "snowplow_deps_dirty_mark_attribution"}


def test_a_short_interval_is_normalised_to_15_s_and_an_image_without_the_counter_says_absent():
    mem = [{"kind": "mem_start", "t": T0}] + [
        {"kind": "mem", "t": T0 + 5 * k, "vars_status": 200, "extra": {VIEWED: 100 * k}} for k in range(1, 5)]
    r = instr1717.viewed_burst_report(mem)
    assert r["top_intervals"][0]["viewed_enqueue"] == 100 and r["top_intervals"][0]["per_15s"] == 300.0
    none = instr1717.viewed_burst_report([{"kind": "mem", "t": T0, "extra": {}}])
    assert none["status"] == "absent" and "not 0" in none["why"]


# ─── 6. the profiler ─────────────────────────────────────────────────────────

def test_by_default_the_profiler_only_runs_inside_the_burst_window_and_ends_inside_it(tmp_path):
    plan = load606.CpuPlan(profile_s=30, storm_s=100, every_s=50, burst_at_s=300, burst_pre_s=60, burst_post_s=120)
    assert plan.profile_gated is False
    clk, recs = FakeClock(), []
    n = load606.cpu_profiler(ProfSnow(clk), plan, token_fn=lambda: TOKEN, anchor_fn=lambda: 0.0,
                             stopped=lambda: clk.t >= 900, out_dir=str(tmp_path), sink=recs.append,
                             clock=clk.now, sleep=clk.sleep)
    assert n == len(recs) > 0 and {r["window"] for r in recs} == {"burst"}
    assert recs[0]["t_start"] >= 240 and max(r["t_end"] for r in recs) <= 420 + 1       # a profile never spills out
    # the storm (0..100) and everything after the burst window: not one profile
    assert not [r for r in recs if r["t_start"] < 240]


def test_a_profile_that_would_run_past_the_burst_windows_end_is_not_started(tmp_path):
    plan = load606.CpuPlan(profile_s=30, storm_s=10, every_s=50, burst_at_s=100, burst_pre_s=10, burst_post_s=45)
    clk, recs = FakeClock(), []
    load606.cpu_profiler(ProfSnow(clk), plan, token_fn=lambda: TOKEN, anchor_fn=lambda: 0.0,
                         stopped=lambda: clk.t >= 400, out_dir=str(tmp_path), sink=recs.append,
                         clock=clk.now, sleep=clk.sleep)
    assert [(r["t_start"], r["t_end"]) for r in recs] == [(90.0, 120.2)]    # window 90..145: one 30 s profile; a 2nd would end past 145


def test_no_burst_means_no_profile_at_all_when_the_gated_phases_are_kept_out(tmp_path):
    plan = load606.CpuPlan(profile_s=30, storm_s=100, every_s=50)
    clk, recs = FakeClock(), []
    load606.cpu_profiler(ProfSnow(clk), plan, token_fn=lambda: TOKEN, anchor_fn=lambda: 0.0,
                         stopped=lambda: clk.t >= 500, out_dir=str(tmp_path), sink=recs.append,
                         clock=clk.now, sleep=clk.sleep)
    assert recs == []


def test_the_opt_in_flag_reaches_the_plan_the_job_and_the_stream():
    m = load606_job.render_mem(snowplow_url="http://s", authn_url="http://a", user="u", password="pw", duration_s=60,
                               burst_at_s=1350)
    assert "--cpu-profile-gated" not in m
    g = load606_job.render_mem(snowplow_url="http://s", authn_url="http://a", user="u", password="pw", duration_s=60,
                               burst_at_s=1350, cpu_profile_gated=True)
    assert "--burst-at-s 1350 --cpu-profile-gated \\" in g
    sh = (BENCH_DIR / "run606.sh").read_text()
    assert "CPU_PROFILE_GATED:-0" in sh and "--cpu-profile-gated" in sh
    recs = []

    class Quiet:
        timeout = 5.0

        def get(self, path, token, **kw):
            return load606.Response(200 if path == "/readyz" else 404, b"", 1)
    load606.memwatch(Quiet(), lambda: TOKEN, duration_s=0.3, interval_s=0.1, out_dir="/tmp/bench1717-nothing",
                     sink=recs.append, cpu=load606.CpuPlan(profile_s=1, storm_s=5, burst_at_s=None))
    assert recs[0]["cpu_plan"]["profile_gated"] is False
    shutil.rmtree("/tmp/bench1717-nothing", ignore_errors=True)


def _win(mem):
    return load606.cpu_profile_windows(mem)


def test_kept_out_passes_when_no_gated_second_is_profiled_and_fails_when_one_is():
    mem = _mem() + _profiles([BURST[0] + 30 * i for i in range(6)])
    c = load606.profiling_gate_check(_win(mem))
    assert c["result"] == "PASS" and c["value"] == 0 and c["profiled_by_phase"] == {
        "profiles": 6, "profiled_s": 180.0, "in_storm_s": 0.0, "in_burst_s": 180.0, "in_churn_or_steady_s": 0.0}
    assert load606.cpu_storm_check(_win(mem)) is None             # the storm's coverage is not owed to a plan that skips it
    bad = mem + _profiles([ANCHOR + 10, ANCHOR + 500])
    c = load606.profiling_gate_check(_win(bad))
    assert c["result"] == "FAIL" and c["value"] == 60.0 and "storm 30.0 s, churn or steady 30.0 s" in c["why"]


def test_opting_in_makes_the_run_a_profiling_run_whose_gates_are_not_judged():
    mem = _mem(profile_gated=True) + _profiles([ANCHOR + 30 * i for i in range(2)])
    c = load606.profiling_gate_check(_win(mem))
    assert c["result"] == "FAIL" and "profiling run" in c["why"]
    v = load606.evaluate([], _f("list_dep@10", 40), [], mem=mem)
    assert v["verdict"] == "INVALID" and v["report"]["profiling"]["policy"]["profiling"] == load606.PROFILING_IN_GATED


def test_a_plan_recorded_before_1717_is_judged_as_it_was_and_reported_as_legacy():
    mem = _mem(profile_gated=None) + _profiles([ANCHOR + 30 * i for i in range(2)] + [ANCHOR + 500])
    win = _win(mem)
    assert "profile_gated" not in win["plan"] and load606.profiling_policy(win) == load606.PROFILING_LEGACY
    assert load606.profiling_gate_check(win) is None               # no new validity bar on old evidence
    assert load606.cpu_storm_check(win) is not None                # its storm coverage bar stands
    v = load606.evaluate([], _f("list_dep@10", 40), [], mem=mem)
    pol = v["report"]["profiling"]["policy"]
    assert pol["profiling"] == load606.PROFILING_LEGACY and pol["profiled_by_phase"]["in_storm_s"] == 60.0
    assert pol["profiled_by_phase"]["in_churn_or_steady_s"] == 30.0 and "before #1717" in pol["why"]


def test_the_profilers_cost_is_read_inside_versus_outside_a_profile_per_phase_and_says_when_it_cannot():
    mem = _mem() + _profiles([BURST[0] + 30 * i for i in range(2)])           # two profiles: 60 s of the burst window
    cpu = {k: 3500 for k in range(41)}
    for k in range(41):
        if BURST[0] <= T0 + 15 * k + 7 < BURST[0] + 60:
            cpu[k] = 3990                                                      # the samples inside a profile
    r = load606.profiling_report(mem, [], None, _tops(cpu), [])
    cost = r["profiler_cost"]
    assert cost["status"] == "measured" and cost["profiles"] == 2 and "metrics-server" in cost["resolution"]
    b = cost["by_phase"]["burst"]
    assert b["inside_profile"]["p50_m"] == 3990 and b["outside_profile"]["p50_m"] == 3500
    assert b["median_difference_m"] == 490.0
    assert cost["by_phase"]["steady"]["not_separable"] == "no sample of the phase is inside a profile"
    # every sample of a phase inside a profile (the storm, profiled back to back): not separable, never 0
    allin = load606.profiling_report(mem, [], None, _tops({k: 3990 for k in (18, 19)}), [])
    assert "median_difference_m" not in allin["profiler_cost"]["by_phase"].get("burst", {})
    assert instr1717.top_cpu_m("snowplow-x 3990m 9Gi") == 3990 and instr1717.top_cpu_m("snowplow-x 4 9Gi") == 4000
    assert instr1717.top_cpu_m("snowplow-x <unknown> 9Gi") is None and instr1717.top_cpu_m("x") is None
    none = load606.profiling_report(mem, [], None, [], [])
    assert none["profiler_cost"]["status"] == instr1717.UNMEASURED


# ─── the verdict.json fixture ────────────────────────────────────────────────

def _fixture_verdict(tmp_path):
    # frontend 1.8.175's four marks (frontend #891), each with its endpoint's path; the 4th load fired only the first
    def four(k):
        return {"krateo:nav-answer": [120 + k, 120 + k, 1, "/call"],
                "krateo:page-read-start": [300 + 2 * k, 300 + 2 * k, 1, "/call"],
                "krateo:page-answer": [900, 950, 2, "/call"],
                "krateo:page-drawn": [1400 + k, 1400 + k, 1, "/call"]}
    pts = ([_load("/dashboard", "first", 2500, _nav(SEQ_A, four(i)), i) for i in range(3)]
           + [_load("/dashboard", "first", 3500, _nav(SEQ_B, {"krateo:nav-answer": [200, 200, 1, "/call"]}), 3)]
           + [_load("/compositions", "warm", 400, _nav([["pushState", "/compositions", 2]]), 4)])
    browser = k6eval.browser_report(_browser(tmp_path, pts))
    mem = _mem(with_lane=True) + _profiles([BURST[0] + 30 * i for i in range(6)])
    cpu = {k: (3990 if BURST[0] <= T0 + 15 * k + 7 < BURST[1] else 3300) for k in range(41)}
    pre = [{"kind": "preflight", "expvar_families": {
        "kind": "expvar_families", "status": "read", "expected": ["build_join", "first_login_lane"], "missing": [],
        "unknown": [], "families": {"first_login_lane": True, "build_join": True,
                                    "learned_classes_unseeded_capacity": True}, "why": None}}]
    fresh = _f("list_dep@10", 38) + _lost("list_dep@10", 2)
    v = load606.evaluate([], fresh, [], mem=mem, tops=_tops(cpu), preflights=pre)
    pick = {c["check"]: c for c in v["validity"] + v["checks"]}
    return {
        "_what": "the #1717 fields of a verdict.json, from synthetic evidence shaped like run 34 attempt 7 "
                 "(tests/test_1717_instrument_gaps.py::_fixture_verdict); regenerate with UPDATE_1717_FIXTURE=1",
        "report.browser.nav_sequence_report_only": browser["nav_sequence_report_only"],
        "report.expvar_families_report_only": v["report"]["expvar_families_report_only"],
        "report.viewed_burst_report_only": v["report"]["viewed_burst_report_only"],
        "report.fresh_mutate_failed_report_only": v["report"]["fresh_mutate_failed_report_only"],
        "report.fresh_curve_report_only": v["report"]["fresh_curve_report_only"],
        "validity.fresh_samples[list_dep@10]": pick["fresh_samples[list_dep@10]"],
        "checks.fresh_p95_ms[list_dep@10]": pick["fresh_p95_ms[list_dep@10]"],
        "validity.mem606.profiling_gated_phases": pick["mem606.profiling_gated_phases"],
        "validity.mem606.expected_expvar_families": pick["mem606.expected_expvar_families"],
        "report.profiling.policy": v["report"]["profiling"]["policy"],
        "report.profiling.profiler_cost": v["report"]["profiling"]["profiler_cost"],
    }


def test_the_new_fields_in_a_verdict_match_the_committed_fixture(tmp_path):
    got = json.loads(json.dumps(_fixture_verdict(tmp_path)))
    if os.environ.get("UPDATE_1717_FIXTURE") == "1":
        FIXTURE.write_text(json.dumps(got, indent=1, sort_keys=True) + "\n")
    want = json.loads(FIXTURE.read_text())
    assert got == want
    text = FIXTURE.read_text()
    assert not re.search(r"alice|user=|\?[a-z]+=|password", text)
    assert want["report.expvar_families_report_only"]["families"]["first_login_lane"]["status"] == "present"
    assert want["validity.fresh_samples[list_dep@10]"]["mutate_failed"] == 2
    m = want["report.browser.nav_sequence_report_only"]["by_route_visit"]["/dashboard first"]["marks"]
    assert set(m["by_mark"]) == set(instr1717.MARK_SEQUENCE) and m["absent_from_sequence"] == []
    assert m["by_mark"]["krateo:page-drawn"]["endpoints"] == {"/call": 3}
    # the deltas between consecutive marks (first fires), over the three loads that fired both
    assert m["deltas_first_ms"]["krateo:nav-answer -> krateo:page-read-start"]["n"] == 3
    assert m["deltas_first_ms"]["krateo:nav-answer -> krateo:page-read-start"]["p50_ms"] == 181.0
    assert m["deltas_first_ms"]["krateo:page-read-start -> krateo:page-answer"]["p50_ms"] == 598.0
    assert m["deltas_first_ms"]["krateo:page-answer -> krateo:page-drawn"]["p50_ms"] == 501.0
