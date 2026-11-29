"""Snowplow's cache outcome per /call (X-Snowplow-Serve-Outcome: fresh | stale | cold), recorded by both drivers and
reported by the evaluator (run 32 could not tell whether its 71 cold first dashboards were served from the cache).

  the browser driver   pageload.js reads the header at the answer's headers and the call's call_timing metadata
                       carries `serve_outcome`: fresh | stale | cold, `none` for a missing header (a refused or
                       an uncounted response) or a value outside the closed set (never recorded verbatim)
  the load driver      spa.js serveOutcomeOf, counted per answer by navigate.js (call_serve_outcome)
  the evaluator        bench/serveoutcome.py: shares per visit class and route, the over-bar loads and their cold
                       widgets, the first-visit wall time split by any-cold / all-fresh
  the counters         load606.customer_serves_report: the in-run delta of snowplow_customer_serves_total and
                       snowplow_customer_serves_cold_total by outcome and cause

Every mutant (the source changed) must turn the assertions it targets RED."""

from __future__ import annotations

import gzip
import importlib.util
import json
import subprocess
import sys

import pytest

from bench import k6eval, load606, serveoutcome
from tests.test_1066_refresher_fields import _cli, _mem_sample, _write_mem
from tests.test_k6_830 import NODE, needs_node
from tests.test_run606_real_sequence import BENCH_DIR

PAGELOAD = BENCH_DIR / "k6" / "pageload.js"
SPA = BENCH_DIR / "k6" / "spa.js"
SECRET = "alice-the-tenant-user"          # an identity-looking value that must never be recorded

# ─── the browser driver (node) ──────────────────────────────────────────────────────────────────

_DRIVER = r"""
import { readFileSync } from 'node:fs'
import * as pl from './pageload.mjs'
const cases = JSON.parse(readFileSync(process.argv[2], 'utf8'))
// the observer in a fake page: fetch answers per URL with the given headers; Resource Timing entries delivered after
let deliver = null
const answers = {}
globalThis.window = { location: { href: 'http://localhost:8080/dashboard', pathname: '/dashboard' },
  fetch: (input) => { const h = answers[String(input)]; return Promise.resolve(h === undefined ? { ok: true } :
    { ok: true, headers: { get: (k) => (k in h ? h[k] : null) } }) } }
globalThis.history = { pushState () {}, replaceState () {} }
globalThis.document = { addEventListener () {}, querySelectorAll: () => [] }
globalThis.MutationObserver = class { observe () {} }
window.PerformanceObserver = class {
  constructor (cb) { deliver = (es) => cb({ getEntries: () => es }) }
  observe () {}
}
window.addEventListener = () => {}
;(0, eval)(pl.OBSERVER)
for (const c of cases) answers[c.url] = c.headers === null ? undefined : c.headers
for (const c of cases) await window.fetch(c.url)
await new Promise((r) => setTimeout(r, 5))
deliver(cases.map((c) => ({ name: c.url, duration: 10, responseStatus: 200, startTime: 100, nextHopProtocol: 'h2' })))
const ops = pl.callOps(window.__benchCalls, { route: '/dashboard', visit: 'first', during: 'load' }, 0, '1:1')
process.stdout.write(JSON.stringify({
  raw: window.__benchCalls.map((c) => c.serve_outcome),
  recorded: ops.map((o) => JSON.parse(o[3]).serve_outcome),
  all: JSON.stringify(ops)
}))
"""


def _call_url(name):
    return f"http://localhost:8081/call?resource=widgets&name={name}&namespace=ns&extras=%7B%22username%22%3A%22{SECRET}%22%7D"


H = "X-Snowplow-Serve-Outcome"
CASES = [
    {"url": _call_url("a"), "headers": {H: "fresh"}},
    {"url": _call_url("b"), "headers": {H: "stale"}},
    {"url": _call_url("c"), "headers": {H: "cold"}},
    {"url": _call_url("d"), "headers": {}},                          # no header: a refused / an uncounted response
    {"url": _call_url("e"), "headers": {H: f"cold {SECRET}"}},       # outside the closed set: never recorded verbatim
    {"url": _call_url("f"), "headers": {H: "FRESH"}},                # the header's words are exact
    {"url": _call_url("g"), "headers": None},                        # a response with no headers object at all
]
WANT = ["fresh", "stale", "cold", "none", "none", "none", "none"]


def _recorded(tmp_path, mutate=None):
    src = PAGELOAD.read_text()
    if mutate:
        a, b = mutate
        assert src.count(a) == 1, a
        src = src.replace(a, b)
    (tmp_path / "pageload.mjs").write_text(src)
    (tmp_path / "d.mjs").write_text(_DRIVER)
    (tmp_path / "cases.json").write_text(json.dumps(CASES))
    p = subprocess.run([NODE, str(tmp_path / "d.mjs"), str(tmp_path / "cases.json")],
                       capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


@needs_node
def test_the_browser_driver_records_the_header_per_call_and_none_when_it_is_missing(tmp_path):
    out = _recorded(tmp_path)
    assert out["raw"] == WANT and out["recorded"] == WANT
    # identity-free: the closed set only; the identity-looking header value and the URL's extras are nowhere
    assert SECRET not in out["all"] and "extras" not in out["all"]


@needs_node
def test_mutating_the_header_read_fails_the_per_call_assertions(tmp_path):
    for mutant in (("headers.get('X-Snowplow-Serve-Outcome')", "headers.get('X-Snowplow-Refresh-Key')"),
                   ("return v === 'fresh' || v === 'stale' || v === 'cold' ? v : 'none'", "return v || 'none'"),
                   ("return v === 'fresh' || v === 'stale' || v === 'cold' ? v : 'none'", "return v || 'fresh'"),
                   ("return v === 'fresh' || v === 'stale' || v === 'cold' ? v : 'none'", "return 'none'"),
                   ("serve: serveOutcomeOf(r.headers) }", "serve: 'none' }"),
                   ("{ live: k.live, serve_outcome: k.serve }", "{ live: k.live, serve_outcome: 'none' }"),
                   ("m.serve_outcome = SERVE_OUTCOMES.includes(c.serve_outcome) ? c.serve_outcome : 'none'",
                    "m.serve_outcome = 'none'")):
        out = _recorded(tmp_path, mutate=mutant)
        assert out["raw"] != WANT or out["recorded"] != WANT, mutant


_SPA = r"""
import * as spa from './spa.mjs'
const h = { 'X-Snowplow-Serve-Outcome': process.argv[2] }
process.stdout.write(JSON.stringify([spa.serveOutcomeOf(h), spa.serveOutcomeOf({}), spa.serveOutcomeOf(undefined),
                                     spa.serveOutcomeOf({ 'X-Snowplow-Serve-Outcome': 'cold ' + process.argv[3] })]))
"""


def _spa_outcomes(tmp_path, value, mutate=None):
    src = SPA.read_text()
    if mutate:
        assert src.count(mutate[0]) == 1, mutate[0]
        src = src.replace(*mutate)
    (tmp_path / "spa.mjs").write_text(src)
    (tmp_path / "d.mjs").write_text(_SPA)
    p = subprocess.run([NODE, str(tmp_path / "d.mjs"), value, SECRET], capture_output=True, text=True, timeout=60,
                       cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


@needs_node
def test_the_load_driver_reads_the_header_and_a_missing_one_is_none(tmp_path):
    for v in ("fresh", "stale", "cold"):
        assert _spa_outcomes(tmp_path, v) == [v, "none", "none", "none"]
    assert _spa_outcomes(tmp_path, "weird")[0] == "none"
    # navigate.js counts every answer with it, by outcome and the load's kind only
    nav = (BENCH_DIR / "k6" / "navigate.js").read_text()
    assert "SERVE_OUTCOME.add(1, { serve_outcome: serveOutcomeOf(r.headers), kind:" in nav
    assert "call_serve_outcome" in nav and "call_serve_outcome" in k6eval._KEEP


@needs_node
def test_mutating_the_load_drivers_parser_fails_it(tmp_path):
    for mutant in (("headers['X-Snowplow-Serve-Outcome']", "headers['X-Snowplow-Refresh-Key']"),
                   ("SERVE_OUTCOMES.includes(v) ? v : 'none'", "v || 'none'"),
                   ("SERVE_OUTCOMES.includes(v) ? v : 'none'", "v ? v : 'fresh'")):
        assert _spa_outcomes(tmp_path, "cold", mutate=mutant) != ["cold", "none", "none", "none"], mutant


# ─── the evaluator: a synthetic stream ──────────────────────────────────────────────────────────

CALLS = {"fresh-w": ("tables", "ns", "fresh-w"), "cold-w": ("tables", "ns", "cold-w"),
         "stale-w": ("tables", "ns", "stale-w")}


def _stream(loads):
    """loads: [(load_id, visit, route, wall_ms, [(widget, outcome | None (a browser.js before it) [, live])])]."""
    pts = {"browser_page_load_ms": [], "browser_call_ms": []}
    md = {"browser_page_load_ms": [], "browser_call_ms": []}
    for lid, visit, route, wall, calls in loads:
        pts["browser_page_load_ms"].append((wall, {"visit": visit, "route": route, "t0": "1000"}))
        md["browser_page_load_ms"].append({"load_id": lid})
        for c in calls:
            w, oc, *live = c
            r, ns, name = CALLS[w]
            pts["browser_call_ms"].append((20.0, {"during": "load", "visit": visit, "route": route,
                                                   "call_resource": r, "call_namespace": ns, "call_name": name}))
            m = {"fetch": 0, "from_load_ms": 1.0, "response_end": 20.0, "load_id": lid}
            if oc is not None:
                m["serve_outcome"] = oc
            if live and live[0]:
                m["live"] = True
            md["browser_call_ms"].append({"call_timing": json.dumps(m)})
    # a cold call made between loads (a live update's, a later one): not any load's own, never counted
    pts["browser_call_ms"].append((20.0, {"during": "between", "visit": "first", "route": "/dashboard",
                                           "call_resource": "tables", "call_namespace": "ns", "call_name": "cold-w"}))
    md["browser_call_ms"].append({"call_timing": json.dumps({"fetch": 0, "serve_outcome": "cold"})})
    return {"points": pts, "metadata": md, "times": {}}


STREAM = [
    # first visits to /dashboard: two slow ones with a cold widget, one fast all-fresh, one slow with only stale/none
    ("1:1", "first", "/dashboard", 2400.0, [("cold-w", "cold"), ("fresh-w", "fresh"), ("fresh-w", "fresh")]),
    ("2:1", "first", "/dashboard", 1800.0, [("cold-w", "cold"), ("fresh-w", "fresh")]),
    ("3:1", "first", "/dashboard", 300.0, [("fresh-w", "fresh"), ("fresh-w", "fresh")]),
    ("4:1", "first", "/dashboard", 1500.0, [("stale-w", "stale"), ("fresh-w", "none")]),
    ("5:1", "first", "/dashboard", 1200.0, []),                                  # slow, no call recorded
    ("6:1", "first", "/dashboard", 1100.0, [("stale-w", "stale"), ("fresh-w", "fresh")]),   # fresh AND stale: not all fresh
    # warm visits to /compositions: all fresh and fast, one with a stale, and a live re-fetch that must not count
    ("1:2", "warm", "/compositions", 90.0, [("fresh-w", "fresh"), ("fresh-w", "fresh"), ("cold-w", "cold", True)]),
    ("2:2", "warm", "/compositions", 110.0, [("fresh-w", "fresh"), ("stale-w", "stale")]),
]


def _rep(stream=STREAM, over=1000.0):
    return serveoutcome.report(_stream(stream), over)["browser"]


def test_the_share_of_serves_per_visit_class_and_route():
    b = _rep()
    d = b["by_visit_route"]["first /dashboard"]
    assert (d["fresh"], d["stale"], d["cold"], d["none"]) == (6, 2, 2, 1) and d["counted"] == 10
    assert (d["fresh_share"], d["stale_share"], d["cold_share"]) == (0.6, 0.2, 0.2)
    c = b["by_visit_route"]["warm /compositions"]
    assert (c["fresh"], c["stale"], c["cold"]) == (3, 1, 0)             # the live re-fetch's cold serve is not the load's
    assert c["fresh_share"] == 0.75 and c["cold_share"] == 0.0
    assert b["by_visit"]["first"]["cold"] == 2 and b["by_visit"]["warm"]["cold"] == 0


def test_the_over_bar_loads_the_cold_ones_and_which_widgets():
    ob = _rep()["over_bar"]
    # over 1000 ms: 1:1 (cold), 2:1 (cold), 4:1 (stale + none), 6:1 (stale + fresh), 5:1 (no call); 3:1 fast, the warm ones fast
    assert (ob["loads"], ob["over"]) == (8, 5)
    assert (ob["any_cold"], ob["all_fresh"], ob["other"], ob["no_calls"]) == (2, 0, 2, 1)
    assert ob["cold_widgets"] == {"tables/ns/cold-w": 2}
    assert ob["by_visit"]["first"] == {"any_cold": 2, "all_fresh": 0, "other": 2, "no_calls": 1, "over": 5}
    assert ob["by_visit"]["warm"]["over"] == 0


def test_first_visit_wall_time_is_split_by_any_cold_against_all_fresh():
    w = _rep()["wall_by_outcome"]["first"]
    assert w["any_cold"]["n"] == 2 and w["any_cold"]["p50_ms"] == 2100.0 and w["any_cold"]["max_ms"] == 2400.0
    assert w["all_fresh"]["n"] == 1 and w["all_fresh"]["p50_ms"] == 300.0
    assert w["other"]["n"] == 2 and w["no_calls"]["n"] == 1
    assert _rep()["wall_by_outcome"]["warm"]["all_fresh"]["n"] == 1      # 1:2 has a live cold re-fetch, not its own


def test_a_call_a_browser_js_before_this_recorded_is_unrecorded_never_none():
    s = [("1:1", "first", "/dashboard", 2000.0, [("cold-w", None), ("fresh-w", "fresh")])]
    b = _rep(s)
    assert b["unrecorded"] == 1 and b["by_visit_route"]["first /dashboard"]["none"] == 0
    only = serveoutcome.report(_stream([("1:1", "first", "/x", 100.0, [("cold-w", None)])]), 1000.0)["browser"]
    assert only["status"] == "UNMEASURED" and "serve_outcome" in only["why"]
    assert serveoutcome.report(None, 1000.0)["browser"]["status"] == "UNMEASURED"
    assert serveoutcome.outcome_of({"call_timing": json.dumps({"serve_outcome": "bogus"})}) == "none"
    assert serveoutcome.outcome_of({"call_timing": json.dumps({"fetch": 0})}) == serveoutcome.UNRECORDED


def test_the_report_names_no_identity_and_prints_its_lines():
    rep = serveoutcome.report(_stream(STREAM), 1000.0)
    assert rep["result"] == "INFO"
    text = json.dumps(rep)
    assert "user" not in text.lower().replace("user_", "")
    assert any("INFO serve outcome first /dashboard" in ln and "cold 20.0%" in ln for ln in rep["lines"])
    assert any("over 1000 ms: 5 of 8 loads; 2 had a cold serve" in ln for ln in rep["lines"])


def _mutant_module(tmp_path, name, path, a, b):
    src = path.read_text()
    assert src.count(a) == 1, a
    spec = importlib.util.spec_from_file_location(name, tmp_path / f"{name}.py")
    (tmp_path / f"{name}.py").write_text(src.replace(a, b))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _summary(mod, stream=STREAM):
    b = mod.report(_stream(stream), 1000.0)["browser"]
    ob = b["over_bar"]
    return (b["by_visit_route"]["first /dashboard"]["cold"], b["by_visit_route"]["warm /compositions"]["cold"],
            ob["over"], ob["any_cold"], ob["all_fresh"], ob["other"], ob["no_calls"], tuple(ob["cold_widgets"].values()),
            b["wall_by_outcome"]["first"]["any_cold"]["n"], b["wall_by_outcome"]["first"]["all_fresh"]["n"],
            b["wall_by_outcome"]["first"]["any_cold"]["p50_ms"])


def test_mutating_the_evaluator_changes_its_split(tmp_path):
    base = _summary(serveoutcome)
    assert base == (2, 0, 5, 2, 0, 2, 1, (2,), 2, 1, 2100.0)
    src = (BENCH_DIR / "bench" / "serveoutcome.py")
    for i, (a, b) in enumerate((
            ('if "cold" in outs:', 'if "stale" in outs:'),                           # any-cold reads another outcome
            ('return "all_fresh" if all(o == "fresh" for o in outs) else "other"',
             'return "all_fresh" if any(o == "fresh" for o in outs) else "other"'),     # all-fresh becomes any-fresh
            ('l["wall_ms"] > over_ms', 'l["wall_ms"] >= 2400.0'),                       # the bar moves
            ('if m.get("live"):\n            continue', 'if False:\n            continue'),   # a live re-fetch counts
            ('for w in {w for o, w in l["calls"] if o == "cold"}:', 'for w in {w for o, w in l["calls"]}:'),
            ('if t.get("during") != "load":', 'if False:'),
    )):
        mod = _mutant_module(tmp_path, f"mut_so_{i}", src, a, b)
        assert _summary(mod) != base, (a, b)


# ─── the load driver's aggregate, through the stream reader ─────────────────────────────────────

def _k6_stream(tmp_path, points):
    lines = [json.dumps({"type": "Point", "metric": "call_serve_outcome",
                         "data": {"time": "2026-11-29T10:00:00Z", "value": n, "tags": {"serve_outcome": oc, "kind": kind}}})
             for oc, kind, n in points]
    with gzip.open(tmp_path / "k6.json.gz", "wt") as fh:
        fh.write("\n".join(lines) + "\n")
    return k6eval.read_k6_out(str(tmp_path), "k6")


def test_the_load_drivers_answers_are_aggregated_by_outcome(tmp_path):
    o = _k6_stream(tmp_path, [("fresh", "first_load", 1)] * 6 + [("cold", "first_load", 1)] * 2
                   + [("stale", "route", 1), ("none", "route", 1)])
    d = serveoutcome.report(None, 1000.0, o)["load_driver"]
    assert d["status"] == "present" and d["all"]["counted"] == 9 and d["all"]["none"] == 1
    assert d["all"]["cold_share"] == 0.2222 and d["by_kind"]["first_load"]["cold"] == 2
    assert d["by_kind"]["route"]["stale"] == 1
    assert serveoutcome.report(None, 1000.0, None)["load_driver"]["status"] == "UNMEASURED"
    assert serveoutcome.report(None, 1000.0, {"points": {}})["load_driver"]["status"] == "UNMEASURED"


# ─── the counters: the in-run delta by outcome and cause ────────────────────────────────────────

SERVES = {"restactions": {"fresh": {"none": 5}, "stale": {"none": 0}, "cold": {"none": 1}, "refused": {"none": 0}},
          "widgets": {"fresh": {"none": 100}, "stale": {"none": 10}, "cold": {"none": 20}, "refused": {"none": 2}}}
COLD = {"restactions": {"no_cell": 1, "expired_ttl": 0}, "widgets": {"no_cell": 15, "expired_ttl": 3, "dry_run": 2}}


def _serves(widgets_fresh, widgets_cold, no_cell, ttl):
    s = json.loads(json.dumps(SERVES))
    c = json.loads(json.dumps(COLD))
    s["widgets"]["fresh"] = {"none": widgets_fresh, "warm": widgets_fresh // 10}        # class_warm cells sum
    s["widgets"]["cold"]["none"] = widgets_cold
    s["widgets"]["refused"]["none"] = widgets_cold // 10                # refused: not a counted serve
    c["widgets"]["no_cell"], c["widgets"]["expired_ttl"] = no_cell, ttl
    return s, c


def _mem(i, vals=None, **kw):
    m = _mem_sample(i, **kw)
    if vals is not None:
        m["extra"][load606.CUSTOMER_SERVES_KEY], m["extra"][load606.CUSTOMER_COLD_KEY] = vals
    return m


def test_the_counter_delta_by_outcome_and_cause_over_the_load_window():
    mem = [_mem(0, _serves(100, 20, 15, 3)),                         # before the load: not in its window
           dict(_mem(1, _serves(300, 30, 20, 5)), load_detected=True),
           _mem(2, _serves(900, 130, 70, 10))]
    r = load606.customer_serves_report(mem, [])
    w = r["serves"]["by_handler"]["widgets"]
    assert r["result"] == "INFO" and r["serves"]["restarts"] == 0
    assert (w["outcomes"]["fresh"], w["outcomes"]["cold"], w["outcomes"]["stale"]) == (660, 100, 0)
    assert w["cold_by_cause"]["no_cell"] == 50 and w["cold_by_cause"]["expired_ttl"] == 5
    assert w["counted"] == 760 and w["shares"]["cold"] == round(100 / 760, 6)
    assert any("widgets" in ln and "cold 100" in ln and "fresh 660" in ln for ln in r["lines"])
    assert any("cold by cause: expired_ttl 5, no_cell 50" in ln for ln in r["lines"])


def test_without_a_load_detected_sample_the_window_is_the_whole_capture_and_a_restart_counts_from_zero():
    s0, s1 = _mem(0, _serves(500, 50, 40, 5)), _mem(1, _serves(20, 4, 3, 1))
    s0["num_gc"], s1["num_gc"] = 40, 2
    r = load606.customer_serves_report([s0, s1], [])
    w = r["serves"]["by_handler"]["widgets"]
    assert r["serves"]["restarts"] == 1 and w["outcomes"]["fresh"] == 22 and w["outcomes"]["cold"] == 4
    assert any("1 restart(s)" in ln for ln in r["lines"])


def test_an_image_without_the_counters_reads_absent_never_zero():
    r = load606.customer_serves_report([_mem(0), _mem(1)], [])
    assert r["serves"]["status"] == "ABSENT" and "ABSENT" in r["lines"][0]
    assert load606.CUSTOMER_SERVES_KEY in load606.RUN8_VARS_PREFIXES or any(
        load606.CUSTOMER_SERVES_KEY.startswith(p) for p in load606.RUN8_VARS_PREFIXES)


def test_mem606_captures_both_counters_and_check_prefixes_enforces_it():
    assert load606.prefixes_missing(load606.RUN8_VARS_PREFIXES) == []
    cut = [p for p in load606.RUN8_VARS_PREFIXES if p != "snowplow_customer_serves"]
    assert load606.prefixes_missing(cut) == [load606.CUSTOMER_COLD_KEY, load606.CUSTOMER_SERVES_KEY]
    p = subprocess.run([sys.executable, "-m", "bench.load606", "check-prefixes", *cut], cwd=BENCH_DIR,
                       capture_output=True, text=True)
    assert p.returncode == 2 and load606.CUSTOMER_SERVES_KEY in p.stderr


def _delta_summary(mod):
    mem = [dict(_mem(1, _serves(300, 30, 20, 5)), load_detected=True), _mem(2, _serves(900, 130, 70, 10))]
    mem.insert(0, _mem(0, _serves(100, 20, 15, 3)))
    w = mod.customer_serves_report(mem, [])["serves"]["by_handler"]["widgets"]
    return (w["outcomes"]["fresh"], w["outcomes"]["cold"], w["cold_by_cause"]["no_cell"], w["counted"])


def test_mutating_the_counter_delta_changes_it(tmp_path):
    base = _delta_summary(load606)
    assert base == (660, 100, 50, 760)
    path = BENCH_DIR / "bench" / "load606.py"
    for i, (a, b) in enumerate((
            ('if anchor is None or m.get("kind") != "mem" or (m.get("t") or 0) >= anchor]',
             'if True]'),                                                            # the window starts at the capture
            ('out[f"cold/{h}/{cause}"] = _num(n)', 'out[f"cold/{h}/{cause}"] = 0'),  # the cause is not read
            ('out[f"serves/{h}/{oc}"] = (sum(x for x in', 'out[f"serves/{h}/{oc}"] = (max(x for x in'),
            ('counted = sum(h["outcomes"].get(o, 0) for o in ("fresh", "stale", "cold"))',
             'counted = sum(h["outcomes"].values())'),                              # refused counted as a serve
    )):
        src = path.read_text()
        assert src.count(a) == 1, a
        mod = _load_mutant_load606(tmp_path, f"mut_l6_{i}", src.replace(a, b))
        assert _delta_summary(mod) != base, (a, b)


def _load_mutant_load606(tmp_path, name, src):
    f = tmp_path / f"{name}.py"
    f.write_text(src)
    spec = importlib.util.spec_from_file_location(name, f)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_evaluate_reports_the_counters_and_the_serve_outcome_section(tmp_path):
    mem = _write_mem(tmp_path / "mem.jsonl", [dict(_mem(0, _serves(100, 20, 15, 3)), load_detected=True),
                                              _mem(1, _serves(400, 70, 45, 8))])
    rep = _cli(tmp_path, mems=[mem])
    w = rep["customer_serves_report_only"]["serves"]["by_handler"]["widgets"]
    assert w["outcomes"]["cold"] == 50 and w["cold_by_cause"]["no_cell"] == 30
    so = rep["serve_outcome_report_only"]
    assert so["result"] == "INFO" and so["over_bar_ms"] == load606.THRESHOLDS["max_nav_ms_for_zero_cold"]
    # this fixture's browser calls predate the field: said so, never read as zero cold
    assert so["browser"]["status"] == "UNMEASURED" and so["load_driver"]["status"] == "UNMEASURED"
    assert any(ln.startswith("INFO serve outcome (browser): UNMEASURED") for ln in so["lines"])


# --- the shared spa stub: a new spa.js export can never break a stub written before it ---

def test_a_stubbed_spa_reexports_every_name_navigate_imports_that_it_does_not_define():
    from tests import spa_stub
    names = spa_stub.navigate_imports()
    assert "serveOutcomeOf" in names and "walkTree" in names
    got = spa_stub.stubbed_spa("export function walkTree () {}\nexport function firstLoad () {}\n")
    tail = got.splitlines()[-1]
    assert tail.startswith("export {") and tail.endswith("} from './spa_real.mjs'")
    re_exported = {n.strip() for n in tail[len("export {"):tail.index("}")].split(",")}
    assert re_exported == set(names) - {"walkTree", "firstLoad"} and "serveOutcomeOf" in re_exported
    # a stub that defines everything is left alone
    full = "".join(f"export function {n} () {{}}\n" for n in names)
    assert spa_stub.stubbed_spa(full) == full
