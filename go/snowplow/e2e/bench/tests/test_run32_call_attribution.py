"""Run 32, load 4:814: a /call the page made ~1.23 s after the click, long after the load settled (a live update's
re-fetch), was booked as the load's own (`during=load`, the load's id), because browser.js drained every call since
the last drain right after recording the load, and callOps / callTiming never compared a call's start with the
instant the load was read. The load's recorded time (137.7 ms) was right; the checker's reading of the mislabelled
call (browser.warm_loads_final) was not.

The measure: loadOf returns the instant it was read (`read`, epoch ms on a call's clock) and `final.readMs`
(load_final's read_ms); a call that started after it is `during=between`, no load_id, no from_load_ms.
The checker: a load with read_ms judges a during=load call after it a validity failure; a load without it (run 32
and earlier) sets aside an own call that started after the load's recorded end, and reports how many.
Mutation tests: the comparison, changed, must fail the same assertions."""

from __future__ import annotations

import importlib.util
import json
import subprocess

import pytest

from bench import k6eval
from tests.test_k6_830 import NODE, needs_node
from tests.test_run606_real_sequence import BENCH_DIR

# ─── the measure (node) ─────────────────────────────────────────────────────────────────────────

_DRIVER = r"""
import * as pl from './pageload.mjs'
const sc = JSON.parse(process.argv[2])
const calls = sc.starts.map((s, i) => ({ resource: 'r', name: 'n' + i, namespace: '', ms: 10, status: 200, protocol: 'h2',
  start: s, fetch: 0, connectStart: 0, connectEnd: 0, requestStart: 1, responseStart: 2, responseEnd: 9 }))
const ops = pl.callOps(calls, { route: '/x', visit: 'warm', during: 'load' }, sc.t0, '4:814', sc.read)
process.stdout.write(JSON.stringify(ops.map(([, , tags, timing]) => ({ during: tags.during, timing: JSON.parse(timing) }))))
"""

T0, READ = 1_000_000.0, 1_000_400.0


def _ops(tmp_path, starts, read=READ, mutate=None):
    src = (BENCH_DIR / "k6" / "pageload.js").read_text()
    if mutate:
        a, b = mutate
        assert src.count(a) == 1, a
        src = src.replace(a, b)
    (tmp_path / "pageload.mjs").write_text(src)
    (tmp_path / "d.mjs").write_text(_DRIVER)
    p = subprocess.run([NODE, str(tmp_path / "d.mjs"), json.dumps({"starts": starts, "t0": T0, "read": read})],
                       capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def _verdicts(out):
    return [(o["during"], "load_id" in o["timing"], "from_load_ms" in o["timing"]) for o in out]


@needs_node
def test_a_call_after_the_read_is_between_and_one_before_it_is_the_loads(tmp_path):
    out = _ops(tmp_path, [T0 + 100, T0 + 400, T0 + 1230])
    assert _verdicts(out) == [("load", True, True), ("load", True, True),     # at the read instant: still the load's
                              ("between", False, False)]                       # run 32's call at +1230 ms
    assert out[0]["timing"]["from_load_ms"] == 100.0 and out[0]["timing"]["load_id"] == "4:814"


@needs_node
def test_without_a_read_instant_every_call_stays_as_the_caller_tagged_it(tmp_path):
    out = _ops(tmp_path, [T0 + 100, T0 + 1230], read=None)
    assert _verdicts(out) == [("load", True, True)] * 2


@needs_node
def test_mutating_the_start_vs_read_comparison_fails_the_attribution_test(tmp_path):
    """each mutant turns the assertions above RED: the comparison is what they test"""
    for mutant in (("c.start > readAt", "c.start < readAt"), ("c.start > readAt", "c.start >= readAt"),
                   ("c.start > readAt", "false")):
        out = _ops(tmp_path, [T0 + 100, T0 + 400, T0 + 1230], mutate=mutant)
        assert _verdicts(out) != [("load", True, True), ("load", True, True), ("between", False, False)], mutant


_LOADOF = r"""
import * as pl from './pageload.mjs'
Object.defineProperty(globalThis, 'performance', { value: { timeOrigin: 1000000, now: () => 5400 }, configurable: true })
const b = { navT0: 5000, saw: false, goneAt: 0, reqEnd: 5137.7, lastMut: 0, liveRefetches: 0, liveFrames: 0, liveFirst: 0 }
const r = pl.loadOf(b, '/x', [])
process.stdout.write(JSON.stringify({ r, fin: JSON.parse(pl.loadFinalOf(r)) }))
"""


@needs_node
def test_loadof_returns_the_instant_it_was_read_and_load_final_records_read_ms(tmp_path):
    (tmp_path / "pageload.mjs").write_text((BENCH_DIR / "k6" / "pageload.js").read_text())
    (tmp_path / "d.mjs").write_text(_LOADOF)
    p = subprocess.run([NODE, str(tmp_path / "d.mjs")], capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    got = json.loads(p.stdout)
    assert got["r"]["ms"] == pytest.approx(137.7) and got["r"]["t0"] == 1005000 and got["r"]["read"] == 1005400
    assert got["fin"]["read_ms"] == 400            # read minus click, on the clock of the load's time


def test_browser_js_hands_the_read_instant_to_both_drains_of_a_load():
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    assert src.count("first === null ? undefined : first.read") == 1 and src.count("r === null ? undefined : r.read") == 1
    assert "callOps(calls, tags, loadT0, loadId, readAt)" in src


# ─── the checker ────────────────────────────────────────────────────────────────────────────────

def _stream(ms, calls, read_ms=None, ended_by="request"):
    """One warm load of `ms`, its read_ms (None: a bench before the fix) and calls [(from_load_ms, response_end[, live])]."""
    lf = {"skeleton_ms": None, "request_ms": 1.0, "mutation_ms": None, "live_refetches": 0, "live_frames": 0}
    if read_ms is not None:
        lf["read_ms"] = read_ms
    tags = {"visit": "warm", "timeout": "no", "session": "s1", **({"ended_by": ended_by} if ended_by else {})}
    pts = {"browser_page_load_ms": [(ms, tags)], "browser_call_ms": []}
    md = {"browser_page_load_ms": [{"load_id": "4:814", "load_final": json.dumps(lf)}], "browser_call_ms": []}
    for c in calls:
        frm, end, *live = c
        pts["browser_call_ms"].append((end, {"during": "load", "visit": "warm", "session": "s1"}))
        md["browser_call_ms"].append({"call_timing": json.dumps(
            {"from_load_ms": frm, "response_end": end, "load_id": "4:814", **({"live": True} if live and live[0] else {})})})
    return {"points": pts, "metadata": md, "times": {}}


RUN32 = [(5.0, 120.0), (1230.0, 19.2)]       # an own call inside the load; run 32's pair after it (ended at ~1249 ms)


def test_a_during_load_call_after_the_read_is_a_validity_failure_when_the_load_carries_read_ms():
    c = k6eval.warm_final_check(_stream(137.7, RUN32, read_ms=400.0))
    assert c["result"] == "FAIL" and "a call attributed after the load was read" in c["why"], c
    assert c["value"]["attributed_after_read"] == 1 and c["value"]["set_aside_started_after_end"] == 0
    assert c["value"]["ended_before_last_request"] == 0           # the late call is not also read as the load's end


def test_a_load_whose_calls_all_started_before_the_read_passes_with_read_ms():
    c = k6eval.warm_final_check(_stream(400.0, [(5.0, 120.0), (399.0, 0.5)], read_ms=400.0))
    assert c["result"] == "PASS", c
    assert c["value"]["attributed_after_read"] == 0 and c["value"]["warm_loads_with_read_ms"] == 1


def test_without_read_ms_an_own_call_that_started_after_the_loads_end_is_set_aside_and_counted():
    c = k6eval.warm_final_check(_stream(137.7, RUN32))                # run 32's stored data: no read_ms
    assert c["result"] == "PASS", c
    assert c["value"]["set_aside_started_after_end"] == 1 and c["value"]["warm_loads_with_read_ms"] == 0
    assert c["value"]["attributed_after_read"] == 0


def test_without_read_ms_a_call_that_started_inside_the_load_and_ended_after_it_still_fails():
    """the rule sets aside only a call that STARTED after the end; an own request answered after the recorded end is
    the defect this check was written for (run 31)"""
    c = k6eval.warm_final_check(_stream(137.7, [(5.0, 300.0)]))
    assert c["result"] == "FAIL" and c["value"]["ended_before_last_request"] == 1
    assert c["value"]["set_aside_started_after_end"] == 0


def test_a_live_refetch_is_neither_set_aside_nor_attributed_after_the_read():
    c = k6eval.warm_final_check(_stream(137.7, [(5.0, 120.0), (1230.0, 19.2, True)], read_ms=400.0))
    assert c["result"] == "PASS" and c["value"]["attributed_after_read"] == 0
    c = k6eval.warm_final_check(_stream(137.7, [(5.0, 120.0), (1230.0, 19.2, True)]))
    assert c["result"] == "PASS" and c["value"]["set_aside_started_after_end"] == 0


def _merge(a, b):
    """two streams as one (load ids differ: b's is renamed 4:900)"""
    out = {"points": {}, "metadata": {}, "times": {}}
    for k in ("points", "metadata"):
        for m in set(a[k]) | set(b[k]):
            out[k][m] = list(a[k].get(m, [])) + list(b[k].get(m, []))
    for i, md in enumerate(b["metadata"]["browser_page_load_ms"]):
        md["load_id"] = "4:900"
    for md in b["metadata"]["browser_call_ms"]:
        m = json.loads(md["call_timing"]); m["load_id"] = "4:900"; md["call_timing"] = json.dumps(m)
    return out


def _zero_ms_mixed(ended_by="start"):
    """the reviewer's stream: load A recorded at 0 ms (no end seen) with an own call answered at 305 ms, and a
    normal load B"""
    return _merge(_stream(0.0, [(5.0, 300.0)], ended_by=ended_by), _stream(400.0, [(5.0, 300.0)]))


def test_a_load_whose_end_was_never_seen_keeps_its_own_calls_judged():
    """ended_by=start: ms ~0 says nothing about when a call began, so the call answered at 305 ms is judged as before
    the fix: the load ended before it (FAIL), and nothing is set aside"""
    c = k6eval.warm_final_check(_zero_ms_mixed())
    assert c["result"] == "FAIL" and c["value"]["ended_before_last_request"] == 1, c
    assert c["value"]["set_aside_started_after_end"] == 0
    c = k6eval.warm_final_check(_zero_ms_mixed(ended_by=None))          # no ended_by: no measured end either
    assert c["result"] == "FAIL" and c["value"]["set_aside_started_after_end"] == 0


def test_a_measured_end_still_sets_aside_a_call_that_started_after_it():
    for e in ("skeleton", "request", "mutation"):
        c = k6eval.warm_final_check(_stream(137.7, RUN32, ended_by=e))
        assert c["result"] == "PASS" and c["value"]["set_aside_started_after_end"] == 1, e


def _mutant(tmp_path, a, b):
    src = (BENCH_DIR / "bench" / "k6eval.py").read_text()
    assert src.count(a) == 1, a
    p = tmp_path / "k6eval_mut.py"
    p.write_text(src.replace(a, b))
    spec = importlib.util.spec_from_file_location("k6eval_mut", p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_mutating_the_checkers_comparisons_fails_the_tests_above(tmp_path):
    """read rule: `a > read[lid]` (a call at the read instant is the load's); no-read rule: `a > warm[lid]`"""
    cases = [(_stream(137.7, RUN32, read_ms=400.0), "FAIL"), (_stream(400.0, [(5.0, 120.0)], read_ms=400.0), "PASS"), (_stream(400.0, [(400.0, 0.5)], read_ms=400.0), "PASS"),   # a call AT the read instant is the load's
             (_stream(137.7, [(137.7, 5.0)]), "FAIL"),            # a call AT the end is not after it
            
             (_stream(137.7, RUN32), "PASS"), (_stream(137.7, [(5.0, 300.0)]), "FAIL"),
             (_zero_ms_mixed(), "FAIL")]
    for a, b in (("if a > read[lid]:", "if a < read[lid]:"), ("if a > read[lid]:", "if a >= read[lid]:"),
                 ("elif lid in measured and a > warm[lid]:", "elif lid in measured and a < warm[lid]:"),
                 ("elif lid in measured and a > warm[lid]:", "elif lid in measured and a >= warm[lid]:"),
                 ("elif lid in measured and a > warm[lid]:", "elif False:"),
                 ("elif lid in measured and a > warm[lid]:", "elif a > warm[lid]:"), ("if lid in read:", "if False:")):
        m = _mutant(tmp_path, a, b)
        got = [m.warm_final_check(o)["result"] for o, _ in cases]
        assert got != [w for _, w in cases], (a, b)
