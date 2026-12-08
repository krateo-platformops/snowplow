"""#1775 (run35e rerun): one warm load per arm reported a time before its own last request answered.

Arm B load 5:547: 89.9 ms, its 4th /call (selects) began at 1182.1 ms and answered at 1244.3 ms; load_final read_ms 1190.1.
Arm C load 2:898: 1173.9 ms, its 4th /call (listies) began at 1168.1 ms, answered at 1177.7 ms; read_ms 1177.0 (request_ms 90.9).
Cause: browser.js settled() judged the page settled in one page round trip (settledNow) and read the load in a second
(loadOf), some ms later. A /call the page began in between was never pending at the settle, yet began before `read`,
so callOps kept it during=load, and in C its DOM change moved loadOf's end. The fix reads the load in the SAME page turn
that judged it settled (pageload.settleReadSource), so `read` is the settle instant.
The fixtures are the real rows (offsets as stored). Mutant: the settle expression without the read."""

from __future__ import annotations

import json
import subprocess

from bench import k6eval
from tests.test_k6_830 import NODE, needs_node
from tests.test_run606_real_sequence import BENCH_DIR

# real rows (browser.json.gz of the run35e rerun): the own calls of the two loads, (from_load_ms, response_end)
B_CALLS = [(54.6, 13.8), (56.2, 12.4), (57.6, 30.6), (1182.1, 62.2)]
C_CALLS = [(44.6, 14.7), (46.8, 33.3), (45.9, 35.9), (1168.1, 9.6)]
B = {"old_ms": 89.9, "old_mut": 84.2, "ms": 89.9, "request_ms": 89.9, "mutation_ms": 84.2, "ended_by": "request", "old_read": 1190.1, "calls": B_CALLS,
     "settle_at": 1100.0}
C = {"old_ms": 1173.9, "old_mut": 1173.9, "ms": 90.9,   # stored: 1173.9 (the late call moved the end)
      "request_ms": 90.9, "mutation_ms": 84.2, "ended_by": "request", "old_read": 1177.0, "calls": C_CALLS,
     "settle_at": 1100.0}

_DRIVER = r"""
import * as pl from './pageload.mjs'
import vm from 'node:vm'
const sc = JSON.parse(process.argv[2])
let now = 0
const win = { __bench: { navT0: 5000, saw: false, goneAt: 0, reqEnd: 5000 + sc.request_ms, lastMut: 5000 + sc.mutation_ms,
  count: 0, open: [], liveRefetches: 0, liveFrames: 0, liveFirst: 0, hops: [], marks: [], marksRejected: 0, marksObserved: false,
  markFrom: 5000 }, location: { pathname: '/search' }, performance: { timeOrigin: 1000000, now: () => now } }
const doc = { querySelectorAll: () => { if (sc.throws) throw new Error('boom in the page'); return [] } }
const ctx = vm.createContext({ window: win, document: doc, performance: win.performance, Array })
const expr = pl.settleReadSource(JSON.stringify({ path: '/search', quiet: pl.QUIET_MS }))
const polls = []
for (const t of sc.polls) { now = 5000 + t; polls.push(vm.runInContext(expr, ctx)) }
const r = win.__benchLoad
// what the OLD second read would have said: the load read again after a late DOM change (the run35e arm C shape)
let lateMs = null
if (sc.late_mutation_ms !== undefined && r) {
  win.__bench.lastMut = 5000 + sc.late_mutation_ms
  now = 5000 + sc.late_read_at
  Object.defineProperty(globalThis, 'performance', { value: win.performance, configurable: true })
  lateMs = pl.loadOf(win.__bench, '/search', []).ms
}
const calls = sc.calls.map(([f, e], i) => ({ resource: 'r', name: 'n' + i, namespace: '', ms: e, status: 200, protocol: 'h2',
  start: 1000000 + 5000 + f, fetch: 0, connectStart: 0, connectEnd: 0, requestStart: 1, responseStart: 2, responseEnd: e }))
const ops = r ? pl.callOps(calls, { route: '/search', visit: 'warm', during: 'load' }, r.t0, '5:547', r.read) : []
process.stdout.write(JSON.stringify({ polls, error: win.__benchLoadError, late_ms: lateMs, read_ms: r ? r.final.readMs : null, ms: r ? r.ms : null,
  ops: ops.map(([, v, tags, timing]) => ({ v, during: tags.during, timing: JSON.parse(timing) })) }))
"""


def _drive(tmp_path, case, polls, mutate=None):
    src = (BENCH_DIR / "k6" / "pageload.js").read_text()
    if mutate:
        a, b = mutate
        assert src.count(a) == 1, a
        src = src.replace(a, b)
    (tmp_path / "pageload.mjs").write_text(src)
    (tmp_path / "d.mjs").write_text(_DRIVER)
    sc = dict(case, polls=polls)
    p = subprocess.run([NODE, str(tmp_path / "d.mjs"), json.dumps(sc)], capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def _stream(case, calls, read_ms, ms=None):
    """the stream the evaluator reads: the load and the calls given as [(from_load_ms, response_end)]"""
    lf = {"skeleton_ms": None, "request_ms": case["request_ms"], "mutation_ms": case["mutation_ms"], "live_refetches": 0,
          "live_frames": 1, "read_ms": read_ms}
    tags = {"visit": "warm", "timeout": "no", "session": "s1", "ended_by": case["ended_by"]}
    pts = {"browser_page_load_ms": [(case["ms"] if ms is None else ms, tags)], "browser_call_ms": []}
    md = {"browser_page_load_ms": [{"load_id": "5:547", "load_final": json.dumps(lf)}], "browser_call_ms": []}
    for f, e in calls:
        pts["browser_call_ms"].append((e, {"during": "load", "visit": "warm", "session": "s1"}))
        md["browser_call_ms"].append({"call_timing": json.dumps({"from_load_ms": f, "response_end": e, "load_id": "5:547"})})
    return {"points": pts, "metadata": md, "times": {}}


def test_the_old_two_trip_read_booked_the_late_call_as_the_loads_and_failed_the_check():
    """the stored rows as run35e wrote them: read_ms is AFTER the late call's start, so the call stays during=load
    (and the evaluator, which cannot tell it from an own request the page did not track, rightly fails the load)"""
    for case in (B, C):
        late = case["calls"][-1]
        assert late[0] < case["old_read"]                                        # began before the old read
        c = k6eval.warm_final_check(_stream(dict(case, mutation_ms=case["old_mut"]), case["calls"], case["old_read"], ms=case["old_ms"]))
        assert c["result"] == "FAIL" and c["value"]["ended_before_last_request"] == 1, c


@needs_node
def test_the_load_is_read_at_the_settle_instant_and_the_late_call_is_between(tmp_path):
    for case in (B, C):
        # a poll before the quiet window has passed, then the first poll after it (the settle)
        out = _drive(tmp_path, case, [500.0, case["settle_at"]])
        assert out["polls"] == [False, True], out
        assert out["read_ms"] == case["settle_at"] and abs(out["ms"] - case["request_ms"]) < 1e-6    # the end the settle judged
        during = [o["during"] for o in out["ops"]]
        assert during == ["load", "load", "load", "between"], (case, during)               # the late call is not the load's
        late = out["ops"][-1]["timing"]
        assert "load_id" not in late and "from_load_ms" not in late
        kept = [(o["timing"]["from_load_ms"], o["timing"]["response_end"]) for o in out["ops"] if o["during"] == "load"]
        c = k6eval.warm_final_check(_stream(case, kept, out["read_ms"]))
        assert c["result"] == "PASS", c
        assert c["value"]["ended_before_last_request"] == 0 and c["value"]["attributed_after_read"] == 0


@needs_node
def test_a_call_that_began_before_the_settle_is_still_the_loads_and_still_caught(tmp_path):
    """the check stays armed: an own request that began before the settle and answered after the load's end FAILs"""
    case = dict(B, calls=B_CALLS[:3] + [(900.0, 400.0)])
    out = _drive(tmp_path, case, [500.0, 1100.0])
    assert [o["during"] for o in out["ops"]][-1] == "load"
    kept = [(o["timing"]["from_load_ms"], o["timing"]["response_end"]) for o in out["ops"] if o["during"] == "load"]
    c = k6eval.warm_final_check(_stream(case, kept, out["read_ms"]))
    assert c["result"] == "FAIL" and c["value"]["ended_before_last_request"] == 1, c


@needs_node
def test_mutant_the_settle_without_the_read_in_the_same_turn_fails(tmp_path):
    """the expression that only judges the settle leaves no load read at the settle instant: red"""
    a = "window.__benchLoad = (${loadOf.toString()})"
    m = "window.__benchLoadX = (${loadOf.toString()})"
    out = _drive(tmp_path, B, [500.0, 1100.0], mutate=(a, m))
    assert out["read_ms"] is None and out["ops"] == [] and out["error"]       # no read at the settle instant: the settle test fails


def test_browser_js_settles_and_reads_in_one_page_turn():
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    assert src.count("settleReadSource(arg)") == 1
    assert "settledNow.toString()" not in src and "loadOf.toString()" not in src


# ─── #1775: provenance of a request that begins after the load settled (booleans and offsets, never a key or a name) ───

from tests.test_warm_final_page import _frame, _stream_open, run_full  # noqa: E402


def _provenance_steps():
    """A warm load (the key K armed by an answer at 3100), one frame for ANOTHER key at +300, the /refreshes stream
    reopened at +500, then a late /call (no key) at +1180 that no frame triggered."""
    return [*_stream_open(), {"op": "fetch", "at": 3000, "url": "/call?prev"},
            {"op": "answer", "at": 3100, "url": "/call?prev", "key": "K"},
            {"op": "click", "at": 5000}, {"op": "fetch", "at": 5010, "url": "/call?a"},
            {"op": "answer", "at": 5090, "url": "/call?a", "key": "K"},
            _frame("OTHER", 5300), *_stream_open(url="http://10.0.0.9/content/refreshes?again", at=5500),
            {"op": "fetch", "at": 6180, "url": "/call?late"}, {"op": "answer", "at": 6240, "url": "/call?late"},
            {"op": "entry", "at": 6245, "e": {"name": "http://10.0.0.9/call?a", "startTime": 5011, "responseEnd": 5090}},
            {"op": "entry", "at": 6246, "e": {"name": "http://10.0.0.9/call?late", "startTime": 6181, "responseEnd": 6240}}]


@needs_node
def test_a_load_records_when_frames_and_stream_reopens_reached_it_as_offsets_only(tmp_path):
    o, _ = run_full(tmp_path, _provenance_steps(), 6250)
    fin = o["load"]["final"]
    assert fin["liveFrameMs"] == [300] and fin["streamOpenMs"] == [501]     # from the click; the open at 4000 is before it
    assert fin["liveFrames"] == 1 and fin["liveRefetches"] == 0


@needs_node
def test_a_call_records_whether_its_answer_carried_a_key_and_whether_that_key_was_armed(tmp_path):
    o, _ = run_full(tmp_path, _provenance_steps(), 6250)
    own, late = o["calls"][0], o["calls"][1]
    assert (own["keyed"], own["armed"], own["live"]) == (True, True, False)      # keyed, K armed at 3100, no frame for K
    assert (late["keyed"], late["armed"], late["live"]) == (False, False, False)   # no key: not cache-keyed


@needs_node
def test_the_provenance_rides_load_final_and_call_timing_and_carries_no_key_or_name(tmp_path):
    (tmp_path / "pageload.mjs").write_text((BENCH_DIR / "k6" / "pageload.js").read_text())
    (tmp_path / "d.mjs").write_text("""
import * as pl from './pageload.mjs'
const fin = pl.loadFinalOf({ final: { skeletonMs: null, requestMs: 90, mutationMs: 84, liveRefetches: 0, liveFrames: 1,
  liveFirst: 0, readMs: 1100, liveFrameMs: [300], streamOpenMs: [500] } })
const t = pl.callTiming({ fetch: 0, connectStart: 0, connectEnd: 0, requestStart: 1, responseStart: 2, responseEnd: 3,
  serve_outcome: 'fresh', start: 10, keyed: true, armed: false }, 0, '1:1', 1000)
process.stdout.write(JSON.stringify({ fin: JSON.parse(fin), t: JSON.parse(t) }))
""")
    p = subprocess.run([NODE, str(tmp_path / "d.mjs")], capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    got = json.loads(p.stdout)
    assert got["fin"]["live_frame_ms"] == [300] and got["fin"]["stream_open_ms"] == [500]
    assert got["t"]["keyed"] is True and got["t"]["armed"] is False


# ─── review of #1778: a throw is loud, C's end is shown not to move, the stream opens are per load ───

@needs_node
def test_a_throw_while_reading_the_load_is_an_instrument_error_not_a_settle_timeout(tmp_path):
    """loadOf/navOf throwing inside the settle expression: the page still reads as settled, the load is null and the
    error is on the page, so browser.js can fail loudly; it is not left to waitForFunction to time out as "did not settle"."""
    out = _drive(tmp_path, dict(B, throws=True), [500.0, 1100.0])
    assert out["polls"] == [False, True] and out["read_ms"] is None
    assert "boom in the page" in out["error"]
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    i = src.index("const [load, error] = await page.evaluate")
    assert "throw new Error(`the load's read failed in the page" in src[i:i + 600]
    j = src.index("try {\n    // #1775")
    assert "page did not settle" in src[j:i] and "read failed" not in src[j:i]      # the settle's catch is the settle's only


@needs_node
def test_a_late_dom_change_and_call_after_the_settle_do_not_move_the_loads_end(tmp_path):
    """Arm C's shape. The settle fires at the first 50 ms poll at or after end + QUIET_MS = 90.9 + 1000. The run35e rows do
    not store that instant (read_ms 1177.0 is the OLD, later read), so both ends of the assumption are driven: the earliest
    (1090.9) and the latest (1140.9, one poll later). Then the late call's DOM change lands at 1173.9: the load read at
    the settle is 90.9 ms and the late call is between; read again afterwards (the old second read) it would say 1173.9."""
    for settle in (1090.9, 1140.9):
        case = dict(C, late_mutation_ms=1173.9, late_read_at=1177.0)
        out = _drive(tmp_path, case, [500.0, settle])
        assert out["polls"] == [False, True]
        assert abs(out["ms"] - 90.9) < 1e-6 and abs(out["read_ms"] - settle) < 1e-6, (settle, out)
        assert abs(out["late_ms"] - 1173.9) < 1e-6                                   # the defect the old read had
        assert [o["during"] for o in out["ops"]] == ["load", "load", "load", "between"]


@needs_node
def test_the_stream_opens_are_per_load_so_a_late_load_in_a_long_session_still_gets_its_opens(tmp_path):
    """70 /refreshes opens in earlier loads fill the old per-document cap of 64; the next load's open must still be recorded"""
    many = [s for i in range(70) for s in _stream_open(at=100 + i * 2)]
    steps = [*many, {"op": "click", "at": 5000}, *_stream_open(url="http://10.0.0.9/content/refreshes", at=5400)]
    o, _ = run_full(tmp_path, steps, 6500)
    assert o["load"]["final"]["streamOpenMs"] == [401]            # the one open after the click, not the 70 before it


# ─── review decision: a null load with no error is that load's `load_read_failed`; a thrown error aborts ───────────────

_SETTLED = r"""
import { readFileSync } from 'node:fs'
import * as pl from './pageload.mjs'
const src = readFileSync('./browser.src', 'utf8')
const i = src.indexOf('async function settled')
const body = src.slice(i, src.indexOf('\n}\n', i) + 3)
const CFG = { pageTimeoutMs: 60000, quietMs: 1000 }
const sc = JSON.parse(process.argv[2])
const make = new Function('CFG', 'settleReadSource', 'watchCause', 'QUIET_MS', 'console', body + '; return settled')
const settled = make(CFG, pl.settleReadSource, pl.watchCause, pl.QUIET_MS, { warn () {} })
const out = []
for (const reads of sc.reads) {
  const page = { waitForFunction: async () => true, evaluate: async () => [reads.load, reads.error] }
  try {
    const r = await settled(page, '/search', Date.now() + 1000, [])
    out.push({ ok: true, load: r.load, cause: r.cause, readFailed: !!r.readFailed,
               ops: r.readFailed ? pl.readFailedOps({ session: 's1', route: '/search', visit: 'warm' }, 1796648617879)
                                 : pl.recordOps(r.load, { session: 's1', route: '/search', visit: 'warm' }, 60000, 1796648617879) })
  } catch (e) { out.push({ ok: false, error: String(e.message) }) }
}
process.stdout.write(JSON.stringify(out))
"""

_GOOD_LOAD = {"ms": 90.9, "saw": False, "ended": "request", "path": "/search", "states": {}, "t0": 1796648617879,
              "final": {"liveRefetches": 0, "liveFrames": 0, "liveFirst": 0, "readMs": 1100}}


def _settled(tmp_path, reads, mutate=None):
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    if mutate:
        a, b = mutate
        assert src.count(a) == 1, a
        src = src.replace(a, b)
    (tmp_path / "browser.src").write_text(src)
    (tmp_path / "pageload.mjs").write_text((BENCH_DIR / "k6" / "pageload.js").read_text())
    (tmp_path / "d.mjs").write_text(_SETTLED)
    p = subprocess.run([NODE, str(tmp_path / "d.mjs"), json.dumps({"reads": reads})],
                       capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)


def _stream_of(outs):
    """what k6 would have recorded for each outcome, as the evaluator reads it"""
    pts = {"browser_page_load_ms": [], "browser_load_read_failed": [], "browser_page_loads": []}
    md = {"browser_page_load_ms": [], "browser_load_read_failed": [], "browser_page_loads": []}
    for n, o in enumerate(outs):
        for name, v, tags in o["ops"]:
            if name in pts:
                pts[name].append((v, tags))
                md[name].append({"load_id": f"5:{n}"})
    return {"points": pts, "metadata": md, "times": {}}


@needs_node
def test_a_null_load_with_no_error_is_that_loads_read_failure_and_the_session_continues(tmp_path):
    outs = _settled(tmp_path, [{"load": None, "error": None}, {"load": _GOOD_LOAD, "error": None}])
    assert outs[0]["ok"] and outs[0]["load"] is None and outs[0]["cause"] == "load_read_failed" and outs[0]["readFailed"]
    names = [o[0] for o in outs[0]["ops"]]
    assert names == ["browser_load_read_failed", "browser_page_loads"]            # in the count, no time, not a timeout
    assert outs[0]["ops"][0][2]["cause"] == "load_read_failed" and outs[0]["ops"][1][2]["load_read_failed"] == "yes"
    assert outs[1]["ok"] and outs[1]["load"]["ms"] == 90.9                         # the next load is recorded
    c = k6eval.load_read_check(_stream_of(outs))
    assert c["result"] == "FAIL" and c["value"]["load_read_failed"] == 1 and "5:0" in c["why"], c
    assert k6eval.load_read_check(_stream_of(outs[1:]))["result"] == "PASS"


@needs_node
def test_a_thrown_error_in_the_read_still_aborts(tmp_path):
    outs = _settled(tmp_path, [{"load": None, "error": "boom in the page"}])
    assert outs[0]["ok"] is False and "the load's read failed in the page" in outs[0]["error"]
    assert "boom in the page" in outs[0]["error"]


@needs_node
def test_mutant_aborting_on_a_null_load_is_caught_by_the_read_failure_test(tmp_path):
    a = "return { load: null, bound, ms, cause: 'load_read_failed', readFailed: true }"
    outs = _settled(tmp_path, [{"load": None, "error": None}, {"load": _GOOD_LOAD, "error": None}],
                    mutate=(a, "throw new Error('abort on a null load')"))
    assert outs[0]["ok"] is False                       # the session would have stopped: the test above fails on it


def test_the_read_failure_check_is_one_of_the_browser_checks_and_passes_on_a_healthy_stream(tmp_path):
    from tests.test_k6_830 import _browser_points, _browser_summary, _write_out
    _write_out(tmp_path, "browser", _browser_points(), _browser_summary(63), 0)
    got = [c for c in k6eval.browser_checks(k6eval.read_k6_out(str(tmp_path), "browser"), 5) if c["check"] == "browser.loads_read"]
    assert len(got) == 1 and got[0]["result"] == "PASS" and got[0]["value"] == {"load_read_failed": 0}


# ─── CI bench step 12 (Docker k6/Chrome): what the page is asked to evaluate must be complete JS k6 can run ──────────────

def _parses(tmp_path, source):
    (tmp_path / "e.mjs").write_text("import vm from 'node:vm'\ntry { new vm.Script(process.argv[2]); process.stdout.write('ok') }"
                                    " catch (e) { process.stdout.write(String(e.message)) }\n")
    p = subprocess.run([NODE, str(tmp_path / "e.mjs"), source], capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    return p.stdout


@needs_node
def test_the_settle_and_read_expression_is_one_complete_javascript_expression(tmp_path):
    """the exact string browser.js hands to waitForFunction, parsed whole; a truncated copy is caught"""
    (tmp_path / "pageload.mjs").write_text((BENCH_DIR / "k6" / "pageload.js").read_text())
    (tmp_path / "d.mjs").write_text("import * as pl from './pageload.mjs'\n"
                                    "process.stdout.write(pl.settleReadSource(JSON.stringify({ path: '/search', quiet: 1000 })))\n")
    p = subprocess.run([NODE, str(tmp_path / "d.mjs")], capture_output=True, text=True, timeout=60, cwd=tmp_path)
    assert p.returncode == 0, p.stderr
    expr = p.stdout
    assert _parses(tmp_path, expr) == "ok"
    assert _parses(tmp_path, expr[:-12]) != "ok"                 # the mutant: cut short, as the page reported ("Unexpected end of input")
    assert _parses(tmp_path, expr[:-1]) != "ok"


def test_no_page_evaluate_in_browser_js_returns_a_parenthesised_object_literal():
    """k6's browser answers "SyntaxError: Unexpected end of input" to `page.evaluate(() => ({ ... }))` (found by CI bench step 12,
    reproduced in the pinned k6 browser image); return an array or a value instead"""
    import re
    src = (BENCH_DIR / "k6" / "browser.js").read_text()
    assert not re.search(r"(evaluate|waitForFunction)\(\s*(\([^)]*\)|\w+)\s*=>\s*\(\s*\{", src)
    assert re.search(r"(evaluate|waitForFunction)\(\s*(\([^)]*\)|\w+)\s*=>\s*\(\s*\{", "page.evaluate(() => ({ a: 1 }))")   # the guard sees it
