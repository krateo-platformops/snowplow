"""The paired customer-latency gate (#606, #865; Diego 2026-10-23): two runs
of the same bench on the same schedule, in parallel on two temporary
clusters — A (the baseline image) and B (the candidate) — and k6's customer
calls (every request k6 sends is a portal /call of the SPA's widget tree,
k6/navigate.js fetcher) compared per phase, B against A.

Each run's verdict.json carries report["customer_latency"] (report(): per
phase n, p95/p99 of http_req_duration, req/s and the half-sample spread of
each; the schedule; refresher completions/s, snowplow CPU and route clicks
against the open schedule per phase). `python3 -m bench.custlat pair` reads
the two verdicts and writes the paired verdict (pair()).

Phases are load606.run_phases' (by each call's completion time, the k6
point's time): storm, burst, churn:<label> per fresh606 step, and steady
(k6 still running, no churn). With run606's K6_SPAN=churn the customers stay
on through every churn step; pair() makes a pair whose k6 stopped before the
last step ended INVALID.

Judged cells (Diego 2026-10-23, option A): 3 coarse phases x p95 / p99 /
req/s = 9 cells — storm, churn (EVERY churn step pooled, while the customers
are on) and steady. burst is shown, never judged (one ~15 s stall sets its
tail: run 14's 99 % of >p95 burst calls fell in 150-165 s); each churn step
on its own is shown, never judged. Shown cells print their ratio against
the bar the same method gives them.

Per cell, B / A against a tolerance:
  within   A's own sampling spread: paired half-samples of BLOCK_S blocks —
           adjacent blocks (2k, 2k+1) go one to each half, so both halves
           keep the phase's time profile (a storm is a ramp, not a
           stationary series); sd(log full) = sd(log(A1 / A2)) / 2. A's sd
           stands for both runs of the ratio: exp(z * sqrt(2) * sd). B's own
           sd is never used (a noisier candidate would loosen its own bar).
  replica  the observed ratio between two earlier runs of (nearly) the same
           code, for the phases they share with this schedule (a committed
           file, `custlat replica`): the run-level spread sampling cannot see.
  tolerance = max(within, replica); z = the one-sided normal quantile at
  FAMILY_ALPHA / cells, so the whole gate false-FAILs unchanged code at most
  FAMILY_ALPHA of the time under the within-run model.
Latency PASSes when B / A <= tolerance; req/s (k6 is closed-loop: a click
THINK_S after the page completed, so a slower snowplow shows as fewer req/s
on the same schedule) when B / A >= 1 / tolerance.

A judged cell the replica has no ratio for (#1053: steady — runs 12/13 had
no steady phase) has no between-run term. Its PASS bar is the within-run
one (any between-run term would only widen it, so PASSing inside it needs
none), and it has NO FAIL bar: past the PASS bar it is INCONCLUSIVE, with
that reason, until a replica for the cell exists (an A/A pair: `custlat
replica` of two runs of one image on this schedule). A's within-run spread
cannot stand in for the between-run term, at any block length: a cluster's
constant offset (its node CPU platform, its control plane) adds nothing to
the spread inside a run, so that spread is a lower bound on the between-run
one, never an estimate of it. The data is consistent with that, no more
(#1053): run 19's steady p95 B/A, 1.060, is past its A's bar at every block
length (10, 60, 300 or 600 s: at most 1.043), but that pair compares two
images, so it cannot tell code from a cluster offset; run 17's 0.937 (1.068
the other way) is inside its own A's bar at 3 of those 4 block lengths. The
rule rests on the offset argument, not on these numbers. B's own spread (or
B / A per segment) is the instrument under test: a noisier candidate would
loosen its own bar.

The in-run replica (run 24, Diego 2026-11-09): a launch may run an A/A pair
(one image on two clusters, run606_pair.sh REPLICA_PAIR) beside the pairs it
calibrates. Its replica is `custlat replica --in-run` (replica_in_run): the
same replica_ratios over the same report_from_dir as the committed file,
measured on this launch's schedule, so every phase has its between-run term,
steady included. It replaces the committed file for every other pair of the
launch (never merged with it); the verdict says which source it used
(replica_source). An A/A pair whose arms are not proven to be one image, or
whose own measurement is void, holds no phase: the cells fall back to the
no-replica rule above, said in a NOTE.

Restarts and Ready time (run 15: both arms OOMKilled twice; team lead
2026-10-24):
  - any snowplow restart (or pod replacement) in B, the candidate, FAILs the
    pair outright, whatever else the pair is (never INVALID, never hidden);
    so does any stretch B was not Ready WITHOUT restarting (coordinator
    2026-10-24: its users saw errors; cutting its windows would hide that) —
    reported with its seconds and its signal (readyz codes, prewarm);
  - a restart of A, the baseline, is recorded and reported; it does not void
    the pair. Only a restart the readiness samples cannot place in time does
    (its recovery could not be excluded);
  - every cell is computed only over the time BOTH arms' snowplow was Ready.
    Each run's readiness (readiness(): mem606's 15 s /readyz samples, the
    prewarm-complete signal, counter resets, the pod records) gives the
    stretches it was not: from the last Ready sample before a restart to the
    first Ready sample with its cold start complete. Each stretch is removed
    from its own run AND, mapped by phase-relative time (the arms start
    minutes apart and their churn steps last differently), from the other;
  - a cell whose jointly-Ready sample is too short to decide is
    INCONCLUSIVE (_cell): the PASS bar is the full-length bar — A's kept sd
    scaled by sqrt(kept / full), capped at A's whole-phase sd — with the
    kept sample's extra spread charged against the whole tolerance, replica
    included; the FAIL bar is the kept sample's own. Between them:
    INCONCLUSIVE. With less data PASS never gets easier; with nothing
    excluded the two bars are the one bar of before;
  - where B's sampler saw nothing with no restart signal — a gap over twice
    its interval between two Ready samples, or no reply to readyz (readyz 0)
    — k6 is the witness. Every request in flight during the stretch counts
    (start = completion - its duration), and a request is not served if it
    failed or waited past the readiness probe's own HTTP timeout (the run's
    mem_start http_timeout_s, else load606.HTTP_TIMEOUT_S: the no-reply test
    that gave readyz 0). Not served over k6's 1 % bar FAILs B (not Ready);
    served within it keeps the stretch as jointly-Ready time (its calls
    judged, its errors counted). Not one request in flight: no readyz reply
    -> FAIL (both witnesses say B was not serving); a gap -> void. B's
    sampler missing at either end of k6's span voids. A's such
    stretches stay excluded from both runs. (The 2x threshold now only
    decides what k6 must witness for B and what is cut for A; a sampler-own
    stall measure would need mem606 to time each request: not done);
  - the kept sample's FAIL bar is sized with a t quantile on its block
    pairs - 1 instead of z: its sd is itself estimated from few pairs;
  - beside the cells, B's calls and errors inside each window cut for A
    ("B inside A's outage", shown only);
  - every cell says how many seconds each arm lost and why;
  - A's minutes before a crash are Ready, so they count. Each cell also
    shows (never judges) an A-healthy sensitivity: the same cell with every
    phase A restarted in dropped whole from both runs; when B passes a judged
    cell A restarted inside, a NOTE says so;
  - k6's error rate (> 1 % voids) is counted only inside the jointly-Ready
    time, and only B's voids; A's whole-run rate is reported beside it.
    Every other reason a run's own verdict is INVALID still voids the pair;
  - GKE's control-plane operations are judged PER GATE PHASE (#1710, bench/clusterops.py THE RULE): a gate cell
    (storm, churn, steady) is an INVALID cell when either arm had an operation of its cluster overlapping that
    phase, the operation's window being [start, end + the control-plane settle margin `settle` uses]; the cells
    left are judged as ever (the multiple-comparison family keeps its full size) and the pair's verdict comes
    from them, the INVALID cells listed. PASS needs EVERY gate phase valid in both arms: with a phase INVALID
    and the rest PASSing the verdict is PARTIAL (closed value; exit 6: 5 is the launcher's "evidence not safe"), `cluster_operations_gate.phase_results`
    saying VALID/INVALID and the result per phase; a FAIL or INCONCLUSIVE cell still decides as ever. No judged cell left, or an arm whose effect cannot be bounded (its
    operations unread, one not ended at the read, every one of ITS gate phases overlapped), is an INVALID pair.
    STEADY is the exception (#1774): each arm drops the 10-s latency blocks overlapping its OWN operation windows
    (widened by the same settle margin) and steady is judged on the blocks left, the same statistics and bars;
    INVALID only when an arm's clean remainder is too short for the bar. Every dropped window (operation id,
    start, end + margin, blocks dropped) is listed in `cluster_operations_gate.steady_dropped_windows` and the notes;
  - a control-plane outage is its whole window from run606's polls, [t0,
    t1]: the send time of the last poll answered before to the return of the
    first answered after — the drop began somewhere in it, so all of it is
    judged; the poll gap (t0 to the first unanswered poll's send time) is in
    the run's report for information only. A's are cut from both runs, whole.
    Of B's, exactly the part an A outage's window also covers is the
    vantage's (the operator's own network, polling both): cut from both
    runs, no margin. The rest is one more stretch of B's time for the
    customer witness (judge_stretch, the same as a readiness gap): not
    served over the 1 % bar -> FAIL (not Ready); served -> jointly-Ready
    time, kept, with a NOTE; no request in flight -> void. Run 16: B's 63 s
    window held 10,035 of B's k6load requests in flight, 48 failed (0.48 %),
    and no longer voids the pair;
  - the customer witness reads ALL of B's customer streams it can: k6load
    and the browser's completed requests (browser_http_req_duration /
    _failed, flight = response time - duration), and the browser requests k6
    never times (#919 N7: failed at the network level, or never answered by
    the session's end — browser.js's ledger, browser_incomplete; run 16 B:
    99,504 browser_data_sent against 94,497 durations), every one not served.
"""

from __future__ import annotations

import argparse
import bisect
import glob
import hashlib
import itertools
import json
import math
import os
import random
import re
import statistics
import sys
import time
from statistics import NormalDist

from bench import k6eval, load606

METRICS = ("p95_ms", "p99_ms", "req_s")
CHURN = "churn"
JUDGED = ("storm", CHURN, "steady")       # option A: the gated phases
REQUIRED = ("storm", CHURN)               # a pair without them judges nothing that matters
SHOWN = ("burst",)                        # shown, never judged (plus each churn step)
LOWER_IS_WORSE = ("req_s",)
BLOCK_S = 10.0
# the percentile each latency metric names; p50 is read by the #1781 refetch-window gate (bench/refetchwindow.py)
# only: METRICS, the pair gate's metrics, is unchanged
PERCENTILES = {"p50_ms": 50, "p95_ms": 95, "p99_ms": 99}
HALF_SAMPLES = 400
HALF_SEED = 606


def progress(msg: str) -> None:
    """#1390 item 5: one line per statistics sub-step on stderr (run606_pair.sh writes each to the pair log with
    the step it belongs to), so a watcher tells a slow step from a stuck one. stdout stays the JSON."""
    print(f"custlat {time.strftime('%H:%M:%S', time.gmtime())}Z {msg}", file=sys.stderr, flush=True)
FAMILY_ALPHA = 0.05
STEADY = "steady"
REFRESHER_KEY = "snowplow_refresher_completed_total"
# the schedule the two runs of a pair must share (k6-summary config)
SCHEDULE_KEYS = ("users", "navUsers", "burstUsers", "thinkS", "durationS", "burstAtS",
                 "navRate", "routes")
_TOP_CPU = re.compile(r"(\S+)\s+(\d+)m\s+\d+\w*")
READY_STATUS = 200
RESTART_CHECK = "snowplow.restarts_during_measure"
ERROR_RATE_CHECK = "k6.error_rate"
OPS_CHECK = "environment.cluster_operations"      # clusterops.OVERLAP_CHECK, judged per gate phase by the pair
# bench/nodes.py RESTART_CHECK: a node of the arm preempted (Spot) or restarted during the run
NODE_RESTART_CHECK = "environment.node_restarts"
INCONCLUSIVE = "INCONCLUSIVE"
PARTIAL = "PARTIAL"     # #1710: every judged cell passes, but a gate phase is INVALID by environment


def _pct(xs: list[float], p: float) -> float | None:
    """Linear-interpolated percentile (k6's own p(95) method)."""
    if not xs:
        return None
    v = sorted(xs)
    k = (len(v) - 1) * p / 100.0
    lo, hi = int(k), min(int(k) + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def _names(wins) -> list[str]:
    return [n for n, _, _ in wins] + [STEADY]


def _seconds(a: float, b: float, wins: list[tuple[str, float, float]]) -> dict[str, float]:
    """[a, b) split by phase: each window takes what the earlier ones left;
    "steady" is what none took."""
    left = [(a, b)]
    out = dict.fromkeys(_names(wins), 0.0)
    for name, w0, w1 in wins:
        nxt = []
        for x, y in left:
            lo, hi = max(x, w0), min(y, w1)
            if lo < hi:
                out[name] += hi - lo
                nxt += [s for s in ((x, lo), (hi, y)) if s[0] < s[1]]
            else:
                nxt.append((x, y))
        left = nxt
    out[STEADY] += sum(y - x for x, y in left)
    return out


def _phase(t: float, wins: list[tuple[str, float, float]]) -> str:
    return next((n for n, w0, w1 in wins if w0 <= t < w1), STEADY)


def calls(o: dict | None) -> list[tuple[float, float]]:
    """k6's customer calls as (completion epoch, ms), those with a time."""
    if not o:
        return []
    ts = (o.get("times") or {}).get("http_req_duration") or []
    return [(ts[i], v) for i, (v, _) in enumerate(o["points"].get("http_req_duration", []))
            if i < len(ts) and ts[i] is not None and v is not None]


def first_start(cs: list[tuple[float, float]]) -> float | None:
    """The earliest START of k6's calls (`calls`): k6 stamps each http_req_duration point at the request's
    end, so a call started at its time minus its duration (ms)."""
    return round(min(t - ms / 1000.0 for t, ms in cs), 3) if cs else None


def _union(ivs) -> list[tuple[float, float]]:
    """Intervals merged, sorted, non-empty."""
    out: list[list[float]] = []
    for a, b in sorted((a, b) for a, b in ivs if b > a):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [(a, b) for a, b in out]


def _minus(a: float, b: float, ex: list[tuple[float, float]]) -> list[tuple[float, float]]:
    """[a, b) without the (merged, sorted) intervals ex."""
    out, x = [], a
    for e0, e1 in ex[max(0, bisect.bisect_right([e for e, _ in ex], a) - 1):]:
        if e0 >= b:
            break
        if e1 <= x:
            continue
        if e0 > x:
            out.append((x, min(e0, b)))
        x = max(x, e1)
    if x < b:
        out.append((x, b))
    return out


def _excluded_at(ex: list[tuple[float, float]], starts: list[float], t: float) -> bool:
    i = bisect.bisect_right(starts, t) - 1
    return i >= 0 and t < ex[i][1]


def blocks(cs: list[tuple[float, float]], wins,
           excl=(), block_s: float | None = None) -> dict[str, list[tuple[list[float], float]]]:
    """Per phase, in time order: one (call ms list, seconds in the phase) per
    BLOCK_S block of k6's span (from its first call to its last) that the
    phase holds any of. `excl`: time removed (not jointly Ready) — its calls
    (by completion time, as a call's phase) and its seconds; the block grid
    stays k6's whole span, so nothing excluded = the blocks as before."""
    block_s = BLOCK_S if block_s is None else block_s     # #1781: a slower series (kubectl top) takes longer blocks
    out: dict[str, list] = {p: [] for p in _names(wins)}
    if not cs:
        return out
    ex = _union(excl)
    starts = [a for a, _ in ex]
    t0 = min(t for t, _ in cs)
    t1 = max(t for t, _ in cs)
    nb = int((t1 - t0) // block_s) + 1
    vals: dict[tuple[str, int], list[float]] = {}
    for t, v in cs:
        if ex and _excluded_at(ex, starts, t):
            continue
        vals.setdefault((_phase(t, wins), int((t - t0) // block_s)), []).append(v)
    for k in range(nb):
        a = t0 + k * block_s
        secs = dict.fromkeys(_names(wins), 0.0)
        for x, y in _minus(a, min(a + block_s, t1), ex):
            for p, s in _seconds(x, y, wins).items():
                secs[p] += s
        for p, bl in out.items():
            if secs[p] > 0 or (p, k) in vals:
                bl.append((vals.get((p, k), []), secs[p]))
    return out


def _stat(bl: list[tuple[list[float], float]], metric: str) -> float | None:
    if metric == "req_s":
        secs = sum(s for _, s in bl)
        return sum(len(v) for v, _ in bl) / secs if secs > 0 else None
    return _pct([x for v, _ in bl for x in v], PERCENTILES[metric])


def _half_pct(sb: list[list[float]], lens: list[int], every: list[float], p: float):
    """#1390: _stat's percentile of the blocks a half-sample picks, by their indices, without
    concatenating and sorting them: `sb` each block's calls sorted once, `every` all of them
    sorted once. The r-th smallest call of the picked blocks is the smallest value v of `every`
    with at least r + 1 picked calls <= v (counted by a bisect per picked block): a picked call
    itself, since the count only steps at picked calls. The two order statistics, k, lo and hi
    are _pct's, and so is the arithmetic: the same float, bit for bit."""
    def pick(idx: list[int]):
        n = sum(lens[i] for i in idx)
        if not n:
            return None
        k = (n - 1) * p / 100.0
        lo, hi = int(k), min(int(k) + 1, n - 1)
        blocks_ = [sb[i] for i in idx]

        def nth(r: int) -> float:
            a, b = 0, len(every) - 1
            while a < b:
                m = (a + b) // 2
                if sum(map(bisect.bisect_right, blocks_, itertools.repeat(every[m]))) > r:
                    b = m
                else:
                    a = m + 1
            return every[a]
        v_lo = nth(lo)
        v_hi = v_lo if hi == lo else nth(hi)
        return v_lo + (v_hi - v_lo) * (k - lo)
    return pick


def half_sd(bl: list[tuple[list[float], float]], metric: str,
            n: int = HALF_SAMPLES, seed: int = HALF_SEED) -> float | None:
    """sd of log(metric) from paired half-samples (see the module doc). #1390: the same draws
    and the same numbers as before, but each block's calls are sorted once per call, not every
    half-sample's concatenation once per draw (run 26e: hours on ~120 MB of k6 calls per arm);
    tests/test_1390_fast_stats.py checks equality against the former implementation."""
    rnd = random.Random(seed)
    pairs = [(i, i + 1) for i in range(0, len(bl) - 1, 2)]
    if len(pairs) < 2:
        return None
    if metric == "req_s":
        def stat(idx):
            return _stat([bl[i] for i in idx], metric)
    else:
        sb = [sorted(v) for v, _ in bl]
        stat = _half_pct(sb, [len(v) for v in sb], sorted(x for v in sb for x in v),
                         PERCENTILES[metric])
    logs = []
    for _ in range(n):
        a, b = [], []
        for x, y in pairs:
            if rnd.random() < 0.5:
                x, y = y, x
            a.append(x)
            b.append(y)
        sa, sb_ = stat(a), stat(b)
        if sa and sb_:
            logs.append(math.log(sa / sb_))
    return statistics.pstdev(logs) / 2 if len(logs) >= n // 2 else None


def _betacf(a: float, b: float, x: float) -> float:
    """The continued fraction of the regularized incomplete beta (modified Lentz)."""
    tiny = 1e-300
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 1000):
        m2 = 2 * m
        for aa in (m * (b - m) * x / ((qam + m2) * (a + m2)),
                   -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))):
            d = 1.0 + aa * d
            d = 1.0 / (d if abs(d) > tiny else tiny)
            c = 1.0 + aa / c
            c = c if abs(c) > tiny else tiny
            h *= d * c
        if abs(d * c - 1.0) < 1e-15:
            break
    return h


def _betai(a: float, b: float, x: float) -> float:
    """The regularized incomplete beta I_x(a, b)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    lbt = (math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log(1.0 - x))
    if x < (a + 1.0) / (a + b + 2.0):
        return math.exp(lbt) * _betacf(a, b, x) / a
    return 1.0 - math.exp(lbt) * _betacf(b, a, 1.0 - x) / b


def t_cdf(t: float, df: int) -> float:
    """Student's t distribution function."""
    tail = 0.5 * _betai(df / 2.0, 0.5, df / (df + t * t))
    return 1.0 - tail if t > 0 else tail


def t_quantile(p: float, df: int) -> float:
    """Student's t quantile, p > 0.5 (closed forms for 1 and 2 degrees of
    freedom, else bisection on t_cdf)."""
    if df == 1:
        return math.tan(math.pi * (p - 0.5))
    if df == 2:
        return (2 * p - 1) / math.sqrt(2 * p * (1 - p))
    lo, hi = 0.0, max(1.0, NormalDist().inv_cdf(p))
    while t_cdf(hi, df) < p:
        lo, hi = hi, hi * 2
    for _ in range(200):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if t_cdf(mid, df) < p else (lo, mid)
    return (lo + hi) / 2


def phase_stats(cs: list[tuple[float, float]], wins, excl=()) -> dict:
    """Per phase with any k6 second: n, seconds, p95/p99 ms, req/s and their
    half-sample sd (over the time `excl` leaves)."""
    out = {}
    t0 = time.monotonic()
    progress(f"phase statistics: {len(cs)} calls, {len(wins)} window(s)" + (f", {len(excl)} excluded" if excl else ""))
    for p, b in blocks(cs, wins, excl).items():
        if not b:
            continue
        out[p] = {"n": sum(len(v) for v, _ in b), "seconds": round(sum(s for _, s in b), 1),
                  "blocks": len(b),                 # half_sd's pairs = blocks // 2
                  **{m: (round(x, 2) if (x := _stat(b, m)) is not None else None) for m in METRICS},
                  "half_sd": {m: (round(s, 4) if (s := half_sd(b, m)) is not None else None)
                              for m in METRICS}}
        progress(f"  phase {p}: {out[p]['n']} calls in {len(b)} blocks done ({time.monotonic() - t0:.1f} s)")
    progress(f"phase statistics done: {len(out)} phase(s) in {time.monotonic() - t0:.1f} s")
    return out


def schedule(o: dict | None, browser: dict | None, mem: list[dict],
             churns: list[dict] | None) -> dict:
    """What the two runs of a pair must share: k6's config, the CPU-profile
    plan (the storm and burst windows), the browser sessions and the churn
    steps (label, target rate) in order."""
    cfg = ((o or {}).get("summary") or {}).get("config") or {}
    plan = next((r.get("cpu_plan") for r in mem if r.get("kind") == "mem_start" and r.get("cpu_plan")),
                None)
    return {"k6": {k: cfg.get(k) for k in SCHEDULE_KEYS},
            "cpu_plan": plan,
            "browser_sessions": len(((browser or {}).get("summary") or {}).get("sessions") or []),
            "churn": [[c.get("label"), c.get("target_rate")] for c in churns or []
                      if c.get("kind") == "churn"]}


def refresher_per_phase(mem: list[dict], wins, span) -> dict:
    """Refresher completions/s per phase, while k6 ran (`with_customers`)
    and over the whole run (pair deltas by the later sample's time; a
    restart's pair counts the later value as-is)."""
    rows = sorted((m for m in mem if m.get("kind") == "mem"
                   and load606._num((m.get("extra") or {}).get(REFRESHER_KEY)) is not None),
                  key=lambda m: m["t"])
    if not rows:
        return {"status": load606.REPORT_ABSENT,
                "note": f"no mem sample carried {REFRESHER_KEY}: missing, not zero"}
    acc: dict[str, dict[str, list[float]]] = {}
    restarts = 0
    for a, b in itertools.pairwise(rows):
        ca = {"c": load606._num(a["extra"][REFRESHER_KEY])}
        cb = {"c": load606._num(b["extra"][REFRESHER_KEY])}
        d, r = load606._deltas(a, b, ca, cb)
        restarts += r
        p = acc.setdefault(_phase(b["t"], wins), {"whole_run": [0.0, 0.0], "with_customers": [0.0, 0.0]})
        for k in ("whole_run",) + (("with_customers",) if span and span[0] <= b["t"] <= span[1] else ()):
            p[k][0] += d["c"]
            p[k][1] += b["t"] - a["t"]

    def rate(x):
        return {"completed": int(x[0]), "seconds": round(x[1], 1),
                "per_s": round(x[0] / x[1], 3) if x[1] else None}
    return {"status": "present", "restarts": restarts,
            "by_phase": {p: {k: rate(v) for k, v in x.items()} for p, x in acc.items()}}


def cpu_per_phase(tops: list[dict], wins, span) -> dict:
    """snowplow's CPU (kubectl top, millicores summed over its pods per
    sample) per phase, while k6 ran and over the whole run. A sample run606's
    sampler recorded as failed (#919: no answer within its bound, or an
    error) is counted as failed, never as a missing reading."""
    acc: dict[str, dict[str, list[int]]] = {}
    failed: dict[str, dict[str, int]] = {}
    for t in tops:
        if t.get("t") is None:
            continue
        if t.get("failed"):
            f = failed.setdefault(_phase(t["t"], wins), {"whole_run": 0, "with_customers": 0})
            f["whole_run"] += 1
            if span and span[0] <= t["t"] <= span[1]:
                f["with_customers"] += 1
            continue
        ms = [int(m.group(2)) for m in _TOP_CPU.finditer(t.get("raw") or "")]
        if not ms:
            continue
        p = acc.setdefault(_phase(t["t"], wins), {"whole_run": [], "with_customers": []})
        p["whole_run"].append(sum(ms))
        if span and span[0] <= t["t"] <= span[1]:
            p["with_customers"].append(sum(ms))

    def st(v, nf):
        return dict({"samples": len(v), "median_m": statistics.median(v), "p90_m": round(_pct(v, 90)),
                     "max_m": max(v)} if v else {"samples": 0}, failed_samples=nf)
    phases = list(acc) + [p for p in failed if p not in acc]
    return {"by_phase": {p: {k: st(acc.get(p, {}).get(k, []), failed.get(p, {}).get(k, 0))
                             for k in ("whole_run", "with_customers")} for p in phases}}


def clicks_vs_schedule(o: dict | None, wins) -> dict | None:
    """Per phase: route clicks k6 made vs the open schedule's (each user's
    arrival + v * THINK_S, v >= 1, before the run's end; anchored on the first
    arrival). Report only: the closed loop defers a click by its page time."""
    cfg = ((o or {}).get("summary") or {}).get("config") or {}
    ts = (o or {}).get("times") or {}
    arr = [t for t in ts.get("arrivals") or [] if t is not None]
    if not arr or not cfg.get("thinkS") or not cfg.get("durationS"):
        return None
    end = min(arr) + cfg["durationS"]
    sched: dict[str, int] = {}
    for a in arr:
        v = 1
        while a + v * cfg["thinkS"] < end:
            p = _phase(a + v * cfg["thinkS"], wins)
            sched[p] = sched.get(p, 0) + 1
            v += 1
    done: dict[str, int] = {}
    for t in ts.get("clicks") or []:
        if t is not None:
            done[_phase(t, wins)] = done.get(_phase(t, wins), 0) + 1
    return {p: {"clicks": done.get(p, 0), "open_schedule": sched.get(p, 0),
                "achieved_share": round(done.get(p, 0) / sched[p], 4) if sched.get(p) else None}
            for p in _names(wins) if p in sched or p in done}


def pooled(wins) -> list[tuple[str, float, float]]:
    """run_phases' windows with every churn step named CHURN (precedence
    kept): the gate's coarse phases storm / burst / churn / steady."""
    return [(CHURN if n.startswith("churn:") else n, w0, w1) for n, w0, w1 in wins]


def _ready(m: dict) -> bool:
    """A mem606 sample that saw snowplow Ready: /readyz answered 200 and,
    when the sample could read it, the prewarm-complete signal says the cold
    start is done (readyz itself waits for prewarm since 1.5.29)."""
    pw = m.get("prewarm_complete")
    return m.get("readyz") == READY_STATUS and not (isinstance(pw, dict) and not pw.get("done"))


def _pod_restarts(pods: list[dict] | None) -> dict:
    """The snowplow pod records taken before and after measure: restarts in
    between (same pod), a replaced pod, or unknown / not recorded."""
    if not pods:
        return {"record": "not recorded", "restarts": None}
    before = next((p for p in pods if p.get("phase") == "before"), None)
    after = next((p for p in pods if p.get("phase") == "after"), None)
    if before is None or after is None or before.get("pod") is None or after.get("pod") is None:
        return {"record": "unknown", "restarts": None}
    if before["pod"] != after["pod"]:
        return {"record": "replaced", "restarts": None}
    return {"record": "same pod", "restarts": (after.get("restarts") or 0) - (before.get("restarts") or 0)}


def readiness(mem: list[dict], pods: list[dict] | None, span) -> dict:
    """When this run's snowplow was NOT Ready inside k6's span, and why.

    The signal is mem606's samples (mem_start's interval_s apart): Ready =
    _ready(). The time between two consecutive Ready samples is Ready unless
    a counter reset (num_gc going down) shows a restart between them. A
    not-Ready stretch runs from the last Ready sample before it to the first
    Ready sample after it — for a restart, the first sample whose cold start
    (prewarm) is complete: the recovery tail, measured by the run's own
    signals. Before the first sample and after the last, Ready is unknown:
    "unknown" stretches (A's are excluded; B's void the pair). A gap between
    two Ready samples longer than twice the sampler's own interval
    (mem_start's interval_s, else the samples' median spacing) with no
    restart signal is a "gap" stretch; a not-Ready stretch carries `answered`
    (snowplow itself said not Ready) or not (readyz 0: no reply). For A both
    are excluded; for B, k6 is the witness (pair()). The pod records count
    the restarts the samples must place (a restart they cannot place leaves
    its recovery unexcluded: `unlocated`)."""
    rows = sorted((m for m in mem if m.get("kind") == "mem" and m.get("t") is not None),
                  key=lambda m: m["t"])
    start = next((m for m in mem if m.get("kind") == "mem_start"), {})
    spacing = [b["t"] - a["t"] for a, b in itertools.pairwise(rows)]
    interval = start.get("interval_s") or (statistics.median(spacing) if spacing else None)
    ex: list[dict] = []

    def add(t0, t1, kind, why, **kw):
        if t1 > t0:
            ex.append({"t0": t0, "t1": t1, "seconds": round(t1 - t0, 1), "kind": kind, "why": why, **kw})

    def close(ep, r_end, t_end):
        restart = ep["reset"]
        pw = (r_end or {}).get("prewarm_complete")
        cold = round(pw["elapsed_ms"] / 1000, 1) if (restart and isinstance(pw, dict)
                                                       and isinstance(pw.get("elapsed_ms"), (int, float))) else None
        codes = ", ".join(str(c) for c in sorted(ep["codes"], key=str))
        seen = (f"{ep['n']} sample(s) not Ready (readyz {codes}"
                f"{'; prewarm not complete in ' + str(ep['pending']) if ep['pending'] else ''})")
        if restart:
            why = ("snowplow restarted (its counters reset) and was not Ready until its cold start "
                   "completed: from the last Ready sample to the first Ready sample with prewarm complete"
                   + (f" (cold start {cold} s by its own prewarm signal)" if cold is not None else "")
                   + f"; {seen}")
        elif r_end is None:
            why = f"snowplow not Ready through the last readiness sample; {seen}"
        else:
            why = f"snowplow not Ready; {seen}"
        # answered: snowplow itself said not Ready (a non-200 status, or 200 with
        # prewarm pending); unanswered (readyz 0 / none): the sampler got no reply
        # at all, which a stalled sampler causes too — k6 is then the witness
        answered = bool(ep["pending"]) or any(c not in (0, None) for c in ep["codes"])
        add(ep["t0"], t_end, "restart" if restart else "not_ready", why, cold_start_s=cold, answered=answered)

    if not rows:
        if span:
            add(span[0], span[1], "unknown", "no readiness sample: whether snowplow was Ready is unknown")
    else:
        if span and span[0] < rows[0]["t"]:
            add(span[0], rows[0]["t"], "unknown", "before the first readiness sample: Ready is unknown")
        last_ready, gc_ref, ep = None, None, None
        for r in rows:
            ng = load606._num(r.get("num_gc"))
            reset = ng is not None and gc_ref is not None and ng < gc_ref
            if ng is not None:
                gc_ref = ng
            if not _ready(r):
                if ep is None:
                    ep = {"t0": last_ready["t"] if last_ready else r["t"], "codes": set(), "pending": 0,
                          "n": 0, "reset": False}
                ep["n"] += 1
                ep["codes"].add(r.get("readyz"))
                ep["pending"] += 1 if r.get("readyz") == READY_STATUS else 0
                ep["reset"] |= reset
                continue
            if ep is None and reset:
                # restarted between two Ready samples: no sample saw it down
                ep = {"t0": last_ready["t"], "codes": set(), "pending": 0, "n": 0, "reset": True}
            if ep is not None:
                ep["reset"] |= reset
                close(ep, r, r["t"])
                ep = None
            elif last_ready is not None and interval and r["t"] - last_ready["t"] > 2 * interval:
                add(last_ready["t"], r["t"], "gap",
                    f"no readiness sample for {round(r['t'] - last_ready['t'], 1)} s between two Ready "
                    f"samples (over twice the sampler's interval, {interval} s), no restart signal")
            last_ready = r
        if ep is not None:
            close(ep, None, max(rows[-1]["t"], span[1] if span else rows[-1]["t"]))
        if span and rows[-1]["t"] < span[1] and not (ex and ex[-1]["t1"] >= span[1]):
            add(rows[-1]["t"], span[1], "unknown", "after the last readiness sample: Ready is unknown")
    pod = _pod_restarts(pods)
    after = next((p for p in pods or [] if p.get("phase") == "after"), None) or {}
    term = (after.get("last_state") or {}).get("terminated") or {}
    in_samples = sum(1 for e in ex if e["kind"] == "restart")
    count = max(in_samples, pod["restarts"] or 0, 1 if pod["record"] == "replaced" else 0)
    lt = None
    if term:
        t = k6eval.epoch(term.get("finishedAt"))
        lt = {"reason": term.get("reason"), "exit_code": term.get("exitCode"),
              "finished_at": term.get("finishedAt"), "t": t,
              # the kill falls between the last Ready sample and the first that
              # missed it; a node clock may lead mem606's by a little: one interval
              "located": t is not None and any(e["kind"] == "restart" and e["t0"] - (interval or 0) <= t <= e["t1"]
                                              for e in ex)}
    unlocated = []
    if (pod["restarts"] or 0) > in_samples:
        unlocated.append(f"the pod record counts {pod['restarts']} restart(s) during measure, the readiness "
                         f"samples place {in_samples}")
    if (pod["restarts"] or 0) > 0 and lt is not None and not lt["located"]:
        unlocated.append(f"the last termination ({lt['reason']} at {lt['finished_at']}) lies in no restart "
                         f"stretch of the readiness samples")
    if pod["record"] == "replaced" and not in_samples:
        unlocated.append("the pod was replaced during measure and no readiness sample shows when")
    # readyz 0 = no reply within the probe's own HTTP timeout: the run's
    # mem_start records it (mem606 since #891), else load606's HttpClient
    # default, which memwatch's client uses
    probe_timeout = start.get("http_timeout_s")
    return {"signal": "mem606 /readyz samples (+ prewarm_complete, counter resets); pod records",
            "interval_s": interval, "samples": len(rows), "ready_samples": sum(1 for r in rows if _ready(r)),
            "probe_timeout_s": probe_timeout or load606.HTTP_TIMEOUT_S,
            "probe_timeout_from": ("mem_start.http_timeout_s" if probe_timeout
                                   else "load606.HTTP_TIMEOUT_S (memwatch's HttpClient default)"),
            "excluded": ex,
            "restarts": {"restarted": count > 0, "count": count, "in_samples": in_samples, "pod": pod,
                         "last_termination": lt, "unlocated": unlocated}}


def k6_errors(o: dict | None) -> dict:
    """k6's failed requests (http_req_failed points) over its whole stream."""
    pts = ((o or {}).get("points") or {}).get("http_req_failed") or []
    failed = sum(1 for v, _ in pts if v)
    return {"requests": len(pts), "failed": failed, "rate": round(failed / len(pts), 6) if pts else None}


def requests(o: dict | None) -> list[tuple[float, bool]]:
    """k6's requests as (completion epoch, failed), those with a time."""
    if not o:
        return []
    ts = (o.get("times") or {}).get("http_req_failed") or []
    return [(ts[i], bool(v)) for i, (v, _) in enumerate(o["points"].get("http_req_failed", []))
            if i < len(ts) and ts[i] is not None]


def request_spans(o: dict | None) -> list[tuple[float, float, bool, float]] | None:
    """k6's requests as (start, completion, failed, ms): the i-th
    http_req_duration and the i-th http_req_failed point are one request (k6
    writes a request's samples together, at one time; run 15: 2,470,654 of
    2,470,654 paired). None when the two do not pair up by time."""
    if not o:
        return []
    pd, pf = o["points"].get("http_req_duration", []), o["points"].get("http_req_failed", [])
    td, tf = (o.get("times") or {}).get("http_req_duration") or [], (o.get("times") or {}).get("http_req_failed") or []
    if not (len(pd) == len(pf) == len(td) == len(tf)) or any(a != b for a, b in zip(td, tf)):
        return None
    return [(t - v / 1000.0, t, bool(f), v) for (v, _), (f, _), t in zip(pd, pf, td)
            if t is not None and v is not None]


def browser_request_spans(o: dict | None) -> list[tuple[float, float, bool, float]]:
    """The browser's COMPLETED requests as (start, completion, failed, ms). k6's
    browser module pushes browser_http_req_duration at the response's wall
    time with value = response time - request time, always, and
    browser_http_req_failed (status outside 200-399) at the same time only
    when the response has timing; a duration with no failed point at its
    time had no timed response: not served. Requests that failed at the
    network level or never completed push neither (onLoadingFailed): they
    are not here: browser_incomplete_spans is their source (#919 N7)."""
    if not o:
        return []
    failed: dict[float, list[bool]] = {}
    for (v, _), t in zip(o["points"].get("browser_http_req_failed", []),
                         (o.get("times") or {}).get("browser_http_req_failed") or []):
        if t is not None:
            failed.setdefault(t, []).append(bool(v))
    out = []
    for (v, _), t in zip(o["points"].get("browser_http_req_duration", []),
                         (o.get("times") or {}).get("browser_http_req_duration") or []):
        if t is None or v is None:
            continue
        f = failed[t].pop() if failed.get(t) else True
        out.append((t - v / 1000.0, t, f, v))
    return out


# Chrome's net error for a request the CLIENT ended: the page's own fetch
# cancel (an AbortController, a route change), a navigation away, the page
# closing. Every other errorText (ERR_CONNECTION_REFUSED / _RESET / _CLOSED,
# ERR_TIMED_OUT, ERR_EMPTY_RESPONSE, ERR_NAME_NOT_RESOLVED, ERR_FAILED, ...)
# is the request failing at the network level.
CLIENT_CANCEL = "net::ERR_ABORTED"


def browser_incomplete_spans(o: dict | None) -> list[tuple[float, float, bool | None, float | None, str]]:
    """The browser's requests k6 never times (#919 N7, browser.js's ledger),
    as (start, end, not served, ms), by the witness's own definition — not
    served = failed, or no reply within the probe's timeout (judge_stretch):
      failed at the       outcome=failed with any error but CLIENT_CANCEL:
      network level       not served (True); its flight is the point's time
                          minus its value to the point's time;
      cancelled by the    outcome=failed, CLIENT_CANCEL; and outcome=
      page, or cut at     never_completed answered=no (no answer by the
      the session's end   session's end): None — a witness only once its
                          flight outlasted the probe's timeout (then not
                          served); before that it proves nothing;
      start unseen        browser_request_failed_start_unseen: a network
                          failure at the point's time, its start not known
                          (an instant, not served); a client cancel of
                          unknown flight is no witness and is left out.
    A never-completed request that WAS answered (its response headers came:
    a live stream, /refreshes or /notifications, open by design) is served
    and is not a witness of anything here. Each span carries its CAUSE as a
    fifth element — Chrome's errorText, or "never answered" — which
    judge_stretch counts its not-served requests by."""
    if not o:
        return []
    out = []
    for (v, tg), t in zip(o["points"].get("browser_request_incomplete_ms", []),
                          (o.get("times") or {}).get("browser_request_incomplete_ms") or []):
        if t is None or v is None:
            continue
        if tg.get("outcome") == "failed":
            err = tg.get("error") or "unknown"
            out.append((t - v / 1000.0, t, None if err == CLIENT_CANCEL else True, v, err))
        elif tg.get("outcome") == "never_completed" and tg.get("answered") == "no":
            out.append((t - v / 1000.0, t, None, v, "never answered"))
    for (_, tg), t in zip(o["points"].get("browser_request_failed_start_unseen", []),
                          (o.get("times") or {}).get("browser_request_failed_start_unseen") or []):
        if t is not None and tg.get("error") != CLIENT_CANCEL:
            out.append((t, t, True, None, f"{tg.get('error') or 'unknown'}, start unseen"))
    return out


def control_plane_outages(outages: list[dict] | None, span) -> list[dict]:
    """The run's control-plane outages (run606's api-outages.jsonl) that touch
    k6's span — the measure — each normalised here, once: its WHOLE window
    [t0, t1], from the send time of the last poll the API answered to the
    return of the first it answered after (run606 stamps poll send times). The
    drop began somewhere between t0 and the first unanswered poll — when is
    not known — so the pair judges all of it; the poll gap (t0 to
    first_unanswered) is kept here for information only. No in-cluster signal
    bounds it today (#901). Report-only beside the window: snowplow's own API
    request counters — not captured."""
    out = []
    for o in outages or []:
        try:
            t0, t1 = float(o["t0"]), float(o["t1"])
        except (KeyError, TypeError, ValueError):
            continue
        if span and (t1 <= span[0] or t0 >= span[1]):
            continue
        fu = o.get("first_unanswered")
        out.append({"t0": t0, "t1": t1, "seconds": round(t1 - t0, 1), "open": bool(o.get("open")),
                    "first_unanswered": fu, "poll_gap_s": round(float(fu) - t0, 1) if fu is not None else None,
                    "seen_by": o.get("seen_by"), "source": o.get("source") or "run606 polls",
                    "snowplow_api_counters": "not captured: mem606 has no snowplow API-request expvar "
                                             "prefix (report-only when it has)"})
    return out


def vantage_parts(o: dict, a_outages: list[dict]) -> list[tuple[float, float]]:
    """The parts of B's outage `o` that one of A's outage windows also covers,
    in wall-clock time: the vantage's (both runs are polled from the same
    operator machine; a drop of its own network is an outage of both at
    once). Exactly the overlap — no margin."""
    return [(max(x["t0"], o["t0"]), min(x["t1"], o["t1"])) for x in a_outages
            if x["t0"] < o["t1"] and x["t1"] > o["t0"]]


def b_only_parts(o: dict, a_outages: list[dict]) -> list[tuple[float, float]]:
    """The parts of B's outage `o` that NO window of A's covers: B's alone
    (#898 re-review: a 30 s A blip must not excuse a 590 s B outage that
    touches it)."""
    return _minus(o["t0"], o["t1"], _union((x["t0"], x["t1"]) for x in a_outages))


def witness_text(w: dict, tmo: float) -> str:
    """judge_stretch's witness, said in the verdict: how many of B's
    requests were in flight, per source, how many not served, and WHAT each
    not-served one was (its cause: Chrome's errorText for the browser's
    incomplete requests), so a FAIL names its cause."""
    seen = (f"B's customers had {w['requests']} requests in flight in it ("
            + ", ".join(f"{src} {c['requests']}" for src, c in w["by_source"].items())
            + f"), {w['not_served']} not served (failed, or no reply within the probe's {tmo} s) ({w['rate']})")
    causes = [f"{src}: " + ", ".join(f"{n} {c}" for c, n in sorted(x["not_served_by"].items()))
              for src, x in w["by_source"].items() if x.get("not_served_by")]
    return seen + (" — " + "; ".join(causes) if causes else "")


def judge_stretch(parts: list[tuple[float, float]], customers: dict[str, list | None], timeout_s: float,
                  bar: float) -> dict:
    """ONE judgement of a stretch of B's time by B's customers — for a
    readiness gap and a control-plane outage alike. `parts`: the stretch (one
    or more intervals); `customers`: every customer stream of B's run,
    {source: [(start, completion, failed, ms)] or None when its points do not
    pair up}. Every request whose flight overlaps a part counts; not served =
    failed, or no reply within `timeout_s` (the readiness probe's own HTTP
    timeout) — so a request hung THROUGH the stretch is not served once it
    outlasts the probe. The 1 % `bar` decides alone, at any count: a single
    request served is "served", a single one not served is "fail".
      fail      not served over the bar;
      served    within it;
      none      not one request in flight;
      unpaired  a stream's points do not pair up: no witness can be read.
    Each stream is one key: k6load, browser (completed requests) and
    browser_incomplete (failed at network level / never answered, #919 N7).
    A request whose `failed` is None (browser_incomplete: cancelled by the
    page, or cut at the session's end) is a witness only once it outlasted
    `timeout_s` (not served); before that it is no witness: left out of the
    count, reported as `no_witness`. A span may carry its cause as a fifth
    element (browser_incomplete: Chrome's errorText); every source's
    not-served requests are counted by cause (`not_served_by`), so a FAIL
    names what failed: a span's own cause, else "failed" or "no reply within
    the probe's timeout"."""
    if any(sp is None for sp in customers.values()):
        bad = sorted(k for k, sp in customers.items() if sp is None)
        return {"verdict": "unpaired", "k6": {"unpaired": bad}}
    by, n, k = {}, 0, 0
    late = f"no reply within the probe's {timeout_s:g} s"
    for src, spans in sorted(customers.items()):
        ov, nw, why = [], 0, {}
        for sp in spans:
            s0, t, f, ms = sp[:4]
            if not any(s0 < y and t > x for x, y in parts):
                continue
            if f is None and not (ms is not None and ms > timeout_s * 1000):
                nw += 1
                continue
            bad = bool(f) or ms > timeout_s * 1000
            ov.append(bad)
            if bad:
                cause = sp[4] if len(sp) > 4 else ("failed" if f else late)
                if f is None:
                    cause = f"{cause}, outlasting the probe's {timeout_s:g} s"
                why[cause] = why.get(cause, 0) + 1
        by[src] = {"requests": len(ov), "not_served": sum(ov), **({"not_served_by": why} if why else {}),
                   **({"no_witness": nw} if nw else {})}
        n, k = n + len(ov), k + sum(ov)
    w = {"requests": n, "not_served": k, "rate": round(k / n, 6) if n else None, "timeout_s": timeout_s,
         "by_source": by}
    return {"verdict": "fail" if n and k / n > bar else "served" if n else "none", "k6": w}


def report(k6o: dict | None, browser: dict | None, mem: list[dict], fresh: list[dict] | None,
           churns: list[dict] | None, tops: list[dict], pods: list[dict] | None = None,
           outages: list[dict] | None = None) -> dict:
    """report["customer_latency"] of one run's verdict.json."""
    wins = load606.run_phases(mem, list(fresh or []) + list(churns or []))
    cs = calls(k6o)
    span = [min(t for t, _ in cs), max(t for t, _ in cs)] if cs else None
    return {"block_s": BLOCK_S, "calls": len(cs), "k6_span": span,
            # #1494 (5): k6 stamps a point's time at the request's END: a call started at time - duration
            "k6_first_start": first_start(cs),
            "windows": [[n, w0, w1] for n, w0, w1 in wins],
            "phases": phase_stats(cs, wins),
            # the gate's phases: every churn step pooled while customers are on
            "gate_phases": phase_stats(cs, pooled(wins)),
            "schedule": schedule(k6o, browser, mem, churns),
            # when snowplow was not Ready inside k6's span (the pair removes it from both runs)
            "readiness": readiness(mem, pods, span),
            # the control plane not answering during the measure (run606's polls)
            "control_plane_outages": control_plane_outages(outages, span),
            "k6_errors": k6_errors(k6o),
            "clicks_vs_open_schedule": clicks_vs_schedule(k6o, wins),
            "refresher_completions": refresher_per_phase(mem, wins, span),
            "snowplow_cpu": cpu_per_phase(tops, wins, span),
            "page_loads_by_phase": page_loads_by_phase(browser, k6o, pooled(wins))}


#: navigate.js's per-request tag: the user's id range ("201-300"), beside k6's own `scenario`
USER_BUCKET_TAG = "ub"


def user_bucket_report(k6o: dict | None, windows) -> dict:
    """Run 24, INFO only: k6's customer calls per gate phase split by who made them — k6's
    `scenario` tag and navigate.js's user bucket (`ub`, a user-id range) — with n, p95 and p99
    (the gate's own percentile, _pct). The judged cells pool every tag (calls()); this split never
    feeds them. A call without the bucket tag (a stream from before run 24) is counted under
    "untagged", never dropped. `windows`: the run's customer_latency windows."""
    if not k6o:
        return {"result": "INFO", "state": "ABSENT", "why": "no k6 stream",
                "lines": ["INFO k6 calls by user bucket: ABSENT (no k6 stream)"]}
    ts = (k6o.get("times") or {}).get("http_req_duration") or []
    wins = pooled([(n, w0, w1) for n, w0, w1 in windows or []])
    groups: dict[str, dict[tuple[str, str], list[float]]] = {}
    untagged = 0
    for i, (v, tags) in enumerate((k6o.get("points") or {}).get("http_req_duration") or []):
        if i >= len(ts) or ts[i] is None or v is None:
            continue
        ub = (tags or {}).get(USER_BUCKET_TAG)
        untagged += ub is None
        key = ((tags or {}).get("scenario") or "?", ub or "untagged")
        groups.setdefault(_phase(ts[i], wins), {}).setdefault(key, []).append(v)

    def first_id(k):
        try:
            return (k[0], int(k[1].split("-", 1)[0]))
        except ValueError:
            return (k[0], 1 << 30)
    phases = {}
    lines = []
    for p in [n for n in dict.fromkeys(n for n, _, _ in wins)] + [STEADY]:
        g = groups.get(p)
        if not g:
            continue
        rows = [{"scenario": sc, "users": ub, "n": len(xs), "p95_ms": round(_pct(xs, 95), 1),
                 "p99_ms": round(_pct(xs, 99), 1)} for (sc, ub), xs in sorted(g.items(), key=lambda kv: first_id(kv[0]))]
        phases[p] = rows
        lines.append(f"INFO k6 calls by user bucket, {p}: " + "; ".join(
            f"{r['scenario']} users {r['users']} n {r['n']} p95 {r['p95_ms']} p99 {r['p99_ms']}" for r in rows))
    if untagged:
        lines.append(f"INFO k6 calls by user bucket: {untagged} call(s) carry no '{USER_BUCKET_TAG}' tag "
                     f"(a k6 script before run 24): counted as 'untagged'")
    return {"result": "INFO", "tag": USER_BUCKET_TAG, "untagged": untagged, "phases": phases,
            "lines": lines or ["INFO k6 calls by user bucket: no timed call"]}


# the page goal (#710 ruling, the north-star): p95 <= 3 s, max <= 10 s, the
# login storm included
PAGE_P95_GOAL_MS, PAGE_MAX_GOAL_MS = 3000.0, 10000.0


def _page_stats(rows: list[tuple[float, float]], wins) -> dict:
    """Per phase (the gate's pooled windows, by each load's START): n, p50,
    p95, max and the goal's two marks; a phase no load started in is
    UNMEASURED, never a pass."""
    out = {}
    for name in _names(wins):
        ms = [m for t, m in rows if _phase(t, wins) == name]
        if not ms:
            out[name] = {"n": 0, "result": "UNMEASURED"}
            continue
        p95, mx = _pct(ms, 95), max(ms)
        out[name] = {"n": len(ms), "p50_ms": round(_pct(ms, 50), 1), "p95_ms": round(p95, 1), "max_ms": round(mx, 1),
                     "p95_within_goal": p95 <= PAGE_P95_GOAL_MS, "max_within_goal": mx <= PAGE_MAX_GOAL_MS}
    return out


def page_loads_by_phase(browser: dict | None, k6o: dict | None, wins) -> dict:
    """REPORT ONLY (run 20: page loads were split only inside/outside a CPU
    profile): page-load time by phase, against the page goal. `browser`: the
    real Chrome loads (the north-star's); `browser_by_skeleton`: the same split
    by pageload.js's `skeleton` tag (no: painted from the SPA's own React Query
    cache, no skeleton, its time the last own request answered / page change; yes: a
    load that waited on the server; timeout:
    did not settle), so a phase's p95 is also read on the server-dependent
    loads alone (#1064 review: 53.5 % of run 20b's loads were cache paints; before the final-page
    definition those read 0 ms, run 31);
    `k6`: k6's protocol-level page loads by kind (first_load in the login
    storm, composite_first_load in the burst, route clicks)."""
    navs = [n for n in k6eval.browser_navs(browser) if n.get("start") is not None]
    k6l = k6eval.k6_page_loads(k6o)
    kinds = sorted({t.get("kind") or "?" for _, _, t in k6l})
    return {"goal": {"p95_ms": PAGE_P95_GOAL_MS, "max_ms": PAGE_MAX_GOAL_MS},
            "browser": _page_stats([(n["start"], n["wall_ms"]) for n in navs], wins) if browser else None,
            "browser_by_skeleton": ({sk: _page_stats([(n["start"], n["wall_ms"]) for n in navs
                                                      if (n.get("skeleton") or "unknown") == sk], wins)
                                     for sk in sorted({n.get("skeleton") or "unknown" for n in navs})}
                                    if browser else None),
            "k6": ({k: _page_stats([(s, ms) for s, ms, t in k6l if (t.get("kind") or "?") == k], wins) for k in kinds}
                   if k6o else None),
            "note": "report only; a load is in the phase its start falls in (customer_latency's pooled windows)"}


def _validity(name, ok, value, bar, why):
    return {"check": f"customer_latency.pair.{name}", "value": value, "bar": bar,
            "result": "PASS" if ok else "FAIL", **({} if ok else {"why": why})}


# a run's own verdict that can be compared (INVALID cannot, unless every
# reason it is INVALID is one the pair handles itself; a missing or unknown
# one is not a run's verdict at all)
COMPARABLE_VERDICTS = ("PASS", "FAIL", "INCONCLUSIVE")


def _measure(x) -> bool:
    """A latency / rate / spread value a ratio can be taken of: a finite
    number, positive (sd: not negative)."""
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and x > 0


def _restart_check_count(v: dict | None) -> int:
    """The restarts a run's OWN restart check saw (load606.restart_check:
    a count > 0, or the pod replaced = 1); 0 when it saw none or is unknown."""
    for c in (v or {}).get("validity") or []:
        if not isinstance(c, dict) or c.get("check") != RESTART_CHECK or c.get("result") != "FAIL":
            continue
        val = c.get("value")
        if isinstance(val, int) and not isinstance(val, bool) and val > 0:
            return val
        if str(c.get("why") or "").startswith("snowplow pod REPLACED"):
            return 1
    return 0


def _candidate(vb: dict | None) -> dict:
    """What FAILs the pair on B's side, read defensively (the CLI's crash
    path uses it too): a restart its readiness record or its own restart
    check saw, and any stretch it was not Ready without restarting."""
    out = {"restarted": False, "count": 0, "not_ready": [], "not_ready_s": 0.0, "witness": []}
    try:
        r = ((vb or {}).get("report") or {}).get("customer_latency") or {}
        rd = r.get("readiness") if isinstance(r, dict) else None
        rs = (rd or {}).get("restarts") or {} if isinstance(rd, dict) else {}
        span = r.get("k6_span") if isinstance(r, dict) else None
        own = _restart_check_count(vb)
        out["count"] = max(int(rs.get("count") or 0), own)
        out["restarted"] = rs.get("restarted") is True or own > 0
        nr, wit = [], []
        for e in (rd or {}).get("excluded") or [] if isinstance(rd, dict) else []:
            try:
                if not (not span or (e["t1"] > span[0] and e["t0"] < span[1])):
                    continue
                # snowplow said not Ready: a FAIL as is; no reply / no sample: k6 decides
                if e.get("kind") == "not_ready" and e.get("answered", True):
                    nr.append(e)
                elif e.get("kind") in ("not_ready", "gap"):
                    wit.append(e)
            except (TypeError, KeyError, AttributeError):
                continue
        out["not_ready"], out["witness"] = nr, wit
        out["not_ready_s"] = round(sum(float(e.get("seconds") or 0) for e in nr), 1)
    except Exception:  # noqa: BLE001 — a malformed record: whatever was read stands
        pass
    return out


def _voiding(v: dict, rd: dict | None, *, restarted: bool | None = None) -> list[str]:
    """The reasons this run's own verdict voids the pair: every INVALID
    reason except the two the pair judges itself — a restart the pair knows
    (B: FAIL; A: excluded and reported) and k6's whole-run error rate (the
    pair counts it over the jointly-Ready time)."""
    verdict = v.get("verdict")
    if verdict not in COMPARABLE_VERDICTS + ("INVALID",):
        return [f"the run has no verdict a pair can read ({verdict!r})"]
    if verdict != "INVALID":
        return []
    fails = [c for c in v.get("validity") or [] if c.get("result") == "FAIL"]
    if not fails:
        return ["the run is INVALID and states no reason"]
    if restarted is None:
        restarted = (((rd or {}).get("restarts") or {}).get("restarted")) is True
    # the cluster operations check is judged per gate phase by the pair itself (_gate_void, clusterops THE RULE),
    # whatever the arm's own verdict said of it (a verdict written before #1710 made it a whole-run INVALID)
    return [f"{c.get('check')}: {c.get('why') or str(c.get('value')) + ' vs ' + str(c.get('bar'))}"
            for c in fails
            if not (c.get("check") == ERROR_RATE_CHECK or (c.get("check") == RESTART_CHECK and restarted)
                    or c.get("check") == OPS_CHECK)]


def _node_reclaimed(v: dict | None) -> list[str]:
    """The arm's own environment.node_restarts FAIL(s), as reasons: a node of its cluster was preempted (Spot) or
    restarted during the run (bench/nodes.py restart_check)."""
    try:
        return [f"{NODE_RESTART_CHECK}: {c.get('why')}" for c in (v or {}).get("validity") or []
                if isinstance(c, dict) and c.get("check") == NODE_RESTART_CHECK and c.get("result") == "FAIL"]
    except (AttributeError, TypeError):
        return []


def _worst(results: list[str]) -> str:
    return next((r for r in ("FAIL", INCONCLUSIVE) if r in results), "PASS" if results else "NONE")


def _gates(va: dict, vb: dict) -> dict:
    """Each arm's cluster-operations gate section (clusterops.gate_of_verdict), None where the arm was evaluated
    with no operations record. A crash reads as undecided, never as no overlap."""
    from bench import clusterops
    out = {}
    for x, v in (("a", va), ("b", vb)):
        try:
            out[x] = clusterops.gate_of_verdict(v)
        except Exception as e:  # noqa: BLE001 — undecided is INVALID, never "no operation"
            out[x] = {"state": clusterops.UNKNOWN, "why": f"the gate phases could not be read: "
                                                         f"{type(e).__name__}: {e}", "phases": [], "unbounded": []}
    return out


def _gate_void(gate: dict | None) -> list[str]:
    from bench import clusterops
    why = clusterops.gate_invalid(gate)
    return [f"{clusterops.OVERLAP_CHECK}: {why}"] if why else []


def _invalid_phases(gates: dict) -> dict[str, list[str]]:
    """{gate phase: why it is an INVALID cell}: the phases either arm's operations (with their settle tail)
    overlapped."""
    from bench import clusterops
    out: dict[str, list[str]] = {}
    for x, g in gates.items():
        for r in (g or {}).get("phases") or []:
            # steady is not an INVALID cell by overlap (#1774): each arm drops the blocks its own operations touched
            # (steady_drops) and the cell is judged on the rest; it is INVALID only when that remainder is too short
            if r["overlap"] == clusterops.OVERLAPPED and r["phase"] != STEADY:
                out.setdefault(r["phase"], []).append(
                    f"{x.upper()}: " + "; ".join(clusterops.op_text(o) for o in r["by"])
                    + (f" (settle tail only: {', '.join(r['tail_only'])})" if r["tail_only"] else ""))
    return out


def steady_drops(r: dict | None, gate: dict | None) -> dict:
    """#1774 (owner ruling 2026-12-07, refining #1710): the long steady phase is judged on the BLOCK_S latency blocks
    that none of the arm's OWN control-plane operations touched. One arm's record: `r` its customer_latency report
    (windows, k6 span), `gate` its cluster-operations gate section (clusterops.gate_of_verdict). Each operation
    that overlaps steady (with its settle tail) is a window [start, end + settle margin]; every block of k6's grid
    that holds steady time and overlaps the window is dropped from steady (its steady time, so its calls and its
    seconds leave the cell, as an excluded stretch does), and nothing else: the other phases are never touched,
    and an arm with no such operation drops nothing. Per window: operation id, type, start, end + margin and the
    number of blocks it dropped (a block two windows touch counts under each; `blocks_dropped` counts it once).
    `intervals`: the steady time dropped, in the arm's own time."""
    out: dict = {"windows": [], "blocks_total": 0, "blocks_dropped": 0, "intervals": [], "settle_margin_s": None}
    row = next((x for x in (gate or {}).get("phases") or [] if x["phase"] == STEADY), None)
    span = (r or {}).get("k6_span")
    if not row or not span:
        return out
    margin = float(gate["settle_margin_s"])
    out["settle_margin_s"] = margin
    wins = pooled(_wins(r))
    t0, t1 = float(span[0]), float(span[1])
    held = []                                  # (block index, its start): the blocks holding steady time
    for k in range(int((t1 - t0) // BLOCK_S) + 1):
        a = t0 + k * BLOCK_S
        if _seconds(a, max(min(a + BLOCK_S, t1), a + 1e-9), wins)[STEADY] > 0:
            held.append((k, a))
    out["blocks_total"] = len(held)
    gone: set[int] = set()
    ivs: list[tuple[float, float]] = []
    for o in row["by"]:
        end = o.get("end_t")
        w0, w1 = float(o["start_t"]), (math.inf if end is None else float(end) + margin)
        hit = [(k, a) for k, a in held if a < w1 and a + BLOCK_S > w0]
        if not hit:
            continue
        gone |= {k for k, _ in hit}
        mine = _union(iv for _, a in hit for iv in _region(STEADY, wins, a, a + BLOCK_S))
        ivs += mine
        out["windows"].append({"operation": o["id"], "type": o.get("type"), "start_t": w0,
                               "window_end_t": None if end is None else w1, "blocks": len(hit),
                               "intervals": [list(iv) for iv in mine]})
    out["blocks_dropped"] = len(gone)
    out["intervals"] = _union(ivs)
    return out


def _stamp(t: float | None) -> str:
    from bench import clusterops
    return "not ended" if t is None else clusterops.stamp(t)


def _drop_text(x: str, d: dict) -> str:
    """One arm's dropped steady windows, as a verdict line."""
    if not d["windows"]:
        return f"{x.upper()}: no steady block dropped"
    return (f"{x.upper()}: {d['blocks_dropped']} of {d['blocks_total']} steady blocks dropped ("
            + "; ".join(f"{w['operation']} {w['type']} {_stamp(w['start_t'])}..{_stamp(w['window_end_t'])} "
                        f"(end + {d['settle_margin_s']:g} s settle margin): {w['blocks']} block(s)"
                        for w in d["windows"]) + ")")


def _steady_short(drops: dict, ka: dict | None, kb: dict | None) -> list[str]:
    """Why the steady cell cannot be computed on what the arms' own drops left (empty: it can). The bar is the
    block statistics' own (phase_stats): a calls-bearing remainder whose half-sample spread (half_sd: two block
    pairs, 4 blocks) can be computed, in EACH arm; no minimum of its own, no knob. Only where a drop happened: a
    cell nothing was dropped from is judged, or not, as before."""
    if not (drops["a"]["windows"] or drops["b"]["windows"]):
        return []
    why = []
    for x, k in (("a", ka), ("b", kb)):
        st = (k or {}).get(STEADY) or {}
        left = (f"{x.upper()} kept {st.get('blocks', 0)} of {drops[x]['blocks_total']} steady blocks "
                f"({st.get('seconds', 0)} s)")
        if not st.get("n"):
            why.append(f"{left}: no k6 call left")
        elif (st.get("blocks") or 0) < 4 or any((st.get("half_sd") or {}).get(m) is None for m in METRICS):
            why.append(f"{left}: too few blocks for the half-sample spread (needs two block pairs)")
    return why


def _wins(r: dict) -> list[tuple[str, float, float]]:
    return [(n, float(w0), float(w1)) for n, w0, w1 in r.get("windows") or []]


def _region(p: str, wins, lo: float, hi: float) -> list[tuple[float, float]]:
    """The parts of [lo, hi) whose phase is p."""
    cuts = sorted({lo, hi} | {x for _, w0, w1 in wins for x in (w0, w1) if lo < x < hi})
    return [(x, y) for x, y in itertools.pairwise(cuts) if _phase(x, wins) == p]


def map_interval(t0: float, t1: float, wf, wt, k6f: float, k6t: float) -> list[tuple[float, float]]:
    """[t0, t1) of one run in the other run's time, by phase-relative time:
    each piece keeps its offset from its phase's start (storm: from its end,
    its start is open; steady: from the boundary before it, else k6's first
    call) and lands in the other run's same phase, clipped to it (a phase
    shorter there has no counterpart past its end). Raises KeyError when the
    other run has no such phase."""
    nf = {n: (w0, w1) for n, w0, w1 in wf} | {"k6": (k6f, k6f)}
    nt = {n: (w0, w1) for n, w0, w1 in wt} | {"k6": (k6t, k6t)}
    bounds = sorted([(k6f, "k6", 0)] + [(x, n, side) for n, w0, w1 in wf
                                        for side, x in enumerate((w0, w1)) if math.isfinite(x)])
    cuts = sorted({t0, t1} | {x for x, _, _ in bounds if t0 < x < t1})
    out = []
    for x0, x1 in itertools.pairwise(cuts):
        p = _phase(x0, wf)
        if p != STEADY:
            name, side = p, 0 if math.isfinite(nf[p][0]) else 1
        else:
            prior = [b for b in bounds if b[0] <= x0]
            _, name, side = prior[-1] if prior else bounds[0]
        af, at = nf[name][side], nt[name][side]
        out += _region(p, wt, at + (x0 - af), at + (x1 - af))
    return out


def joint_exclusion(ra: dict, rb: dict) -> dict:
    """Each run's not-Ready stretches (its readiness record), removed from
    BOTH runs: in its own time as recorded, in the other's mapped by
    phase-relative time. Per item: what, why, and the intervals in A's and
    in B's time (clipped to each run's k6 span); per run the union."""
    spans = {"a": ra.get("k6_span"), "b": rb.get("k6_span")}
    wins = {"a": _wins(ra), "b": _wins(rb)}
    items = []
    for x, y, r in (("a", "b", ra), ("b", "a", rb)):
        for i, e in enumerate(r["readiness"]["excluded"], 1):
            own = [(e["t0"], e["t1"])]
            other = map_interval(e["t0"], e["t1"], wins[x], wins[y], spans[x][0], spans[y][0])
            items.append({"what": f"{x.upper()} {e['kind']} #{i}", "why": e["why"], "kind": e["kind"],
                          "run": x.upper(), x: own, y: other})
        # a control-plane outage (its whole window) is cut like a restart; of
        # B's, pair() passes only the parts A's outages cover (the vantage's) —
        # the rest B's customers judge
        for i, o in enumerate(r.get("control_plane_outages") or [], 1):
            own = [(o["t0"], o["t1"])]
            other = map_interval(o["t0"], o["t1"], wins[x], wins[y], spans[x][0], spans[y][0])
            items.append({"what": f"{x.upper()} control-plane outage #{i}",
                          "why": f"the API server did not answer for {o['seconds']} s ({o['source']})",
                          "kind": "api_outage", "run": x.upper(), x: own, y: other})
    out = {"items": [], "a": [], "b": []}
    for it in items:
        for z in ("a", "b"):
            lo, hi = spans[z]
            it[z] = _union((max(a, lo), min(b, hi)) for a, b in it[z])
        if it["a"] or it["b"]:
            out["items"].append(it)
    for z in ("a", "b"):
        out[z] = _union(iv for it in out["items"] for iv in it[z])
    return out


def _secs_in(ivs, p: str, wins) -> float:
    return sum(_seconds(a, b, wins)[p] for a, b in ivs) if p in _names(wins) else 0.0


def _excluded(p: str, ex: dict, wa, wb) -> dict:
    """Seconds of phase p each run lost, and why (per item; items may overlap,
    the totals are their union)."""
    why = []
    for it in ex["items"]:
        sa, sb = _secs_in(it["a"], p, wa), _secs_in(it["b"], p, wb)
        if sa or sb:
            why.append({"what": it["what"], "why": it["why"], "a_s": round(sa, 1), "b_s": round(sb, 1)})
    return {"a_s": round(_secs_in(ex["a"], p, wa), 1), "b_s": round(_secs_in(ex["b"], p, wb), 1),
            "why": why}


def _ex_text(e: dict) -> str:
    if not e["a_s"] and not e["b_s"]:
        return "excluded: none"
    return (f"excluded a {e['a_s']} s, b {e['b_s']} s: "
            + "; ".join(f"{w['what']} (a {w['a_s']} s, b {w['b_s']} s)" for w in e["why"]))


def raw_from_dir(d: str) -> dict:
    """One run's k6 calls and requests from its collected dir (run606's $OUT),
    and every customer stream the witness reads (`customers`)."""
    t0 = time.monotonic()
    progress(f"raw calls of {d}: reading its streams")
    o = k6eval.read_k6_out(os.path.join(d, "k6"), "k6")
    ob = k6eval.read_k6_out(os.path.join(d, "browser"), "browser")
    progress(f"raw calls of {d}: streams read ({time.monotonic() - t0:.1f} s)")
    return {"calls": calls(o), "requests": requests(o),
            "customers": {"k6load": request_spans(o), "browser": browser_request_spans(ob),
                          "browser_incomplete": browser_incomplete_spans(ob)}}


def _rate(reqs, ex) -> dict:
    starts = [a for a, _ in ex]
    kept = [f for t, f in reqs if not (ex and _excluded_at(ex, starts, t))]
    n, k = len(kept), sum(kept)
    return {"requests": n, "failed": k, "rate": round(k / n, 6) if n else None}


def pair(va: dict, vb: dict, *, replica: dict | None = None,
         expect_a: str | None = None, expect_b: str | None = None,
         completed: tuple[bool | None, bool | None] = (None, None), raw=(None, None),
         launch: str | None = None) -> dict:
    """The paired verdict: B's customer latency per phase against A's (module
    doc). FAIL when B restarted, whatever else; INVALID when the pair cannot be
    compared; FAIL when a cell is past its tolerance; INCONCLUSIVE when a cell
    cannot be decided on the jointly-Ready time. `completed`: whether each
    run's evaluate step ran (the launcher's reading of its run.log); None =
    not known. `raw`: each run's k6 calls and requests (raw_from_dir, or a
    function returning it), read only when some time is excluded."""
    va, vb = va or {}, vb or {}
    ra = (va.get("report") or {}).get("customer_latency")
    rb = (vb.get("report") or {}).get("customer_latency")
    rda, rdb = (ra or {}).get("readiness"), (rb or {}).get("readiness")
    dig = [((v.get("report") or {}).get("image_digest") or {}).get("expected") for v in (va, vb)]
    cand = _candidate(vb)
    gates = _gates(va, vb)
    void = {"a": _voiding(va, rda) + _gate_void(gates["a"]),
            "b": _voiding(vb, rdb, restarted=cand["restarted"]) + _gate_void(gates["b"])}
    validity = [
        _validity("runs_valid", not void["a"] and not void["b"], void,
                  "each run's own verdict carries no INVALID reason but a known restart and k6's "
                  "whole-run error rate (the pair judges those)",
                  "a run whose own measurement is INVALID (or that has no verdict) cannot be compared: "
                  + "; ".join(f"{x.upper()}: {r}" for x in ("a", "b") for r in void[x])),
        _validity("runs_completed", False not in completed,
                  {"a": completed[0], "b": completed[1]}, "both runs' evaluate step ran",
                  "a run failed as tooling before its evaluate step: its verdict is partial"),
        _validity("k6_reports", ra is not None and rb is not None,
                  {"a": ra is not None, "b": rb is not None}, "both verdicts carry customer_latency",
                  "a run without k6 has no customer calls"),
        _validity("images", None not in dig and dig[0] != dig[1]
                  and (expect_a is None or dig[0] == expect_a) and (expect_b is None or dig[1] == expect_b),
                  {"a": dig[0], "b": dig[1]}, "two different images, each the one its run was launched with",
                  "the pair is not the two images it was launched to compare"),
    ]
    # #1383 gap 7: create asks GKE for a minor and GKE picks the patch, per cluster; the two clusters of a pair
    # run the same control-plane and node versions (each run's gke-shape record), or the pair compares platforms
    from bench.gke import shape_versions
    gv = [shape_versions((v.get("report") or {}).get("cluster_shape")) for v in (va, vb)]
    validity.append(_validity(
        "gke_versions", None not in gv and gv[0] == gv[1], {"a": gv[0], "b": gv[1]},
        "both clusters run the same GKE control-plane and node versions (gke-shape, read back after create)",
        "the two clusters run different GKE versions, or a run's are unrecorded: the pair would compare two "
        "platforms, not only snowplow"))
    # run 26: a run that overrode its frontend (FRONTEND_TAG) says so in report.frontend_image; then
    # the pair compares snowplow only when both runs ran the SAME frontend, each its gate's MATCH
    fe = [(v.get("report") or {}).get("frontend_image") for v in (va, vb)]
    frontend = None
    if fe[0] is not None or fe[1] is not None:
        sig = [None if f is None else (f.get("override_tag"), f.get("expected")) for f in fe]
        validity.append(_validity(
            "frontends", None not in sig and sig[0] == sig[1] and all(f.get("result") == "MATCH" for f in fe),
            {"a": sig[0] and list(sig[0]), "b": sig[1] and list(sig[1])},
            "both runs ran one frontend (the same override tag and digest, each its gate's MATCH)",
            "the pair compares two frontends, or a frontend its gate did not see: only snowplow may differ"))

        def one(x, f):
            if f is None:
                return f"{x} the installer's pinned frontend (no override)"
            return (f"{x} frontend {f.get('override_tag')} (override), expected {f.get('expected')}, "
                    f"observed {', '.join(f.get('observed') or []) or 'none'} ({f.get('result')})")
        frontend = {"a": fe[0], "b": fe[1], "line": "INFO frontend: " + "; ".join(
            one(x, f) for x, f in (("A", fe[0]), ("B", fe[1])))}
    out = {"kind": "customer_latency_pair", "checks": [], "cells": [], "validity": validity,
           "method": {"block_s": BLOCK_S, "half_samples": HALF_SAMPLES, "half_seed": HALF_SEED,
                      "family_alpha": FAMILY_ALPHA,
                      "tolerance": "max(exp(z * sqrt(2) * A's half-sample sd), replica ratio); "
                                   "latency: B / A <= tolerance; req_s: B / A >= 1 / tolerance; a cell "
                                   "with no replica ratio PASSes inside the within-run bar and has no "
                                   "FAIL bar: past it INCONCLUSIVE (no between-run term measured)",
                      "ready_time": "cells over the time both runs' snowplow was Ready (each run's "
                                    "not-Ready stretches removed from both, by phase-relative time); "
                                    "PASS iff B / A * (within_kept / within) <= max(within, replica) with "
                                    "within from A's kept sd scaled to the phase's full length and capped "
                                    "at A's whole-phase sd; FAIL past max(within_kept, replica), within_kept "
                                    "from a t quantile on the kept block pairs - 1; INCONCLUSIVE between; "
                                    "B's stretches its sampler could not see (no restart signal): k6 is the "
                                    "witness",
                      "replica": (replica or {}).get("provenance"),
                      # run 24: where the between-run term comes from (the committed file, or an
                      # A/A pair of the same launch: replica_in_run)
                      "replica_source": _replica_source(replica, launch)}}
    out["replica_source"] = out["method"]["replica_source"]
    if frontend is not None:
        out["frontend"] = frontend
    # ── restarts: B's FAIL the pair; A's are recorded (module doc) ──
    rs = {x: ((rd or {}).get("restarts") or {}) for x, rd in (("a", rda), ("b", rdb))}
    out["restarts"] = rs
    # B's readiness record, or B's own restart check when the record is missing
    b_restart = cand["restarted"]
    lt = rs["b"].get("last_termination") or {}
    out["candidate_restarts"] = {
        "check": "customer_latency.pair.candidate_restarts", "value": cand["count"], "bar": "== 0",
        "result": "FAIL" if b_restart else "PASS",
        **({"why": f"B (the candidate) restarted {cand['count']}x during measure"
                   + (f": last {lt.get('reason')} (exit {lt.get('exit_code')}) at {lt.get('finished_at')}"
                      if lt else "")
                   + ("" if rs["b"].get("restarted") else " (seen by its own restart check; no readiness record)")
                   + "; any restart of the candidate FAILs the pair"}
           if b_restart else {})}
    if b_restart:
        out["checks"].append(out["candidate_restarts"])
    # B not Ready WITHOUT restarting FAILs the pair too (coordinator 2026-10-24):
    # its users saw errors; cutting its windows would hide that. Where snowplow
    # itself said so: as is; where only the sampler lacked a reply or a sample,
    # k6 is the witness (below, with B's own calls)
    nr = list(cand["not_ready"])
    bad: dict[str, list[str]] = {}
    raw_cache: dict = {}

    def get_raw(x):
        """A run's own k6 calls and requests, checked against its verdict (once)."""
        if x not in raw_cache:
            r, rw = (ra, raw[0]) if x == "a" else (rb, raw[1])
            rw = rw() if callable(rw) else rw
            cs = (rw or {}).get("calls") or []
            same = rw is not None and len(cs) == r.get("calls") and r.get("k6_span") == (
                [min(t for t, _ in cs), max(t for t, _ in cs)] if cs else None)
            validity.append(_validity(f"raw_calls[{x}]", same,
                                      {"raw": len(cs) if rw is not None else None, "verdict": r.get("calls")},
                                      "the run dir's k6 calls are the ones its verdict measured",
                                      "this run's own k6 calls are needed and not available"))
            raw_cache[x] = rw if same else None
        return raw_cache[x]
    notes = []
    src = out["replica_source"]
    if src["kind"] == "in_run" and not src["usable"]:
        notes.append(f"the in-run replica {src['pair']} could not be measured ({'; '.join(src['why'])}): no "
                     f"cell has a between-run term, so none can FAIL; past the within-run bar is INCONCLUSIVE")
    if rs["a"].get("restarted"):
        lta = rs["a"].get("last_termination") or {}
        notes.append(f"A (the baseline) restarted {rs['a'].get('count')}x during measure"
                     + (f" (last {lta.get('reason')}, exit {lta.get('exit_code')}, at {lta.get('finished_at')})"
                        if lta else "")
                     + ": recorded; its not-Ready time is excluded from both runs, it does not void the pair")
    if ra is not None and rb is not None:
        for x, rd in (("a", rda), ("b", rdb)):
            validity.append(_validity(f"readiness[{x}]", rd is not None and "excluded" in rd,
                                      rd is not None, "the run's report carries its readiness record",
                                      "without it the time snowplow was not Ready cannot be excluded"))
        # B's customers as the witness of every stretch of B's time nothing
        # else decides: a readiness gap (no restart signal: a gap past twice
        # the sampler's interval between two Ready samples, or no reply to
        # readyz) and B's own part of a control-plane outage. One judgement
        # (judge_stretch), one output (b_witnessed_ready), one validity
        # (readiness_known[b]): not served over the bar -> B was not Ready
        # (FAIL); served -> jointly-Ready time (its calls judged, its errors
        # counted), a NOTE; not one request in flight -> no witness (void),
        # except readyz's no reply, where both witnesses then say B was not
        # serving (FAIL). B's customers: k6load, the browser's COMPLETED
        # requests, and (#919 N7) the browser's requests that failed at the
        # network level or were never answered — k6's browser module emits no
        # duration for them (run 16 B: 99,504 browser_data_sent against 94,497
        # durations); browser.js's ledger does, and each is not served.
        # Run 16's B outage, by this definition: 10,035 k6load requests in
        # flight in its 63 s window, 48 failed (0.48 %) — plus the browser's.
        th = k6eval.K6_THRESHOLDS["max_k6_error_rate"]
        tmo = float((rdb or {}).get("probe_timeout_s") or load606.HTTP_TIMEOUT_S)
        stretches = [dict(e, parts=[(e["t0"], e["t1"])], note=f"B's readiness sampler: {e['seconds']} s ")
                     for e in cand["witness"]]
        cpo_vantage: list[dict] = []          # B's outage parts A's windows cover: cut from both runs
        cpo_a = ra.get("control_plane_outages") or []
        if rda is not None and rdb is not None:
            for o in rb.get("control_plane_outages") or []:
                text = (f"B's control plane did not answer for {o['seconds']} s from {o['t0']:.0f} to "
                        f"{o['t1']:.0f} ({o['source']})")
                vp = vantage_parts(o, cpo_a)
                cpo_vantage += [{"t0": x, "t1": y, "seconds": round(y - x, 1), "source": o["source"]}
                                for x, y in vp]
                own = b_only_parts(o, cpo_a)
                if vp:
                    notes.append(f"{text}: {round(sum(y - x for x, y in vp), 1)} s of it while A's did not answer "
                                 f"either (same wall-clock time) — the operator's vantage, excluded from both runs"
                                 + ("" if own else "; none of it B's alone"))
                if own:
                    stretches.append({"kind": "api_outage", "t0": o["t0"], "t1": o["t1"], "seconds": o["seconds"],
                                      "parts": own, "why": f"{text}; {round(sum(y - x for x, y in own), 1)} s of "
                                                           f"it B's alone",
                                      "note": ""})
        served, void = [], []
        if stretches:
            rwb = get_raw("b")
            for e in stretches:
                e = dict(e, parts=[[round(x, 1), round(y, 1)] for x, y in e["parts"]])
                if rwb is None:
                    void.append(dict(e, why=f"{e['why']}; B's own customer requests are not available "
                                            f"(raw_calls[b]): no witness"))
                    continue
                j = judge_stretch([tuple(x) for x in e["parts"]], rwb["customers"], tmo, th)
                e["k6"] = j["k6"]
                if j["verdict"] == "unpaired":
                    void.append(dict(e, why=f"{e['why']}; the duration and failed points of "
                                            f"{', '.join(j['k6']['unpaired'])} do not pair up: no witness"))
                    continue
                w = j["k6"]
                seen = witness_text(w, tmo)
                if j["verdict"] == "fail":
                    nr.append(dict(e, why=f"{e['why']}; {seen}: over the {th} bar, so B was not serving"))
                elif j["verdict"] == "served":
                    served.append(dict(e, why=f"{e['why']}; {seen}: within the {th} bar"))
                elif e["kind"] == "not_ready":
                    # readyz had no reply AND not one request in flight: both
                    # witnesses say B was not serving
                    nr.append(dict(e, why=f"{e['why']}; not one customer request in flight in it either: "
                                          f"B was not serving"))
                else:
                    void.append(dict(e, why=f"{e['why']}; not one customer request in it: no witness"))
        out["b_witnessed_ready"] = [{k: e[k] for k in ("t0", "t1", "seconds", "kind", "parts", "why", "k6")}
                                    for e in served]
        for e in served:
            notes.append(f"{e['note']}{e['why']} -> kept as jointly-Ready time (its calls judged, its errors "
                         f"counted)")
        # B's readiness unknown inside k6's span (no sample at an end of it, or a
        # stretch no customer request witnessed) voids: whether the candidate
        # was down there cannot be told, and cutting it would hide whatever
        # happened
        spb = rb.get("k6_span")
        unk = [e for e in (rdb or {}).get("excluded") or [] if e.get("kind") == "unknown"
               and (not spb or (e["t1"] > spb[0] and e["t0"] < spb[1]))] + void
        validity.append(_validity(
            "readiness_known[b]", not unk,
            {"seconds": round(sum(e["seconds"] for e in unk), 1),
             "stretches": [{k: e.get(k) for k in ("t0", "t1", "seconds", "kind", "parts", "why", "k6")}
                           for e in unk]} if unk else "known",
            "B's readiness known for all of k6's span (every stretch nothing else decides witnessed by B's "
            "customers)",
            "B's readiness is unknown for " + "; ".join(f"{e['seconds']} s ({e['why']})" for e in unk)
            + ": the candidate's not-Ready time cannot be told from its Ready time"))
        if rda is not None and rdb is not None:
            for o in cpo_a:
                notes.append(f"A's control plane did not answer for {o['seconds']} s during the measure "
                             f"({o['source']}): excluded from both runs, like an A restart")
            validity.append(_validity("restarts_placed[a]", not rs["a"].get("unlocated"),
                                      rs["a"].get("unlocated") or "every restart placed",
                                      "each of A's restarts placed in time by its readiness samples",
                                      "a restart of A whose time is unknown: its recovery cannot be excluded"))
        diff = sorted(k for k in set(ra["schedule"]) | set(rb["schedule"])
                      if ra["schedule"].get(k) != rb["schedule"].get(k))
        validity.append(_validity("schedules_match", not diff,
                                  {k: {"a": ra["schedule"].get(k), "b": rb["schedule"].get(k)}
                                   for k in diff} or "same",
                                  "the k6 config, CPU-profile plan, browser sessions and churn steps",
                                  f"{', '.join(diff)} differ: the comparison would measure the schedule"))
        for name, r in (("a", ra), ("b", rb)):
            last = max((w1 for n, _, w1 in r["windows"] if n.startswith("churn:")), default=None)
            span = r.get("k6_span")
            validity.append(_validity(
                f"customers_through_churn[{name}]", last is not None and span is not None and span[1] >= last,
                {"k6_last_call": span[1] if span else None, "last_churn_end": last},
                "k6's last call after the last churn step ended",
                "the customers stopped before the churn did: a churn step has no customer latency"))
        ga, gb = ra.get("gate_phases") or {}, rb.get("gate_phases") or {}
        pa, pb = ra.get("phases") or {}, rb.get("phases") or {}
        # ── the jointly-Ready time ──
        ex = {"items": [], "a": [], "b": []}
        if rda is not None and rdb is not None and ra.get("k6_span") and rb.get("k6_span"):
            kept_b = {(e["t0"], e["t1"]) for e in served if e["kind"] != "api_outage"}
            rb_cut = dict(rb, readiness=dict(rdb, excluded=[e for e in rdb.get("excluded") or []
                                                            if (e.get("t0"), e.get("t1")) not in kept_b]),
                          # of B's outages only the vantage's parts are cut; the rest
                          # k6 witnessed (served: kept) or decided (FAIL / void)
                          control_plane_outages=cpo_vantage)
            try:
                ex = joint_exclusion(ra, rb_cut)
            except KeyError as e:
                validity.append(_validity("ready_time_mapped", False, str(e), "each phase in both runs",
                                          f"phase {e} is missing in one run: not-Ready time cannot be mapped"))
        out["exclusion"] = {"a": ex["a"], "b": ex["b"],
                            "items": [{k: it[k] for k in ("what", "why", "a", "b")} for it in ex["items"]]}
        ka, kb, kpa, kpb = ga, gb, pa, pb               # nothing excluded: the runs' own stats
        sick, hs = [], {}
        rates = {x: {"requests": r["k6_errors"]["requests"], "failed": r["k6_errors"]["failed"],
                     "rate": r["k6_errors"]["rate"]} if r.get("k6_errors") else None
                 for x, r in (("a", ra), ("b", rb))}
        # #1774: each arm's own steady blocks its control-plane operations touched (steady_drops), dropped from
        # steady only, on top of the jointly-Ready exclusion; the rates, the outage view and the A-healthy
        # sensitivity stay on the jointly-Ready time
        drops = {x: steady_drops(r, gates[x]) for x, r in (("a", ra), ("b", rb))}
        ux = {x: _union(list(ex[x]) + drops[x]["intervals"]) for x in ("a", "b")}
        if ux["a"] or ux["b"]:
            got = {x: rw for x in ("a", "b") if (rw := get_raw(x)) is not None}
            if len(got) == 2:
                wa, wb = _wins(ra), _wins(rb)
                ka = phase_stats(got["a"]["calls"], pooled(wa), ux["a"])
                kb = phase_stats(got["b"]["calls"], pooled(wb), ux["b"])
                kpa = phase_stats(got["a"]["calls"], wa, ux["a"])
                kpb = phase_stats(got["b"]["calls"], wb, ux["b"])
                if ex["a"] or ex["b"]:
                    rates = {x: _rate(got[x]["requests"], ex[x]) for x in ("a", "b")}
                    # shown only: what B's customers saw while A was down (cut from both runs)
                    out["b_inside_a_outage"] = _b_inside_a_outage(ex, got["b"], rates["b"])
                # A-healthy sensitivity (shown only): every phase A restarted in
                # dropped whole from both runs, so a reader sees how much A's
                # pre-crash minutes (Ready, so kept) move the ratio
                sick = [n for n in _names(wa) if any(_secs_in(it["a"], n, wa) > 0 for it in ex["items"]
                                                     if it["run"] == "A" and it["kind"] == "restart")]
                if sick:
                    hx = {x: _union(list(ux[x]) + [iv for n in sick
                                                   for iv in _region(n, _wins(r), *r["k6_span"])])
                          for x, r in (("a", ra), ("b", rb))}
                    hs = {"pooled": (phase_stats(got["a"]["calls"], pooled(wa), hx["a"]),
                                     phase_stats(got["b"]["calls"], pooled(wb), hx["b"])),
                          "steps": (phase_stats(got["a"]["calls"], wa, hx["a"]),
                                    phase_stats(got["b"]["calls"], wb, hx["b"]))}
            else:
                ka = kb = kpa = kpb = None
                rates = {"a": None, "b": None}
        # ── k6 errors: B's over the jointly-Ready time void; A's reported ──
        th = k6eval.K6_THRESHOLDS["max_k6_error_rate"]
        rb_ = rates["b"]
        validity.append(_validity(
            "k6_error_rate[b]", rb_ is not None and rb_["rate"] is not None and rb_["rate"] <= th, rb_,
            f"<= {th} of B's k6 requests failed, inside the jointly-Ready time",
            "B's k6 requests failed beyond the bar while both runs were Ready: the load did not reach "
            "snowplow as scheduled" if rb_ and rb_["rate"] is not None else "B's error rate is unknown"))

        def summary_rate(v):
            return next((c.get("value") for c in v.get("validity") or [] if c.get("check") == ERROR_RATE_CHECK),
                        None)
        out["k6_error_rate"] = {x: {"jointly_ready": rates[x],
                                    "whole_run_stream": (r.get("k6_errors") if r else None),
                                    "whole_run_summary": summary_rate(v)}
                                for x, r, v in (("a", ra, va), ("b", rb, vb))}
        notes.append(f"A's k6 error rate: whole run {out['k6_error_rate']['a']['whole_run_summary']} "
                     f"(k6 summary), {(out['k6_error_rate']['a']['whole_run_stream'] or {}).get('rate')} "
                     f"(stream); jointly Ready {(rates['a'] or {}).get('rate')} — reported, never voids")
        for p in REQUIRED:
            if not (ga.get(p) or {}).get("n"):
                validity.append(_validity(f"judged[{p}]", False, 0, "> 0 k6 calls in A",
                                          f"A has no k6 call in {p}: the pair judges nothing there"))
        judged = [p for p in JUDGED if (ga.get(p) or {}).get("n")]
        cells = [(p, m) for p in judged for m in METRICS]
        z = NormalDist().inv_cdf(1 - FAMILY_ALPHA / len(cells)) if cells else None
        out["method"].update(cells=len(cells), z=round(z, 4) if z else None, judged=judged,
                             shown=list(SHOWN) + ["each churn step"],
                             no_replica=[f"{p}.{m}" for p, m in cells if _replica(replica, p, m) is None])
        wa, wb = pooled(_wins(ra)), pooled(_wins(rb))
        bad = {p: w for p, w in _invalid_phases(gates).items() if p in judged}
        # #1774: steady is INVALID only when what the arms' own drops left is too short for the bar
        short = _steady_short(drops, ka, kb) if ka is not None and STEADY in judged else []
        if short:
            bad[STEADY] = ["after each arm dropped the steady blocks its own operations touched, the clean "
                           "remainder is too short to compute the bar: " + "; ".join(short) + " ["
                           + " | ".join(_drop_text(x, drops[x]) for x in ("a", "b")) + "]"]
        # steady's excluded time: the jointly-Ready exclusion and each arm's own dropped blocks (one item per window)
        exs = {"items": list(ex["items"]) + [
                   {"what": f"{x.upper()} steady blocks of {w['operation']}",
                    "why": f"the {w['blocks']} steady block(s) overlapping {w['type']} [start, end + "
                           f"{drops[x]['settle_margin_s']:g} s settle margin] (#1774)",
                    "a": w["intervals"] if x == "a" else [], "b": w["intervals"] if x == "b" else []}
                   for x in ("a", "b") for w in drops[x]["windows"]],
               "a": ux["a"], "b": ux["b"]}
        for p in judged:
            if not (gb.get(p) or {}).get("n"):
                validity.append(_validity(f"measured[{p}]", False, 0, "> 0 k6 calls in B",
                                          f"B has no k6 call in {p}: the cell cannot be compared"))
                continue
            if ka is None:
                continue                              # raw_calls INVALID: nothing to compute on
            if p in bad:
                # #1710: an operation of either arm's cluster overlapped this phase: not a measurement of the
                # images; no PASS/FAIL, and it carries no check (the verdict is the judged cells')
                for m in METRICS:
                    why = f"{p} {m}: INVALID, GKE's control plane was operated on during this phase: " + "; ".join(bad[p])
                    out["cells"].append({"phase": p, "metric": m, "judged": True, "result": "INVALID",
                                         "why": why, "line": f"INVALID {why}"})
                continue
            e = _excluded(p, exs if p == STEADY else ex, wa, wb)
            for m in METRICS:
                c = _cell(p, m, ka.get(p), kb.get(p), z, replica, judged=True,
                          full_s=ga[p].get("seconds"), full_sd=(ga[p].get("half_sd") or {}).get(m),
                          excluded=e)
                if c is None:
                    kpa_, kpb_ = ka.get(p) or {}, kb.get(p) or {}
                    validity.append(_validity(f"spread[{p}].{m}", False,
                                              {"a": kpa_.get(m), "b": kpb_.get(m),
                                               "a_half_sd": (kpa_.get("half_sd") or {}).get(m),
                                               "replica": _replica(replica, p, m)},
                                              "finite positive A, B, A's half-sample sd >= 0, replica >= 1",
                                              f"{p} {m}: not a measurement, no tolerance can be derived"))
                    continue
                _a_healthy(c, sick, hs.get("pooled"), out, notes)
                out["cells"].append(c)
                out["checks"].append({
                    "check": f"customer_latency.pair[{p}].{m}",
                    "value": {"a": c["a"], "b": c["b"], "ratio": c["ratio"]},
                    "bar": f"ratio {c['bar']} (within {c['within']} from A's sd {c['a_half_sd']}; "
                           f"replica {c['replica']})",
                    "excluded": e,
                    "result": c["result"],
                    **({} if c["result"] == "PASS" else {"why": c["why"]})})
        dropped = bool(drops["a"]["windows"] or drops["b"]["windows"])
        if (bad or dropped) and ka is not None:
            left = [p for p in judged if p not in bad]
            if bad:
                validity.append(_validity(
                    "judged_cells", bool(left), {"judged": left, "invalid": sorted(bad)},
                    "at least one gate phase left to judge after the phases GKE's control-plane operations overlapped",
                    f"every gate phase ({', '.join(sorted(bad))}) is an INVALID cell: nothing is left to judge"))
            out["cluster_operations_gate"] = {
                "rule": "clusterops THE RULE (#1710): a gate cell is INVALID when either arm's operation window "
                        "[start, end + settle margin] overlaps the phase; the other cells are judged. Steady "
                        "(#1774) is the exception: each arm drops the 10-s latency blocks overlapping its OWN "
                        "operation windows [start, end + settle margin] and steady is judged on the blocks "
                        "left; it is INVALID only when an arm's clean remainder is too short to compute the bar",
                "settle_margin_s": next((g.get("settle_margin_s") for g in gates.values() if g), None),
                "invalid_cells": {p: bad[p] for p in sorted(bad)}, "judged_cells": left,
                "steady_dropped_windows": {
                    x: {k: drops[x][k] for k in ("windows", "blocks_total", "blocks_dropped", "settle_margin_s")}
                    for x in ("a", "b")},
                "a": gates["a"], "b": gates["b"]}
            if bad:
                notes.append("INVALID cells (GKE's control plane was operated on in a gate phase, "
                             + f"settle margin {out['cluster_operations_gate']['settle_margin_s']:g} s): "
                             + "; ".join(f"{p} [{' | '.join(w)}]" for p, w in sorted(bad.items()))
                             + f"; judged: {', '.join(left) or 'none'}")
            if dropped:
                notes.append("steady dropped windows (#1774; each arm's own operations, blocks of "
                             f"{BLOCK_S:g} s): " + " | ".join(_drop_text(x, drops[x]) for x in ("a", "b")))
        # shown, never judged: burst, and each churn step on its own
        if ka is not None:
            sw = [(p, ga, gb, ka, kb, wa, wb) for p in SHOWN] + [
                (p, pa, pb, kpa, kpb, _wins(ra), _wins(rb)) for p in pa if p.startswith("churn:")]
            for p, fa, fb, sa_all, sb_all, xa, xb in sw:
                if not (z and (fa.get(p) or {}).get("n") and (fb.get(p) or {}).get("n")):
                    continue
                e = _excluded(p, ex, xa, xb)
                for m in METRICS:
                    c = _cell(p, m, sa_all.get(p), sb_all.get(p), z, replica, judged=False,
                              full_s=fa[p].get("seconds"), full_sd=(fa[p].get("half_sd") or {}).get(m),
                              excluded=e)
                    if c is None:
                        # still the ratio when both values are measurements;
                        # no bar when A's spread is not (a short step)
                        a, b = (sa_all.get(p) or {}).get(m), (sb_all.get(p) or {}).get(m)
                        r = round(b / a, 4) if _measure(a) and _measure(b) else None
                        c = {"phase": p, "metric": m, "judged": False, "a": a, "b": b, "ratio": r,
                             "bar": "n/a", "within": None,
                             "a_half_sd": ((sa_all.get(p) or {}).get("half_sd") or {}).get(m),
                             "replica": _replica(replica, p, m), "result": "INFO", "excluded": e,
                             "line": f"INFO {p} {m}: B/A = {r} (n/a, not judged: no spread for A here; "
                                     f"a {a}, b {b}) | {_ex_text(e)}"}
                    _a_healthy(c, sick, hs.get("steps" if p.startswith("churn:") else "pooled"), out, notes)
                    out["cells"].append(c)
    b_not_ready = bool(nr)
    nr_s = round(sum(float(e.get("seconds") or 0) for e in nr), 1)
    out["candidate_not_ready"] = {
        "check": "customer_latency.pair.candidate_not_ready",
        "value": {"seconds": nr_s, "stretches": [{k: e.get(k) for k in ("t0", "t1", "seconds", "kind", "parts",
                                                                       "why", "k6")}
                                                 for e in nr]},
        "bar": "== 0 s", "result": "FAIL" if b_not_ready else "PASS",
        **({"why": f"B (the candidate) was not Ready without restarting: {len(nr)} stretch(es), {nr_s} s ("
                   + "; ".join(f"{e.get('seconds')} s: {e.get('why')}" for e in nr)
                   + "); its users saw it, so it FAILs the pair (its windows are not a way out)"}
           if b_not_ready else {})}
    if b_not_ready:
        out["checks"].append(out["candidate_not_ready"])
    b_fail = b_restart or b_not_ready
    out["notes"] = notes
    # (no judged cell at all is already INVALID: judged[storm] / judged[churn])
    results = [c["result"] for c in out["checks"]]
    out["verdict"] = ("FAIL" if b_fail else
                      "INVALID" if any(c["result"] == "FAIL" for c in validity) else
                      "FAIL" if "FAIL" in results else
                      INCONCLUSIVE if INCONCLUSIVE in results else
                      # #1710 (Diego's ruling on run 34): PASS needs EVERY gate phase valid in both arms; a gate
                      # phase GKE's operations made INVALID leaves the rest judged but the pair PARTIAL
                      PARTIAL if bad else "PASS")
    # Spot node pools (owner, 2026-12-19): a reclaimed node VOIDS the run. PRECEDENCE: INVALID over a FAIL when either
    # arm's own node check FAILed: a candidate restart there may be the node's, not the image's (its pod was REPLACED
    # with the node), and the baseline's cold node skews every comparison. Without a node_restarts FAIL, a candidate
    # restart FAILs the pair as before. The FAIL's own reasons are kept (fail_reasons).
    reclaimed = {x: _node_reclaimed(v) for x, v in (("A", va), ("B", vb))}
    if out["verdict"] == "FAIL" and any(reclaimed.values()):
        notes.append("PRECEDENCE: INVALID (a node of "
                     + " and ".join(f"{x}'s cluster" for x, r in reclaimed.items() if r)
                     + " was preempted or restarted during the run: " + "; ".join(
                         f"{x}: {r}" for x, rs in reclaimed.items() for r in rs)
                     + ") over FAIL: a reclaimed node voids the run, so the pair's FAIL does not stand as the "
                       "image's; the FAIL's own reasons are kept (fail_reasons)")
        out["verdict"] = "INVALID"
    if "cluster_operations_gate" in out:
        out["cluster_operations_gate"]["phase_results"] = {
            p: ({"validity": "INVALID", "result": "INVALID"} if p in bad else
                {"validity": "VALID", "result": _worst([c["result"] for c in out["checks"]
                                                        if c["check"].startswith(f"customer_latency.pair[{p}]")])})
            for p in judged}
    out["invalid_reasons"] = [f"{c['check']}: {c['why']}" for c in validity if c["result"] == "FAIL"]
    out["fail_reasons"] = [f"{c['check']}: {c['why']}" for c in out["checks"] if c["result"] == "FAIL"]
    # beside the verdict: both runs' per-phase reports, side by side
    for key in ("gate_phases", "phases"):
        out[key] = {p: {"a": ((ra or {}).get(key) or {}).get(p), "b": ((rb or {}).get(key) or {}).get(p)}
                    for p in dict.fromkeys(list((ra or {}).get(key) or {}) + list((rb or {}).get(key) or {}))}
    for k in ("refresher_completions", "snowplow_cpu", "clicks_vs_open_schedule", "readiness"):
        out[k] = {"a": (ra or {}).get(k), "b": (rb or {}).get(k)}
    return out


def _b_inside_a_outage(ex: dict, rawb: dict, ready_rate: dict | None) -> list[dict]:
    """Per window cut for A's not-Ready time: B's calls and errors there
    (shown, never judged), beside B's jointly-Ready error rate."""
    out = []
    for it in ex["items"]:
        if it["run"] != "A" or not it["b"]:
            continue
        ivs = it["b"]
        starts = [a for a, _ in ivs]
        ms = [v for t, v in rawb["calls"] if _excluded_at(ivs, starts, t)]
        req = [f for t, f in rawb["requests"] if _excluded_at(ivs, starts, t)]
        n, k = len(req), sum(req)
        row = {"what": it["what"], "b_s": round(sum(b - a for a, b in ivs), 1), "calls": len(ms),
               "p95_ms": round(_pct(ms, 95), 2) if ms else None, "p99_ms": round(_pct(ms, 99), 2) if ms else None,
               "requests": n, "failed": k, "error_rate": round(k / n, 6) if n else None,
               "b_jointly_ready_error_rate": (ready_rate or {}).get("rate")}
        row["line"] = (f"INFO B inside A's outage: {row['what']} ({row['b_s']} s of B's time): {row['calls']} calls, "
                       f"p95 {row['p95_ms']} ms, p99 {row['p99_ms']} ms, errors {k} of {n} ({row['error_rate']}); "
                       f"B's jointly-Ready error rate {row['b_jointly_ready_error_rate']} — shown, not judged")
        out.append(row)
    return out


def _a_healthy(c: dict, sick: list[str], stats, out: dict, notes: list[str]) -> None:
    """The cell's A-healthy sensitivity (shown, never judged): the same cell
    with every phase A restarted in dropped whole from both runs. A NOTE when
    B passes a judged cell that A restarted inside."""
    p, m = c["phase"], c["metric"]
    inside = [n for n in sick if n == p or (p == CHURN and n.startswith("churn:"))]
    if not inside:
        h = {"phases_dropped": [], "ratio": c.get("ratio"), "same_as_cell": True}
        line = f"INFO A-healthy {p} {m}: = the cell (A had no restart in {p})"
    else:
        sa, sb = ((stats or ({}, {}))[0].get(p) or {}), ((stats or ({}, {}))[1].get(p) or {})
        a, b = sa.get(m), sb.get(m)
        r = round(b / a, 4) if _measure(a) and _measure(b) else None
        h = {"phases_dropped": inside, "a": a, "b": b, "ratio": r, "a_kept_s": sa.get("seconds"),
             "b_kept_s": sb.get("seconds"), "same_as_cell": False}
        line = (f"INFO A-healthy {p} {m}: B/A = {r} without {', '.join(inside)} (A restarted there; "
                f"a {a}, b {b} on {sa.get('seconds')} s of A), vs {c.get('ratio')} in the cell; shown, not judged")
        if c["judged"] and c["result"] == "PASS":
            notes.append(f"B passes {p} {m} (B/A {c.get('ratio')}) while A restarted inside it "
                         f"({', '.join(inside)}): A's pre-crash minutes count as Ready there; "
                         f"A-healthy B/A = {r}")
    c["a_healthy"] = dict(h, line=line)
    out.setdefault("a_healthy_lines", []).append(line)


def _replica(replica, p, m):
    return (((replica or {}).get("phases") or {}).get(p) or {}).get(m)


def _cell(p, m, sa, sb, z, replica, *, judged, full_s=None, full_sd=None, excluded=None) -> dict | None:
    """One cell: B / A against max(within, replica), over the jointly-Ready
    time. None when A, B, A's sd or the replica is not a finite positive
    measurement (an A of 0, a negative p95, an infinite spread or replica
    would make the ratio or the bar meaningless: a +Inf spread passed
    anything).

    `full_s` / `full_sd`: the phase's seconds and A's half-sample sd with
    nothing excluded. When the kept sample is shorter:
      within_kept = exp(t sqrt2 sd_kept)            the kept sample's own
                    (t: Student's quantile at z's level, df = A's kept block
                    pairs - 1: the sd's own estimation error)
      within      = exp(z sqrt2 min(sd_kept sqrt(kept / full), full_sd))
      PASS iff B / A <= max(within, replica) / (within_kept / within)
      FAIL iff B / A >  max(within_kept, replica)
    and INCONCLUSIVE between (req/s mirrored). The 1/sqrt(n) scaling holds
    only on average, so it is capped at A's whole-phase sd; and the kept
    sample's extra spread is charged against the whole tolerance, replica
    included. So with less data PASS is never easier than on the full phase
    (and strictly harder whenever the kept spread is > 0), FAIL keeps the
    kept sample's own false-FAIL control, and with nothing excluded both bars
    are the one bar of before. A kept sample with no calls, or no spread
    left, is INCONCLUSIVE.

    No replica for the cell (#1053; steady: runs 12/13 had no steady phase):
    the PASS bar is the within-run one (the replica credits nothing), and
    there is no FAIL bar — past the PASS bar is INCONCLUSIVE with that
    reason, whatever the ratio, until a replica for the cell exists."""
    e = excluded or {"a_s": 0.0, "b_s": 0.0, "why": []}
    sa, sb = sa or {}, sb or {}
    sd, a, b, rp = (sa.get("half_sd") or {}).get(m), sa.get(m), sb.get(m), _replica(replica, p, m)
    kept = sa.get("seconds") if sa else 0.0          # no stats left: every second excluded
    shrunk = full_s is not None and kept is not None and kept < full_s
    base = {"phase": p, "metric": m, "judged": judged, "a": a, "b": b, "a_half_sd": sd, "replica": rp,
            "kept_s": kept, "full_s": full_s, "excluded": e}
    if shrunk and (not sa.get("n") or not sb.get("n") or (sd is None and _measure(a) and _measure(b))):
        result = INCONCLUSIVE if judged else "INFO"
        r = round(b / a, 4) if _measure(a) and _measure(b) else None
        why = (f"{p} {m}: too little jointly-Ready time ({kept} of {full_s} s of A's) — "
               + ("no k6 call left in a run" if not sa.get("n") or not sb.get("n")
                  else "too few blocks left for A's spread"))
        return {**base, "ratio": r, "bar": "n/a", "fail_bar": "n/a", "within": None, "result": result,
                "why": why, "line": f"{result} {why}; B/A = {r} | {_ex_text(e)}"}
    if not (_measure(a) and _measure(b) and (_measure(sd) or sd == 0)
            and (rp is None or (_measure(rp) and rp >= 1))):
        return None
    # the kept sample's own bar: its sd is itself an estimate from few block
    # pairs, so a t quantile (df = pairs - 1) at z's level, not z; nothing
    # excluded keeps z (the bar of before)
    q, df = z, None
    if shrunk:
        df = (sa.get("blocks") or 0) // 2 - 1
        if df < 1:
            result = INCONCLUSIVE if judged else "INFO"
            r = round(b / a, 4)
            why = f"{p} {m}: too little jointly-Ready time ({kept} of {full_s} s of A's) — too few blocks for A's spread"
            return {**base, "ratio": r, "bar": "n/a", "fail_bar": "n/a", "within": None, "result": result,
                    "why": why, "line": f"{result} {why}; B/A = {r} | {_ex_text(e)}"}
        q = t_quantile(NormalDist().cdf(z), df)
    within_kept = math.exp(q * math.sqrt(2) * sd)
    sd_pass, capped = sd, False
    if shrunk:
        # the 1/sqrt(n) law is right only on average: never looser than A's
        # own whole-phase spread (a calm part cut, a volatile part kept)
        sd_pass = sd * math.sqrt(kept / full_s)
        if (_measure(full_sd) or full_sd == 0) and full_sd < sd_pass:
            sd_pass, capped = full_sd, True
    within = math.exp(z * math.sqrt(2) * sd_pass)
    # the kept sample's extra spread is charged against the WHOLE tolerance,
    # replica included: with less data PASS only gets harder (1 with nothing cut)
    extra = within_kept / within
    # PASS: the between-run term only ever widens the tolerance, so a ratio
    # inside the within-run bar passes whatever that term is — a missing
    # replica credits nothing (1.0). FAIL: past the tolerance INCLUDING the
    # between-run term; with no replica for the cell that term is unmeasured
    # (#1053: A's within-run spread, at any block length, cannot see a
    # cluster's constant offset), so no FAIL bar exists: past the PASS bar
    # is INCONCLUSIVE, never FAIL, never PASS
    tol = max(within, rp or 1.0) / extra
    tol_fail = None if rp is None else max(within_kept, rp)
    lower = m in LOWER_IS_WORSE
    bar = round(1 / tol, 4) if lower else round(tol, 4)
    fail_bar = None if tol_fail is None else round(1 / tol_fail, 4) if lower else round(tol_fail, 4)
    ratio = round(b / a, 4)
    past_pass = ratio < bar if lower else ratio > bar
    past_fail = fail_bar is not None and (ratio < fail_bar if lower else ratio > fail_bar)
    res = "PASS" if not past_pass else "FAIL" if past_fail else INCONCLUSIVE
    result = res if judged else "INFO"
    op = ">=" if lower else "<="
    by = "replica" if rp and rp >= within else ("A's whole-phase sd" if capped else "A's sd scaled to full length")
    by_fail = ("no between-run replica: no FAIL bar" if rp is None else
               "replica" if rp >= within_kept else "the kept sample's sd")
    short = (f"; on {kept} of {full_s} s jointly Ready: PASS {op} {bar} = {by} bar "
             f"{round(max(within, rp or 1.0), 4)} less the kept sample's extra spread x{round(extra, 4)}, "
             f"FAIL past {fail_bar} ({by_fail}; t {round(q, 3)} on {df} df)" if shrunk else "")
    why = (f"{p} {m}: B is {ratio}x A, beyond the spread ({op} {fail_bar})" if res == "FAIL" else
           f"{p} {m}: B is {ratio}x A, past the within-run bar {op} {bar}, and there is no between-run "
           f"replica for {p} {m}: A's within-run spread is only sampling noise, so code cannot be told from "
           f"the cluster-to-cluster spread; not judged until an A/A calibration measures that spread "
           f"(`custlat replica` of two runs of one image on this schedule)"
           if res == INCONCLUSIVE and rp is None else
           f"{p} {m}: B is {ratio}x A, between the PASS bar {bar} and the FAIL bar {fail_bar}: "
           f"the shortened jointly-Ready time decides it" if res == INCONCLUSIVE else None)
    return {**base, "ratio": ratio, "bar": f"{op} {bar}",
            "fail_bar": f"{op} {fail_bar}" if fail_bar is not None else "n/a (no between-run replica)",
            "within": round(within, 4), "within_kept": round(within_kept, 4), "extra_spread": round(extra, 4),
            "kept_quantile": {"t": round(q, 4), "df": df} if shrunk else {"z": round(q, 4)},
            "pass_bar_from": by if shrunk else ("replica" if rp and rp >= within else "A's sd"),
            "fail_bar_from": by_fail if shrunk or rp is None else ("replica" if rp >= within else "A's sd"),
            "result": result, "why": why,
            "line": f"{result} {p} {m}: B/A = {ratio} ({op} {bar}"
                    f"{'' if judged else ', not judged'}; a {a}, b {b}; within {round(within, 4)}, "
                    f"replica {rp}{short}) | {_ex_text(e)}"}


def replica_ratios(r1: dict, r2: dict, provenance: dict) -> dict:
    """The replica file: per gate phase both reports measured, |log| ratio
    per metric (either direction: the spread's size)."""
    phases = {}
    for p, s1 in r1["gate_phases"].items():
        s2 = r2["gate_phases"].get(p)
        if not (s1.get("n") and s2 and s2.get("n")):
            continue
        phases[p] = {m: round(math.exp(abs(math.log(s1[m] / s2[m]))), 4)
                     for m in METRICS if s1.get(m) and s2.get(m)}
    return {"schema": "customer_latency_replica/1", "provenance": provenance, "phases": phases}


def _replica_source(replica: dict | None, launch: str | None = None) -> dict:
    """Run 24: where the pair's between-run term comes from, said in the verdict: none, the
    committed replica file (runs 12/13), or an A/A pair's replica (replica_in_run: `custlat
    replica --in-run`). The A/A replica is "measured in this launch" only when the launch id it
    recorded is `launch`, the pair's own (run606_pair.sh passes its PAIR_RUN_ID to both); any
    other replica (another launch's, one that recorded no launch id, or a pair judged with no
    --launch, e.g. run 23's N1:N2 re-judged against run 24's replica) is said to come from
    another launch, with its own run dirs."""
    if replica is None:
        return {"kind": "none", "usable": False, "why": ["no replica was given"],
                "line": "INFO replica: none given: no cell has a between-run term"}
    ir = replica.get("in_run")
    phases = sorted(replica.get("phases") or {})
    if ir is None:
        dirs = [p.get("dir") for p in replica.get("provenance") or [] if isinstance(p, dict)]
        return {"kind": "file", "usable": True, "phases": phases, "dirs": dirs,
                "line": f"INFO replica: the committed file ({', '.join(str(d) for d in dirs)}), "
                        f"phases {', '.join(phases) or 'none'}"}
    ok = ir.get("usable") is True
    terms = "; ".join(f"{p} " + ", ".join(f"{m} {v}" for m, v in sorted((replica["phases"][p] or {}).items()))
                      for p in phases)
    rl = ir.get("launch")
    same = launch is not None and rl is not None and rl == launch
    dirs = [p.get("dir") for p in replica.get("provenance") or [] if isinstance(p, dict)]
    origin = (f"measured in this launch ({launch})" if same else
              f"from another launch ({rl or 'its launch not recorded'}), runs {', '.join(str(d) for d in dirs)}")
    return {"kind": "in_run", "usable": ok, "pair": ir.get("pair"), "image_digest": ir.get("image_digest"),
            "phases": phases, "why": list(ir.get("why") or []), "launch": rl, "same_launch": same, "dirs": dirs,
            "line": (f"INFO replica: in-run A/A pair {ir.get('pair')} ({ir.get('image_digest')}), {origin}: "
                     f"{terms or 'no phase both arms measured'}" if ok else
                     f"INFO replica: in-run A/A pair {ir.get('pair')} ({origin}) NOT measured ("
                     f"{'; '.join(ir.get('why') or [])}): no cell has a between-run term")}


IMAGE_DIGEST_CHECK = "snowplow.image_digest"


def replica_in_run(dirs: tuple[str, str], label: str, digest: str,
                   completed: tuple[bool | None, bool | None] = (None, None), launch: str | None = None) -> dict:
    """Run 24: the replica of an A/A pair run in the SAME launch as the pairs it calibrates (two
    clusters, one image), so their between-run term is measured on this schedule, steady included.

    The ratios are replica_ratios over report_from_dir of each run dir: exactly `custlat replica`,
    the code that wrote customer_latency_replica_runs12_13.json (per gate phase both runs
    measured, exp(|log(run 1 / run 2)|) per metric, over each run's whole phase). Nothing new is
    computed.

    What the launch declared is checked before the ratios count. Each failure is said, and the
    replica then holds no phase: no cell of the pairs it calibrates has a between-run term, so
    none can FAIL (custlat's no-replica rule, #1053):
      - both runs' evaluate step ran (`completed`);
      - both ran `digest`: each verdict's expected image digest is it and its own
        snowplow.image_digest check PASSed (the pods ran that image);
      - neither run's own verdict is INVALID (any reason: no pair judges a replica arm's k6
        errors or restarts for it), and neither snowplow restarted nor was not Ready during the
        measure (_candidate, as for a pair's candidate: snowplow said not Ready, or did not answer
        readyz): the ratios are over whole phases, so a recovery would be measured as if it were
        the cluster-to-cluster spread. A readiness-sampler gap between two Ready samples with no
        restart signal is noted, not disqualifying (in_run.notes)."""
    provs = [_provenance(d) for d in dirs]
    why: list[str] = []
    notes: list[str] = []
    verdicts: list = []
    for d, c, pv, x in zip(dirs, completed, provs, ("1st", "2nd"), strict=True):
        try:
            with open(os.path.join(d, "verdict.json")) as fh:
                v = json.load(fh)
        except (OSError, ValueError):
            v = None
        verdicts.append(v)
        name = pv.get("dir")
        if c is not True:
            why.append(f"{x} run ({name}): its evaluate step did not run" if c is False else
                       f"{x} run ({name}): whether its evaluate step ran is not known")
        if not isinstance(v, dict):
            why.append(f"{x} run ({name}): no readable verdict.json")
            continue
        if pv.get("image_digest") != digest:
            why.append(f"{x} run ({name}): its verdict expected {pv.get('image_digest')}, the A/A pair "
                       f"declares {digest}")
        dc = next((ck for ck in v.get("validity") or [] if ck.get("check") == IMAGE_DIGEST_CHECK), None)
        if (dc or {}).get("result") != "PASS":
            why.append(f"{x} run ({name}): its own {IMAGE_DIGEST_CHECK} check is "
                       f"{(dc or {}).get('result') or 'missing'}: which image ran is not proven")
        if v.get("verdict") not in COMPARABLE_VERDICTS:
            fails = [f"{ck.get('check')}: {ck.get('why') or ck.get('value')}" for ck in v.get("validity") or []
                     if ck.get("result") == "FAIL"]
            why.append(f"{x} run ({name}): its own verdict is {v.get('verdict')!r}"
                       + (f" ({'; '.join(fails)})" if fails else "") + ": its measurement cannot calibrate")
        cand = _candidate(v)
        if cand["restarted"]:
            why.append(f"{x} run ({name}): snowplow restarted {cand['count']}x during the measure")
        # not Ready: snowplow said so, or did not answer readyz at all; a sampler gap between two
        # Ready samples with no restart signal is the sampler's, said but not disqualifying
        gone = cand["not_ready"] + [e for e in cand["witness"] if e.get("kind") == "not_ready"]
        if gone:
            why.append(f"{x} run ({name}): snowplow was not Ready (or did not answer readyz) for "
                       f"{round(sum(float(e.get('seconds') or 0) for e in gone), 1)} s during the measure")
        gaps = [e for e in cand["witness"] if e.get("kind") == "gap"]
        if gaps:
            notes.append(f"{x} run ({name}): its readiness sampler saw nothing for "
                         f"{round(sum(float(e.get('seconds') or 0) for e in gaps), 1)} s between Ready samples "
                         f"(no restart signal)")
    # the arms' snowplow env, compared AFTER the measure from each run's recorded reading (no run waits for
    # another before its load: the owner's ruling, 2026-11-16): a key no run declared that differs disqualifies
    from bench import snowplow_env
    labs = tuple(label.split(":", 1)) if label and ":" in label else ("1st", "2nd")
    try:
        diffs = snowplow_env.agreement(*(snowplow_env._sec(v) for v in verdicts), labs)
    except Exception as e:  # noqa: BLE001 — #1494 (1): a comparison that raised fails closed: no calibration
        diffs = [f"they could not be compared ({type(e).__name__}: {e}): whether a key no run declared differs "
                 f"is UNKNOWN"]
    for d_ in diffs:
        why.append(f"the two runs' snowplow env, compared after the measure: {d_}")
    if provs[0].get("image_digest") != provs[1].get("image_digest"):
        why.append(f"the two runs ran different images ({provs[0].get('image_digest')} vs "
                   f"{provs[1].get('image_digest')}): not an A/A pair")
    out = {"schema": "customer_latency_replica/1", "provenance": provs, "phases": {}}
    if not why:
        try:
            out = replica_ratios(report_from_dir(dirs[0]), report_from_dir(dirs[1]), provs)
        except Exception as e:  # noqa: BLE001 — an unmeasurable replica is said, never a crash
            why.append(f"the replica ratios could not be computed: {type(e).__name__}: {e}")
    out["in_run"] = {"pair": label, "image_digest": digest, "usable": not why, "why": why, "notes": notes,
                     "method": "custlat.replica_ratios(report_from_dir(run 1), report_from_dir(run 2)), "
                               "as `custlat replica` wrote customer_latency_replica_runs12_13.json: per gate "
                               "phase both runs measured, exp(|log(run 1 / run 2)|) per metric"}
    # the launch that measured it (run606_pair.sh's PAIR_RUN_ID): a pair says "measured in this
    # launch" only when its own --launch is this one (_replica_source)
    out["in_run"]["launch"] = launch
    out["in_run"]["line"] = _replica_source(out, launch)["line"]
    return out


def load_replica(path: str) -> dict:
    with open(path) as fh:
        r = json.load(fh)
    if r.get("schema") != "customer_latency_replica/1":
        raise ValueError(f"{path}: not a customer_latency_replica/1 file")
    return r


def report_from_dir(d: str) -> dict:
    """A collected run directory's report (run606's $OUT layout)."""
    t0 = time.monotonic()
    progress(f"report of {d}: reading its streams")

    def jsonl(pattern):
        out = []
        for p in sorted(glob.glob(os.path.join(d, pattern))):
            out += load606._read_jsonl(p)
        return out
    mem = [r for r in jsonl("mem-*.jsonl") if r.get("kind") in
           ("mem_start", "mem", "heap_profile", "cpu_profile", "mem_end")]
    fr = jsonl("fresh-*.jsonl")
    tops = [r for r in jsonl("top.jsonl") if r.get("kind") == "top"]
    k6o = k6eval.read_k6_out(os.path.join(d, "k6"), "k6")
    bo = k6eval.read_k6_out(os.path.join(d, "browser"), "browser")
    progress(f"report of {d}: streams read ({time.monotonic() - t0:.1f} s)")
    out = report(k6o, bo, mem, [r for r in fr if r.get("kind") == "fresh"],
                 [r for r in fr if r.get("kind") == "churn"], tops,
                 [r for r in jsonl("pod-*.jsonl") if r.get("kind") == "snowplow_pod"])
    progress(f"report of {d}: done ({time.monotonic() - t0:.1f} s)")
    return out


def _sha256(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _provenance(d: str) -> dict:
    v = {}
    try:
        with open(os.path.join(d, "verdict.json")) as fh:
            v = json.load(fh)
    except (OSError, ValueError):
        pass
    k6s = os.path.join(d, "k6", "k6.json.gz")
    return {"dir": os.path.basename(os.path.normpath(d)), "verdict": v.get("verdict"),
            "image_digest": ((v.get("report") or {}).get("image_digest") or {}).get("expected"),
            "k6_stream_sha256": _sha256(k6s) if os.path.exists(k6s) else None}


def refresher_tiers_pair(va: dict | None, vb: dict | None, labels: tuple[str, str] = ("A", "B")) -> dict:
    """#1085, report only: each run's refresher_tiers_report_only (bench/load606.py), side by side,
    and its lines prefixed with the run's own label and role (run606_pair.sh passes each run's
    label: "N (baseline)", "C (candidate)"). A verdict without the section (an evaluate before
    it) says so, never reads as zero."""
    out: dict = {"lines": []}
    for x, v in (("a", va), ("b", vb)):
        role = f"{labels[0]} (baseline)" if x == "a" else f"{labels[1]} (candidate)"
        r = ((v or {}).get("report") or {}).get("refresher_tiers_report_only")
        out[x] = r if r is not None else _unmeasured_section()
        out["lines"] += ([f"refresher tiers, {role}: {ln}" for ln in r.get("lines") or []] if r is not None else
                         [f"refresher tiers, {role}: UNMEASURED ({out[x]['why']})"])
    return out


def info_lines_pair(va: dict | None, vb: dict | None, section: str, missing: str,
                    labels: tuple[str, str] = ("A", "B")) -> dict:
    """Run 23, INFO only: each run's report section `section` (its `lines`), prefixed with the run's
    label and role, per arm. A verdict without the section (an evaluate before it) says so with
    `missing` as its state (UNKNOWN, ABSENT), never as off or 0."""
    out: dict = {"result": "INFO", "lines": []}
    for x, v in (("a", va), ("b", vb)):
        role = f"{labels[0]} (baseline)" if x == "a" else f"{labels[1]} (candidate)"
        out[x], lines = arm_info_lines(v, section, missing, role)
        out["lines"] += lines
    return out


def arm_info_lines(v: dict | None, section: str, missing: str, role: str) -> tuple[dict, list[str]]:
    """One run's report section `section` and its lines prefixed with `role` (info_lines_pair; the
    launcher's A/A replica arms, run 24). Absent: `missing` with why, never off or 0."""
    r = ((v or {}).get("report") or {}).get(section)
    if r is None:
        r = {"state": missing, "why": f"the run's verdict.json has no {section} (an evaluate that predates the section)"}
        return r, [f"{role}: INFO {section}: {missing} ({r['why']})"]
    return r, [f"{role}: {ln}" for ln in r.get("lines") or []]


#: the per-arm report-only sections a paired verdict shows (each with the state a verdict that
#: predates it reads as): run 23's tracing and egress reuse; run 24's node CPU platforms, Go runtime
#: settings and k6 calls per user bucket; snowplow #1284's resolve memo lookups and would-joins
INFO_SECTIONS = (("tracing_report_only", "UNKNOWN"), ("egress_connections_report_only", "ABSENT"),
                 ("nodes_report_only", "UNKNOWN"), ("go_runtime_report_only", "UNKNOWN"),
                 ("user_buckets_report_only", "ABSENT"), ("resolve_memo_report_only", "ABSENT"))


def _verdict_of(d: str) -> dict | None:
    """A collected run directory's verdict.json; None when it cannot be read."""
    try:
        with open(os.path.join(d, "verdict.json")) as fh:
            v = json.load(fh)
    except (OSError, ValueError):
        return None
    return v if isinstance(v, dict) else None


def arms_pair(va: dict | None, vb: dict | None, labels: tuple[str, str], not_comparable: str = "") -> dict:
    """INFO only: what the two runs differ in (bench/snowplow_env.py pair): image, declared snowplow
    env, both, neither. A failure of the comparison reads as unknown."""
    from bench import snowplow_env
    try:
        return snowplow_env.pair(va, vb, labels, not_comparable or "")
    except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
        return {"result": "INFO", "error": f"{type(e).__name__}: {e}",
                "lines": [f"INFO arms: what they differ in is UNKNOWN: the comparison failed: {type(e).__name__}: {e}"]}


def boot_window_pair(va: dict | None, vb: dict | None, labels: tuple[str, str]) -> dict:
    """#1494 (4), INFO only: each arm's boot-window overlap per phase (bench/bootwindow.py pair_overlap). A failure
    of the comparison reads as unknown, never as "not overlapped"."""
    from bench import bootwindow
    try:
        return bootwindow.pair_overlap(va, vb, labels)
    except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
        return {"result": "INFO", "error": f"{type(e).__name__}: {e}", "gate_marked": {},
                "lines": [f"INFO boot window overlap: UNKNOWN: the comparison failed: {type(e).__name__}: {e}"]}


def cluster_operations_pair(va: dict | None, vb: dict | None, labels: tuple[str, str]) -> dict:
    """#1422, INFO only: the two runs' cluster_operations_report_only (bench/clusterops.py) per measured
    phase, and the phases ONE arm measured under a cluster operation and the other did not. A failure
    of the comparison reads as unknown, never as symmetric."""
    from bench import clusterops
    try:
        return clusterops.pair(va, vb, labels)
    except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
        why = f"the comparison failed: {type(e).__name__}: {e}"
        return {"result": "INFO", "error": why, "phases": [], "asymmetric": [], "unknown": [],
                "lines": [f"INFO cluster operations: whether the arms differ is UNKNOWN: {why}"]}


def _unmeasured_section() -> dict:
    return {"status": "UNMEASURED",
            "why": "the run's verdict.json has no refresher_tiers_report_only (an evaluate before #1085's report)"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="custlat")
    sub = ap.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("pair", help="the paired verdict of two runs' verdict.json (A baseline, B candidate)")
    pr.add_argument("--a", required=True, help="A's verdict.json (the baseline image)")
    pr.add_argument("--b", required=True, help="B's verdict.json (the candidate image)")
    pr.add_argument("--replica", default=None, help="a customer_latency_replica/1 file")
    pr.add_argument("--expect-a", default=None, help="A's EXPECTED_IMAGE_DIGEST")
    pr.add_argument("--expect-b", default=None, help="B's EXPECTED_IMAGE_DIGEST")
    pr.add_argument("--record", default=None,
                    help="#1656: the launch's record (pair.json / single.json): names a CANDIDATE arm's PRs and commit")
    pr.add_argument("--launch", default=None,
                    help="this pair's launch id (run606_pair.sh's PAIR_RUN_ID): an in-run replica is "
                         "'measured in this launch' only when it recorded the same id")
    for x in ("a", "b"):
        pr.add_argument(f"--{x}-label", default=x.upper(),
                        help=f"{x.upper()}'s run label, which its report-only lines name (run606_pair.sh's RUNS)")
        pr.add_argument(f"--completed-{x}", type=int, choices=(0, 1), default=None,
                        help=f"1 when {x.upper()}'s evaluate step ran (run606 logged 'run complete')")
        pr.add_argument(f"--{x}-dir", default=None,
                        help=f"{x.upper()}'s collected run dir (its k6/ stream: read when not-Ready time "
                             f"is excluded); default: the directory of --{x}")
    rp = sub.add_parser("replica", help="the replica ratios of two collected run dirs")
    for sp in (pr, rp):
        sp.add_argument("--not-comparable", default="",
                        help="the launch's own statement of what its results are not comparable with, and why "
                             "(run606_pair.sh's NOT_COMPARABLE_WITH); said in the report as given")
    rp.add_argument("dirs", nargs=2)
    rp.add_argument("--in-run", default=None, metavar="L1:L2",
                    help="run 24: the two dirs are an A/A pair of this launch (labels L1:L2), checked "
                         "(replica_in_run) before its ratios count")
    rp.add_argument("--expect-digest", default=None, help="--in-run: the one image both runs were launched with")
    rp.add_argument("--completed", type=int, nargs=2, choices=(0, 1), default=None,
                    help="--in-run: 1 when each run's evaluate step ran")
    rp.add_argument("--launch", default=None, help="--in-run: the launch id that measured it (PAIR_RUN_ID)")
    a = ap.parse_args(argv)
    if a.cmd == "replica":
        if a.in_run is not None:
            if not a.expect_digest:
                ap.error("replica --in-run needs --expect-digest")
            done = (None, None) if a.completed is None else (bool(a.completed[0]), bool(a.completed[1]))
            out = replica_in_run((a.dirs[0], a.dirs[1]), a.in_run, a.expect_digest, done, launch=a.launch)
        else:
            out = replica_ratios(report_from_dir(a.dirs[0]), report_from_dir(a.dirs[1]),
                                 [_provenance(d) for d in a.dirs])
        if a.in_run is not None:
            out["arms"] = arms_pair(*(_verdict_of(d) for d in a.dirs),
                                    tuple(f"{x} (replica arm)" for x in a.in_run.split(":", 1)), a.not_comparable)
            # #1422: the two arms' cluster operations per phase, side by side: a replica whose one arm
            # measured a phase under a cluster operation and whose other did not says so
            out["cluster_operations_report_only"] = cluster_operations_pair(
                *(_verdict_of(d) for d in a.dirs), tuple(f"{x} (replica arm)" for x in a.in_run.split(":", 1)))
            out["boot_window_overlap_report_only"] = boot_window_pair(
                *(_verdict_of(d) for d in a.dirs), tuple(f"{x} (replica arm)" for x in a.in_run.split(":", 1)))
        json.dump(out, sys.stdout, indent=1, sort_keys=True)
        print()
        return 0

    def load(p):
        try:
            with open(p) as fh:
                return json.load(fh)
        except (OSError, ValueError):
            return None          # pair() makes it INVALID, with the reason
    done = tuple(None if c is None else bool(c) for c in (a.completed_a, a.completed_b))
    dirs = [d or os.path.dirname(os.path.abspath(v)) for d, v in ((a.a_dir, a.a), (a.b_dir, a.b))]
    va, vb = load(a.a), load(a.b)
    t0 = time.monotonic()
    progress(f"pair {a.a_label} vs {a.b_label}: judging {a.a} against {a.b}")
    try:
        out = pair(va, vb, replica=load_replica(a.replica) if a.replica else None,
                   expect_a=a.expect_a, expect_b=a.expect_b, completed=done, launch=a.launch,
                   raw=tuple((lambda d=d: raw_from_dir(d)) for d in dirs))
    except Exception as e:  # noqa: BLE001 — a crash must read INVALID, never exit 1 = FAIL
        out = {"kind": "customer_latency_pair", "verdict": "INVALID", "checks": [], "cells": [],
               "invalid_reasons": [f"the paired verdict could not be computed: {type(e).__name__}: {e}"]}
        # ... unless the candidate restarted or was not Ready: that FAILs the pair,
        # never hidden (_candidate reads a malformed record without raising)
        cand = _candidate(vb)
        if cand["restarted"] or cand["not_ready"]:
            out["verdict"] = "FAIL"
            out["fail_reasons"] = ([f"customer_latency.pair.candidate_restarts: B (the candidate) restarted "
                                    f"{cand['count']}x during measure"] if cand["restarted"] else []) + (
                [f"customer_latency.pair.candidate_not_ready: B (the candidate) was not Ready for "
                 f"{cand['not_ready_s']} s without restarting"] if cand["not_ready"] else [])
    progress(f"pair {a.a_label} vs {a.b_label}: {out.get('verdict')} ({time.monotonic() - t0:.1f} s)")
    # #922 F3: the acceptance figures as B/A ratios, report only
    try:
        from bench import figures
        out["acceptance_ratios_report_only"] = figures.ratios(va, vb)
    except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
        out["acceptance_ratios_report_only"] = {"error": f"{type(e).__name__}: {e}"}
    try:
        out["refresher_tiers_report_only"] = refresher_tiers_pair(va, vb, (a.a_label, a.b_label))
    except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
        out["refresher_tiers_report_only"] = {"error": f"{type(e).__name__}: {e}",
                                              "lines": [f"refresher tiers: report failed: {type(e).__name__}: {e}"]}
    # run 23: was each image tracing (bench/tracing.py), and its connection reuse per egress (#1189)
    # run 24: each arm's node CPU platforms, snowplow's Go runtime settings, k6's calls per user bucket
    for section, missing in INFO_SECTIONS:
        try:
            out[section] = info_lines_pair(va, vb, section, missing, (a.a_label, a.b_label))
        except Exception as e:  # noqa: BLE001 — a report-only section never changes the verdict
            out[section] = {"error": f"{type(e).__name__}: {e}",
                            "lines": [f"INFO {section}: report failed: {type(e).__name__}: {e}"]}
    # what the arms differ in: the image, the declared snowplow env (verified from each pod), both or neither
    out["arms"] = arms_pair(va, vb, (f"{a.a_label} (baseline)", f"{a.b_label} (candidate)"), a.not_comparable)
    if a.record:
        from bench import candidate
        out["candidate_arms"] = candidate.pair_report(a.record, (a.a_label, a.b_label))
    # ... and, AFTER the measure, whether a key no arm declared reads the same on both (the owner's ruling,
    # 2026-11-16: no arm waits for another before its load): one that differs makes the pair INVALID, named
    # #1494 (1): the comparison fails CLOSED: one that raised (arms_pair caught it, report-only) is INVALID too,
    # named, never "they agree"
    disagree = ([f"the arms' snowplow env could not be compared ({out['arms']['error']}): whether a key no arm "
                 f"declared differs is UNKNOWN"] if out["arms"].get("error") else out["arms"].get("disagree") or [])
    if disagree:
        # #1494 (2): PRECEDENCE: INVALID over FAIL (a candidate restart, or a cell past its bar) and over PASS: a
        # pair whose arms did not run the same undeclared environment compares more than the two images, so its
        # FAIL does not stand as the image's FAIL any more than its PASS would. The FAIL's own reasons are kept.
        was = out.get("verdict")
        out["verdict"] = "INVALID"
        out.setdefault("invalid_reasons", []).extend(
            f"customer_latency.pair.snowplow_env_agreement: {d}" for d in disagree)
        out.setdefault("notes", []).append(
            f"PRECEDENCE: INVALID (the arms' snowplow env, compared after the measure) over {was}: a pair whose arms "
            f"did not run the same undeclared environment compares more than the two images, so neither its FAIL nor "
            f"its PASS stands"
            + ("; the FAIL's own reasons are kept (fail_reasons)" if was == "FAIL" and out.get("fail_reasons") else ""))
    # #1422: each arm's cluster operations per measured phase, and the phases only one arm measured under one
    out["cluster_operations_report_only"] = cluster_operations_pair(
        va, vb, (f"{a.a_label} (baseline)", f"{a.b_label} (candidate)"))
    # #1494 (4): the phases either arm's boot-window probes or goroutine dump overlapped, and the cells over them
    out["boot_window_overlap_report_only"] = bw = boot_window_pair(
        va, vb, (f"{a.a_label} (baseline)", f"{a.b_label} (candidate)"))
    if bw.get("gate_marked") and isinstance(out.get("cells"), list):
        from bench import bootwindow
        out["cells"] = [bootwindow.cell_mark(c, bw["gate_marked"]) if isinstance(c, dict) else c for c in out["cells"]]
    try:
        text = json.dumps(out, indent=1, default=str)
    except Exception as e:  # noqa: BLE001 — the paired verdict file is never left empty
        out = {"kind": "customer_latency_pair", "verdict": out.get("verdict") if out.get("verdict") in (
            "FAIL", "INVALID") else "INVALID", "checks": [], "cells": [],
               "fail_reasons": [str(r) for r in out.get("fail_reasons") or []],
               "invalid_reasons": [f"the paired verdict could not be written: {type(e).__name__}: {e}"]}
        text = json.dumps(out, indent=1, default=str)
    print(text)
    return {"PASS": 0, "FAIL": 1, "INVALID": 3, INCONCLUSIVE: 4, PARTIAL: 6}.get(out.get("verdict"), 3)


if __name__ == "__main__":
    sys.exit(main())
