"""#1774 (owner ruling 2026-12-07, refining #1710): the long steady phase is judged on the 10-s latency blocks that none
of the arm's OWN control-plane operations touched. Each arm drops the blocks overlapping its own operation windows
[start, end + the settle margin]; steady is judged on what is left with the same statistics and bars; it is INVALID
only when an arm's clean remainder is too short for that bar. Storm, burst and churn keep #1710's rule.

The arms are run 20's two REAL verdicts (windows, k6 span) given SYNTHETIC k6 calls (one call a second, the same
lognormal latencies in both arms, so every cell's ratio is ~1): the pair is judged from the calls, so the blocks an
arm drops are the blocks whose statistics change. Every expected block count below is computed from the grid and the
window by arithmetic, never by calling the code under test.
"""

from __future__ import annotations

import copy
import math
import random

import pytest

from bench import clusterops, custlat
from tests.test_1710_per_phase_validity import (CHURN_END, K0, K1, MARGIN, R20, REPLICA, STORM_END, arm, op)

B = custlat.BLOCK_S
STEADY_MID = lambda x: (CHURN_END[x] + K1[x]) / 2 + 3.3      # noqa: E731  (off the block grid on purpose)


def _calls(x: str) -> list[tuple[float, float]]:
    rnd = random.Random(1774)                                   # the same latencies in both arms
    return [(K0[x] + i, 20.0 + 10.0 * rnd.lognormvariate(0.0, 0.5)) for i in range(int(K1[x] - K0[x]) + 1)]


CALLS = {x: _calls(x) for x in ("a", "b")}


def syn_arm(x: str, ops) -> dict:
    """Run 20's arm `x` with a cluster-operations record holding `ops`, its customers' statistics those of CALLS."""
    v = arm(x, list(ops))
    cl = v["report"]["customer_latency"]
    cs = CALLS[x]
    wins = [(n, float(a), float(b)) for n, a, b in cl["windows"]]
    cl["calls"], cl["k6_span"] = len(cs), [cs[0][0], cs[-1][0]]
    cl["gate_phases"] = custlat.phase_stats(cs, custlat.pooled(wins))
    cl["phases"] = custlat.phase_stats(cs, wins)
    return v


def raw(x: str) -> dict:
    return {"calls": CALLS[x], "requests": [], "customers": {}}


# the committed replica has no steady term (#1053): give steady one (1.2), so the bar is not A's own tight spread
# over ~1400 blocks, which a subset of the same calls can sit just outside of (INCONCLUSIVE, with no FAIL bar)
REP = copy.deepcopy(REPLICA)
REP["phases"]["steady"] = {m: 1.2 for m in custlat.METRICS}


def syn_pair(a_ops=(), b_ops=()) -> dict:
    return custlat.pair(syn_arm("a", a_ops), syn_arm("b", b_ops), replica=REP, raw=(raw("a"), raw("b")))


def steady_cells(p):
    return {c["metric"]: c for c in p["cells"] if c["phase"] == "steady" and c["judged"]}


def invalid_phases(p):
    return sorted({c["phase"] for c in p["cells"] if c["result"] == "INVALID"})


def blocks_of(x: str, s: float, e: float) -> tuple[int, int]:
    """First and last block (k6's grid from its first call, BLOCK_S wide) overlapping [s, e + margin]."""
    return math.floor((s - K0[x]) / B), math.ceil((e + MARGIN - K0[x]) / B) - 1


def steady_stats(x: str, dropped: list[tuple[float, float]]) -> dict:
    cl = R20[x]["report"]["customer_latency"]
    wins = [(n, float(a), float(b)) for n, a, b in cl["windows"]]
    return custlat.phase_stats(CALLS[x], custlat.pooled(wins), dropped)["steady"]


BASE = syn_pair()


def test_the_base_pair_drops_nothing_and_every_cell_passes():
    assert BASE["verdict"] == "PASS" and "cluster_operations_gate" not in BASE and invalid_phases(BASE) == []


@pytest.mark.parametrize("which", ["a", "b"])
def test_a_resize_in_one_arm_mid_steady_drops_that_arms_blocks_and_the_cell_is_judged_and_listed(which):
    """Acceptance 1: one resize in ONE arm, mid-steady. That arm drops exactly the blocks overlapping
    [start, end + margin], the other drops none, the steady cell is judged (not INVALID) and the dropped window is
    listed with its operation id, start, end + margin and block count."""
    other = "b" if which == "a" else "a"
    s = STEADY_MID(which)
    o = op(1, s, s + 300)
    p = syn_pair(**{f"{which}_ops": [o]})
    k_lo, k_hi = blocks_of(which, s, s + 300)
    n = k_hi - k_lo + 1
    assert n > 60                                                # 300 s + the 600.668 s margin: ~90 blocks
    g = p["cluster_operations_gate"]
    d = g["steady_dropped_windows"]
    assert d[other]["windows"] == [] and d[other]["blocks_dropped"] == 0
    assert d[which]["blocks_dropped"] == n and len(d[which]["windows"]) == 1
    w = d[which]["windows"][0]
    assert (w["operation"], w["type"], w["blocks"]) == (o["id"], "RESIZE_CLUSTER", n)
    assert w["start_t"] == s and w["window_end_t"] == pytest.approx(s + 300 + MARGIN)
    assert g["invalid_cells"] == {} and g["judged_cells"] == ["storm", "churn", "steady"]
    assert g["phase_results"]["steady"] == {"validity": "VALID", "result": "PASS"}
    assert invalid_phases(p) == [] and p["verdict"] == "PASS" and p["invalid_reasons"] == []
    assert any(o["id"] in n_ and "steady dropped windows" in n_ for n_ in p["notes"])
    # the cell is computed from the other blocks only: the dropped arm's statistics are the ones of its calls
    # outside the dropped blocks, the other's are its whole phase
    cells = steady_cells(p)
    assert set(cells) == set(custlat.METRICS)
    drop = [(K0[which] + B * k_lo, K0[which] + B * (k_hi + 1))]
    want = {which: steady_stats(which, drop), other: steady_stats(other, [])}
    for m in ("p95_ms", "p99_ms", "req_s"):
        assert cells[m]["a"] == want["a"][m] and cells[m]["b"] == want["b"][m]
    assert cells["p95_ms"]["excluded"][f"{which}_s"] == pytest.approx(B * n)
    assert cells["p95_ms"]["excluded"][f"{other}_s"] == 0.0


def test_each_arm_drops_only_its_own_windows():
    """Both arms resized, at different times: each drops the blocks of ITS window, none of the other's."""
    sa, sb = STEADY_MID("a") - 3000, STEADY_MID("b") + 2000
    p = syn_pair([op(1, sa, sa + 120)], [op(2, sb, sb + 480)])
    d = p["cluster_operations_gate"]["steady_dropped_windows"]
    for x, s, e, oid in (("a", sa, sa + 120, "operation-1"), ("b", sb, sb + 480, "operation-2")):
        k_lo, k_hi = blocks_of(x, s, e)
        assert [w["operation"] for w in d[x]["windows"]] == [oid] and d[x]["blocks_dropped"] == k_hi - k_lo + 1
        assert d[x]["settle_margin_s"] == MARGIN
    assert p["verdict"] == "PASS" and invalid_phases(p) == []


def test_the_settle_margin_widens_the_window_after_the_operation_ends():
    """The window is [start, end + margin]: blocks that overlap only the margin are dropped (a margin of 0 would
    drop `margin / BLOCK_S` fewer)."""
    s = STEADY_MID("b")
    p = syn_pair(b_ops=[op(1, s, s + 20)])
    w = p["cluster_operations_gate"]["steady_dropped_windows"]["b"]["windows"][0]
    no_margin = math.ceil((s + 20 - K0["b"]) / B) - 1 - math.floor((s - K0["b"]) / B) + 1
    assert w["blocks"] > no_margin + 50
    assert w["blocks"] == blocks_of("b", s, s + 20)[1] - blocks_of("b", s, s + 20)[0] + 1


def test_an_operation_ending_in_churn_reaches_steady_only_through_its_margin():
    """Resize in churn, ending `gap` before steady starts: steady drops the first blocks through the margin
    alone (and churn is INVALID as in #1710); steady drops nothing when the margin does not reach it."""
    for gap, reach in ((MARGIN - 100, True), (MARGIN + 100, False)):
        e = CHURN_END["b"] - gap
        p = syn_pair(b_ops=[op(1, e - 20, e)])
        d = p["cluster_operations_gate"]["steady_dropped_windows"]["b"]
        assert bool(d["windows"]) is reach, (gap, d)
        assert "churn" in invalid_phases(p) and "steady" not in invalid_phases(p)
        if reach:
            first = math.floor((CHURN_END["b"] - K0["b"]) / B)          # the block holding steady's first second
            last = math.ceil((e + MARGIN - K0["b"]) / B) - 1
            assert d["blocks_dropped"] == last - first + 1
            # only steady's own time leaves: the dropped interval starts where steady does
            assert d["windows"][0]["intervals"][0][0] == pytest.approx(CHURN_END["b"])


def test_a_resize_covering_nearly_all_of_steady_makes_the_cell_invalid_naming_the_short_remainder():
    """Acceptance 2: B's resize covers everything but ~25 s of steady (and storm and churn): steady is INVALID,
    saying how little B kept; every cell is INVALID, so no cell is left and the pair is INVALID."""
    o = op(1, K0["b"] + 100, K1["b"] - MARGIN - 25)
    p = syn_pair(b_ops=[o])
    g = p["cluster_operations_gate"]
    assert sorted(g["invalid_cells"]) == ["churn", "steady", "storm"] and g["judged_cells"] == []
    why = g["invalid_cells"]["steady"][0]
    assert "clean remainder is too short" in why and "B kept" in why and "of " in why and "steady blocks" in why
    assert o["id"] in why and "A kept" not in why                       # A dropped nothing: not short
    assert invalid_phases(p) == ["churn", "steady", "storm"]
    assert p["verdict"] == "INVALID"
    assert any(r.startswith("customer_latency.pair.judged_cells:") for r in p["invalid_reasons"])
    assert g["steady_dropped_windows"]["a"]["windows"] == []


def test_the_remainder_is_too_short_by_the_block_statistics_not_by_a_minimum_of_its_own():
    """`_steady_short` judges by phase_stats' own numbers: no calls left, or fewer blocks than two half-sample pairs
    (half_sd None), in EITHER arm; nothing is judged short where no window was dropped."""
    ok = {"n": 900, "blocks": 90, "seconds": 900.0, "half_sd": {m: 0.01 for m in custlat.METRICS}}
    one = {"windows": [{"operation": "operation-1"}], "blocks_total": 1000}
    none = {"windows": [], "blocks_total": 1000}
    short = lambda **kw: custlat._steady_short(kw["drops"], kw["ka"], kw["kb"])      # noqa: E731
    assert short(drops={"a": none, "b": one}, ka={"steady": ok}, kb={"steady": ok}) == []
    assert short(drops={"a": none, "b": none}, ka={}, kb={}) == []                   # no drop: as before
    why = short(drops={"a": none, "b": one}, ka={"steady": ok}, kb={})
    assert why == ["B kept 0 of 1000 steady blocks (0 s): no k6 call left"]
    few = dict(ok, blocks=3, n=30, half_sd={m: None for m in custlat.METRICS}, seconds=30.0)
    why = short(drops={"a": one, "b": none}, ka={"steady": few}, kb={"steady": ok})
    assert len(why) == 1 and why[0].startswith("A kept 3 of 1000 steady blocks (30.0 s): too few blocks")
    three = dict(ok, blocks=3)
    assert short(drops={"a": none, "b": one}, ka={"steady": ok}, kb={"steady": three})   # 3 blocks < two pairs
    assert short(drops={"a": none, "b": one}, ka={"steady": ok}, kb={"steady": dict(ok, blocks=4)}) == []


def test_a_storm_resize_is_still_invalid_as_before_and_steady_drops_nothing():
    """Acceptance 3: storm keeps #1710's rule (the cell is INVALID, its settle tail reaches churn); steady is
    untouched by it."""
    p = syn_pair(b_ops=[op(1, K0["b"] + 20, K0["b"] + 40)])
    assert invalid_phases(p) == ["churn", "storm"]
    g = p["cluster_operations_gate"]
    assert g["steady_dropped_windows"]["a"]["windows"] == [] and g["steady_dropped_windows"]["b"]["windows"] == []
    assert g["judged_cells"] == ["steady"] and p["verdict"] == "PARTIAL"
    assert {m: c["result"] for m, c in steady_cells(p).items()} == dict.fromkeys(custlat.METRICS, "PASS")


def test_a_resize_in_storm_and_another_mid_steady_in_the_same_arm():
    """Storm/churn INVALID by #1710, steady judged on its remainder: PARTIAL, with the window listed."""
    s = STEADY_MID("b")
    p = syn_pair(b_ops=[op(1, K0["b"] + 20, K0["b"] + 40), op(2, s, s + 60)])
    assert invalid_phases(p) == ["churn", "storm"] and p["verdict"] == "PARTIAL"
    d = p["cluster_operations_gate"]["steady_dropped_windows"]["b"]
    assert [w["operation"] for w in d["windows"]] == ["operation-2"]


def test_an_operation_not_ended_at_the_read_still_voids_the_arm():
    """The settle tail of one with no end is unknown: not a window of blocks, the arm is INVALID (#1710 (c))."""
    p = syn_pair(b_ops=[op(1, STEADY_MID("b"), None)])
    assert p["verdict"] == "INVALID" and any("cannot be bounded" in r for r in p["invalid_reasons"])


def test_the_gate_of_a_steady_only_overlap_is_not_an_arm_invalidity():
    ivs = {"storm": [(1000.0, 1600.0)], "churn": [(1600.0, 2200.0)], "steady": [(2200.0, 9000.0)]}
    g = clusterops.gate_overlap([op(1, 3000.0, 3100.0)], ivs, MARGIN)
    assert clusterops.gate_invalid(g) is None
    d = custlat.steady_drops({"windows": [["storm", 1000.0, 1600.0], ["churn:x", 1600.0, 2200.0]],
                              "k6_span": [1000.0, 9000.0]}, g)
    k_lo, k_hi = math.floor((3000.0 - 1000.0) / B), math.ceil((3100.0 + MARGIN - 1000.0) / B) - 1
    assert d["blocks_dropped"] == k_hi - k_lo + 1 and d["windows"][0]["operation"] == "operation-1"
    assert d["windows"][0]["window_end_t"] == pytest.approx(3100.0 + MARGIN)
    assert custlat.steady_drops({"windows": [], "k6_span": [1000.0, 9000.0]}, None)["windows"] == []
    assert copy.deepcopy(d)["settle_margin_s"] == MARGIN
