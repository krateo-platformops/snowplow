"""#1710: a GKE control-plane operation (RESIZE_CLUSTER) invalidates only the gate phases it overlaps, in either
arm, not the whole run. THE RULE is stated in bench/clusterops.py's module doc; an operation's window is
[start, end + the settle margin `clusterops.settle` waits out before the measure].

The arms are run 20's two REAL verdicts (tests/fixtures/customer_latency_run20_pair.json.gz: customers' windows,
k6 span, gate statistics), given a cluster-operations section and its check as evaluate writes them. Run 20's
pair is INCONCLUSIVE on steady p99 alone, so a steady cell that becomes INVALID changes its verdict: the proof that the
cell is out and the rest are judged.
"""

from __future__ import annotations

import copy
import gzip
import json
import sys
from pathlib import Path

import pytest

from bench import clusterops, custlat, rejudge_pair
from tests import fake_region

FIX = Path(__file__).resolve().parent / "fixtures"
BENCH = Path(__file__).resolve().parents[1]
REPLICA = custlat.load_replica(str(BENCH / "customer_latency_replica_runs12_13.json"))
with gzip.open(FIX / "customer_latency_run20_pair.json.gz", "rt") as fh:
    R20 = json.load(fh)
for _x in ("a", "b"):
    R20[_x]["report"]["cluster_shape"] = fake_region.cluster_shape()

MARGIN, MARGIN_FROM = clusterops.settle_margin()
CL = {x: R20[x]["report"]["customer_latency"] for x in ("a", "b")}
K0 = {x: CL[x]["k6_span"][0] for x in ("a", "b")}
K1 = {x: CL[x]["k6_span"][1] for x in ("a", "b")}
WIN = {x: {n: (w0, w1) for n, w0, w1 in CL[x]["windows"]} for x in ("a", "b")}
STORM_END = {x: WIN[x]["storm"][1] for x in ("a", "b")}     # churn follows it at once (run 20's windows)
CHURN_END = {x: WIN[x]["churn:list_dep_status@50"][1] for x in ("a", "b")}


def op(i, start, end, kind="RESIZE_CLUSTER"):
    return {"id": f"operation-{i}", "type": kind, "status": "DONE" if end else "RUNNING", "target": "cluster",
            "start_t": start, "end_t": end}


def _phases(x):
    return [{"phase": "measure", "t0": K0[x] - 600, "t1": K1[x], "overlap": "NONE", "by": []}]


def arm(x, ops, *, old_style=False):
    """Run 20's arm `x`, evaluated with a cluster-operations record holding `ops`. old_style: the verdict a bench
    before #1710 wrote for it: INVALID by environment, whole run, whatever phase the operation was in."""
    v = copy.deepcopy(R20[x])
    sec = {"state": "READ", "why": None, "operations": ops, "phases": _phases(x)}
    v["report"]["cluster_operations_report_only"] = sec
    hit = [o["id"] for o in ops]
    chk = {"check": clusterops.OVERLAP_CHECK, "bar": "x", "value": [], "result": "PASS"}
    if old_style and hit:
        chk = {"check": clusterops.OVERLAP_CHECK, "bar": "x", "value": ["measure"], "result": "FAIL",
               "why": "INVALID by environment: GKE's RESIZE_CLUSTER overlapped the measured phase(s) measure"}
        v["verdict"] = "INVALID"
    v["validity"] = [chk]
    return v


def pair(a_ops=(), b_ops=(), **kw):
    return custlat.pair(arm("a", list(a_ops), **kw), arm("b", list(b_ops), **kw), replica=REPLICA)


def cells(p):
    return {(c["phase"], c["metric"]): c for c in p["cells"] if c["judged"]}


def invalid_phases(p):
    return sorted({c["phase"] for c in p["cells"] if c["result"] == "INVALID"})


BASE = custlat.pair(copy.deepcopy(R20["a"]), copy.deepcopy(R20["b"]), replica=REPLICA)
STEADY_MID = lambda x: (CHURN_END[x] + K1[x]) / 2          # noqa: E731
# a short resize inside run 20's storm (0 .. 521 s after k6 starts): its settle tail (600.7 s) outlasts the storm, so
# churn is INVALID too; steady (a sliver at 737 s, then from 2227 s) is untouched, so no k6 call is needed to judge it
STORM_OP = lambda x: K0[x] + 20.0                          # noqa: E731


def test_the_margin_is_the_settle_window_not_a_constant():
    """Requirement 3: the operation window's tail is the window `settle` waits out (cadence()["window_s"])."""
    ev, _ = clusterops.load_evidence()
    assert MARGIN == clusterops.cadence(ev)["window_s"] > 0
    assert "window_s" in MARGIN_FROM
    assert clusterops.GATE_PHASES == custlat.JUDGED


def test_the_unmodified_pair_has_no_invalid_cell_and_the_recorded_fail():
    """The baseline of the cases below: against the committed replica (no steady term) run 20 is INCONCLUSIVE on
    steady p99 alone, nothing is INVALID."""
    p = pair()
    assert p["verdict"] == "INCONCLUSIVE" and invalid_phases(p) == []
    assert [c["check"] for c in p["checks"] if c["result"] != "PASS"] == ["customer_latency.pair[steady].p99_ms"]
    assert "cluster_operations_gate" not in p


@pytest.mark.parametrize("which", ["a", "b"])
def test_a_resize_in_one_arms_one_phase_invalidates_exactly_that_cell(which):
    """A resize inside STORM: storm's three cells are INVALID, and churn's too by the settle tail; steady is judged
    as ever (same results as the pair with no operation: run 20's steady p99 INCONCLUSIVE stays, so the verdict is
    INCONCLUSIVE, which outranks PARTIAL). (Steady is not an INVALID cell by overlap since #1774: see
    tests/test_1774_steady_clean_blocks.py.)"""
    mid = STORM_OP(which)
    o = op(1, mid, mid + 20)
    p = pair(**{f"{which}_ops": [o]})
    assert invalid_phases(p) == ["churn", "storm"] and sum(c["result"] == "INVALID" for c in p["cells"]) == 6
    assert not any(c["check"].startswith(("customer_latency.pair[churn]", "customer_latency.pair[storm]"))
                   for c in p["checks"])
    for key, c in cells(p).items():
        if key[0] == "steady":
            assert c["result"] == cells(BASE)[key]["result"] and c["ratio"] == cells(BASE)[key]["ratio"]
    assert p["verdict"] == "INCONCLUSIVE" and p["invalid_reasons"] == []
    g = p["cluster_operations_gate"]
    assert sorted(g["invalid_cells"]) == ["churn", "storm"] and g["judged_cells"] == ["steady"]
    assert "RESIZE_CLUSTER" in g["invalid_cells"]["storm"][0]
    assert any(n.startswith("INVALID cells") and "storm" in n for n in p["notes"])


def test_the_other_arms_resize_invalidates_the_same_cell():
    """Either arm: A's resize and B's, in the same phase, name the one INVALID cell with both reasons."""
    m = STORM_OP("a")
    p = pair([op(1, m, m + 20)], [op(2, STORM_OP("b"), STORM_OP("b") + 20)])
    assert invalid_phases(p) == ["churn", "storm"]
    assert [w.split(":")[0] for w in p["cluster_operations_gate"]["invalid_cells"]["storm"]] == ["A", "B"]


def test_an_arm_with_a_resize_over_the_whole_measure_is_invalid_and_voids_the_pair():
    """(d) every one of the arm's gate phases but steady overlapped (#1774: steady is the pair's to judge on its
    clean remainder, so the ARM is voided only when storm and churn alone are all its gate phases)."""
    ivs = {"storm": [(1000.0, 1600.0)], "churn": [(1600.0, 2200.0)]}
    why = clusterops.gate_invalid(clusterops.gate_overlap([op(1, 900.0, 2300.0)], ivs, MARGIN))
    assert why and "overlapped every gate phase (storm, churn)" in why
    # with steady beside them, the arm is not voided as a whole: the pair decides (tests/test_1774_steady_clean_blocks.py)
    ivs["steady"] = [(2200.0, 9000.0)]
    assert clusterops.gate_invalid(clusterops.gate_overlap([op(1, 900.0, 9500.0)], ivs, MARGIN)) is None


def test_resizes_that_overlap_storm_and_churn_leave_steady_judged_and_the_pair_not_invalid():
    """The #1710 test of this name (resizes together overlapping ALL gate phases: pair INVALID, nothing left to judge)
    as it reads since #1774: steady is no longer an INVALID cell by overlap, so resizes over storm and churn (both in
    storm, their settle tails reaching into churn; steady clean in both arms) leave steady the one judged cell. Storm and churn are INVALID,
    judged_cells is steady alone, nothing is dropped from steady, and the verdict is the judged cell's: run 20's
    steady p99 INCONCLUSIVE (no steady replica) outranks PARTIAL. The ARM rule (d) for storm+churn is unchanged:
    an arm whose every gate phase is storm and churn, both overlapped, is INVALID by environment."""
    # (a churn resize would put run 20's sliver of steady between two churn steps, at ~737 s, inside its settle
    # tail: that block is dropped and the pair then needs k6 calls, which test_1774 supplies; here steady is clean)
    a = [op(1, K0["a"] + 30, K0["a"] + 90)]                                # inside storm; tail ends before 737 s
    b = [op(2, K0["b"] + 40, K0["b"] + 70)]                                # inside storm too
    p = pair(a, b)
    assert invalid_phases(p) == ["churn", "storm"] and sum(c["result"] == "INVALID" for c in p["cells"]) == 6
    g = p["cluster_operations_gate"]
    assert sorted(g["invalid_cells"]) == ["churn", "storm"] and g["judged_cells"] == ["steady"]
    assert g["phase_results"]["steady"]["validity"] == "VALID"
    assert p["verdict"] == "INCONCLUSIVE" and p["invalid_reasons"] == []
    assert [c["check"] for c in p["checks"] if c["result"] != "PASS"] == ["customer_latency.pair[steady].p99_ms"]
    assert not [c for c in p["checks"] if c["check"].startswith(("customer_latency.pair[storm]",
                                                                 "customer_latency.pair[churn]"))]
    # the arm rule: with only storm and churn as gate phases, one operation over both voids the arm
    ivs = {"storm": [(1000.0, 1600.0)], "churn": [(1600.0, 2200.0)]}
    why = clusterops.gate_invalid(clusterops.gate_overlap([op(1, 1100.0, 1700.0)], ivs, MARGIN))
    assert why and why.startswith(clusterops.BY_ENV) and "overlapped every gate phase (storm, churn)" in why
    # storm as the arm's ONLY gate phase, overlapped: the arm is INVALID too (nothing else to judge)
    assert clusterops.gate_invalid(clusterops.gate_overlap([op(1, 1100.0, 1200.0)], {"storm": ivs["storm"]},
                                                           MARGIN)) is not None
    # with steady beside them: an operation over storm and (by its tail) churn whose end + margin stays out of
    # steady leaves steady clean, and the arm is not voided
    ivs2 = {**ivs, "steady": [(2200.0, 9000.0)]}
    clean = clusterops.gate_overlap([op(1, 1100.0, 1500.0)], ivs2, MARGIN)
    assert [r["overlap"] for r in clean["phases"]] == ["OVERLAPPED", "OVERLAPPED", "NONE"]
    assert 1500.0 + MARGIN < 2200.0 and clusterops.gate_invalid(clean) is None
    # and one whose margin reaches steady too is still not an arm invalidity (steady is the pair's to judge, #1774)
    reach = clusterops.gate_overlap([op(1, 1100.0, 1700.0)], ivs2, MARGIN)
    assert reach["phases"][2]["overlap"] == "OVERLAPPED" and clusterops.gate_invalid(reach) is None


def test_a_settle_tail_reaching_into_the_next_phase_invalidates_it_too():
    """An operation that ends before churn starts (run 20's storm is shorter than the margin, so it also holds
    storm) still holds churn INVALID: its window is [start, end + the settle margin]. Its own end `gap` before
    churn: churn is INVALID iff gap < MARGIN, by the tail alone."""
    for gap, tail in ((MARGIN - 30, True), (MARGIN + 30, False)):
        end = STORM_END["a"] - gap
        o = op(1, end - 20, end)
        p = pair([o])
        assert ("churn" in invalid_phases(p)) is tail, (gap, invalid_phases(p))      # the tail alone
        assert "storm" in invalid_phases(p) and "steady" not in invalid_phases(p)
        assert p["verdict"] != "INVALID"                                              # steady is judged
    ga = clusterops.gate_overlap([op(1, STORM_END["a"] - 500, STORM_END["a"] - 480)],
                                 {"storm": [(K0["a"], STORM_END["a"])], "churn": [(STORM_END["a"], CHURN_END["a"])]},
                                 MARGIN)
    rows = {r["phase"]: r for r in ga["phases"]}
    assert rows["churn"]["tail_only"] == ["operation-1"] and rows["storm"]["tail_only"] == []


def test_an_operation_before_the_measure_reaches_the_first_phase_only_through_its_tail():
    ivs = {"storm": [(1000.0, 1600.0)], "steady": [(1600.0, 9000.0)]}
    near = clusterops.gate_overlap([op(1, 100.0, 1000.0 - MARGIN + 10)], ivs, MARGIN)
    far = clusterops.gate_overlap([op(1, 100.0, 1000.0 - MARGIN - 10)], ivs, MARGIN)
    assert [r["overlap"] for r in near["phases"]] == ["OVERLAPPED", "NONE"]
    assert near["phases"][0]["tail_only"] == ["operation-1"]
    assert [r["overlap"] for r in far["phases"]] == ["NONE", "NONE"]


def test_an_operation_not_ended_at_the_read_cannot_be_bounded():
    """(c) its end, and so its tail, is unknown: the arm is INVALID even when it started in the last phase."""
    ivs = {"storm": [(1000.0, 1600.0)], "steady": [(1600.0, 9000.0)]}
    g = clusterops.gate_overlap([op(1, 5000.0, None)], ivs, MARGIN)
    why = clusterops.gate_invalid(g)
    assert why and "cannot be bounded" in why and why.startswith(clusterops.BY_ENV)
    p = pair([op(1, STEADY_MID("a"), None)])
    assert p["verdict"] == "INVALID" and any("cannot be bounded" in r for r in p["invalid_reasons"])


def test_operations_that_could_not_be_read_or_have_no_gate_phase_are_undecided_never_valid():
    v = arm("a", [])
    v["report"]["cluster_operations_report_only"] = {"state": "UNREADABLE", "why": "listing failed", "operations": None,
                                                    "phases": []}
    p = custlat.pair(v, arm("b", []), replica=REPLICA)
    assert p["verdict"] == "INVALID" and any("could not be read" in r for r in p["invalid_reasons"])
    sec = {"state": "READ", "operations": [], "phases": [{"phase": "boot", "overlap": "NONE", "by": []}]}
    g = clusterops.gate_section(sec, {"customer_latency": {}}, [("boot", 1.0, 2.0)])
    assert g["phases"] == [] and clusterops.gate_invalid(g) is None            # no gate phase: as before #1710
    sec["phases"] = [{"phase": "boot", "overlap": "OVERLAPPED", "by": [op(1, 0.0, 5.0)]}]
    assert "overlapped the measured phase(s) boot" in clusterops.gate_invalid(clusterops.gate_section(
        sec, {"customer_latency": {}}, [("boot", 1.0, 2.0)]))


def test_an_arm_verdict_written_before_1710_is_judged_per_phase_by_the_pair():
    """Run 34's situation: the arm's own verdict says INVALID by environment (whole run) for an operation in
    ONE phase; the pair recomputes from the arm's recorded operations and judges the rest."""
    m = STORM_OP("b")
    p = pair(b_ops=[op(1, m, m + 20)], old_style=True)
    assert p["verdict"] == "INCONCLUSIVE" and invalid_phases(p) == ["churn", "storm"]
    assert not any(clusterops.OVERLAP_CHECK in r for r in p["invalid_reasons"])


def test_every_other_validity_source_still_voids_the_pair():
    """An arm INVALID for another reason (its settle check) voids the pair whatever the per-phase result."""
    a = arm("a", [])
    a["verdict"] = "INVALID"
    a["validity"].append({"check": "environment.control_plane_settled", "result": "FAIL", "why": "UNSETTLED", "value": 1,
                          "bar": "x"})
    p = custlat.pair(a, arm("b", []), replica=REPLICA)
    assert p["verdict"] == "INVALID" and any("control_plane_settled" in r for r in p["invalid_reasons"])


def test_the_arms_check_passes_with_overlapped_phases_and_fails_when_every_phase_is():
    ivs = {"storm": [(1000.0, 1600.0)], "churn": [(1600.0, 2200.0)], "steady": [(2200.0, 9000.0)]}
    one = clusterops.gate_overlap([op(1, 1100.0, 1200.0)], {"storm": ivs["storm"]}, MARGIN)
    assert clusterops.overlap_check({"state": "READ", "gate": one})["result"] == "FAIL"        # its only phase
    sec = {"state": "READ", "gate": clusterops.gate_overlap([op(1, 8000.0, 8100.0)], ivs, MARGIN)}
    chk = clusterops.overlap_check(sec)
    assert chk["result"] == "PASS" and chk["value"] == ["steady"] and chk["judged"] == ["storm", "churn", "steady"]
    assert "judges steady on the rest (#1774)" in chk["note"]
    sec = {"state": "READ", "gate": clusterops.gate_overlap([op(1, 900.0, 9500.0)], ivs, MARGIN)}
    assert clusterops.overlap_check(sec)["result"] == "PASS"           # steady is the pair's to judge (#1774)
    two = {k: ivs[k] for k in ("storm", "churn")}
    sec = {"state": "READ", "gate": clusterops.gate_overlap([op(1, 900.0, 2300.0)], two, MARGIN)}
    assert clusterops.overlap_check(sec)["result"] == "FAIL"           # storm and churn: every phase it has


# ─── run 34's real operations records ───────────────────────────────────────

RUN34 = FIX / "run34_cluster_operations.json"


def test_run34_attempt7_real_records():
    fx = json.loads(RUN34.read_text())
    out = {}
    for x in ("B", "C"):
        v = {"validity": [{"check": clusterops.OVERLAP_CHECK}],
             "report": {clusterops.SECTION: fx[x]["cluster_operations_report_only"],
                        "customer_latency": fx[x]["customer_latency"]}}
        out[x] = {r["phase"]: r["overlap"] for r in clusterops.gate_of_verdict(v)["phases"]}
    assert out == {"B": {"storm": "NONE", "churn": "NONE", "steady": "OVERLAPPED"},
                   "C": {"storm": "NONE", "churn": "OVERLAPPED", "steady": "OVERLAPPED"}}
    # the pair of the two: storm is the one cell left to judge (C's resize 01:42-01:53Z in churn and the start of
    # steady, B's 02:16-02:26Z inside steady; no storm overlap in either arm)
    arms = [{"validity": [{"check": clusterops.OVERLAP_CHECK}],
             "report": {clusterops.SECTION: fx[x]["cluster_operations_report_only"],
                        "customer_latency": fx[x]["customer_latency"]}} for x in ("B", "C")]
    gates = custlat._gates(*arms)
    assert sorted(custlat._invalid_phases(gates)) == ["churn"]      # steady (#1774): blocks dropped, not a cell
    assert all(clusterops.gate_invalid(g) is None for g in gates.values())      # neither arm is INVALID as a whole


# ─── the offline re-judge CLI ───────────────────────────────────────────────

def _fetched(tmp, a, b):
    """A fetched pair's layout: the pair dir and each arm's run dir, with the verdicts as recorded."""
    pd = tmp / "pair"
    pd.mkdir()
    (pd / "pair.json").write_text(json.dumps({
        "kind": "pair", "pairs": [{"baseline": "A", "candidate": "B"}],
        "runs": {"A": {"digest": R20["a"]["report"]["image_digest"]["expected"]},
                 "B": {"digest": R20["b"]["report"]["image_digest"]["expected"]}}}))
    (pd / "paired-verdict-A-B.json").write_text(json.dumps({"verdict": "INVALID", "original": True}))
    for x, v in (("a", a), ("b", b)):
        (tmp / x).mkdir()
        (tmp / x / "verdict.json").write_text(json.dumps(v))
    return pd


def test_rejudge_writes_a_new_verdict_and_never_overwrites_anything(tmp_path, capsys):
    m = STORM_OP("b")
    b = arm("b", [op(1, m, m + 20)], old_style=True)
    b["report"]["customer_latency"]["gate_phases"] = copy.deepcopy(R20["a"]["report"]["customer_latency"]["gate_phases"])
    pd = _fetched(tmp_path, arm("a", []), b)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.json")}
    out = tmp_path / "pair" / "rejudged-1710-A-B.json"
    rc = rejudge_pair.main([str(pd), "--a-dir", str(tmp_path / "a"), "--b-dir", str(tmp_path / "b"), "--out", str(out)])
    v = json.loads(out.read_text())
    assert v["verdict"] == "PARTIAL" and rc == 6 and v["rejudged"]["original_verdict"] == "INVALID"
    assert v["cluster_operations_gate"]["invalid_cells"].keys() == {"churn", "storm"}
    assert {p: p.read_bytes() for p in before} == before                      # every original byte-identical
    err = capsys.readouterr().err
    assert "INVALID cells: churn, storm" in err and "pair verdict: PARTIAL" in err
    # never over a file that exists, a paired-verdict of the pair dir, or an arm's verdict
    for target in (out, pd / "paired-verdict-A-B.json", pd / "paired-verdict-new.json", tmp_path / "a" / "verdict.json"):
        assert rejudge_pair.main([str(pd), "--a-dir", str(tmp_path / "a"), "--b-dir", str(tmp_path / "b"),
                                  "--out", str(target)]) == 2
    assert {p: p.read_bytes() for p in before} == before


def test_the_cli_runs_as_a_module(tmp_path):
    import subprocess
    r = subprocess.run([sys.executable, "-m", "bench.rejudge_pair", str(tmp_path / "nope"), "--a-dir", "x", "--b-dir",
                        "y", "--out", str(tmp_path / "o.json")], cwd=BENCH, capture_output=True, text=True, timeout=120)
    assert r.returncode == 2 and "pair.json" in r.stderr


# ─── PARTIAL: PASS needs every gate phase valid in both arms (Diego's ruling on run 34) ───

def _equal_pair(a_ops=(), b_ops=()):
    """Run 20's arms with B's gate statistics set equal to A's: every judged cell PASSes (ratio 1)."""
    a, b = arm("a", list(a_ops)), arm("b", list(b_ops))
    b["report"]["customer_latency"]["gate_phases"] = copy.deepcopy(a["report"]["customer_latency"]["gate_phases"])
    return custlat.pair(a, b, replica=REPLICA)


def test_every_gate_phase_valid_in_both_arms_and_every_cell_passing_is_a_pass():
    p = _equal_pair()
    assert p["verdict"] == "PASS" and invalid_phases(p) == [] and "cluster_operations_gate" not in p


def test_a_pair_with_an_invalid_gate_phase_and_passing_cells_is_partial_with_each_phase_listed():
    """Steady PASSes, storm and churn are INVALID (a resize in storm, in one arm): PARTIAL, never PASS."""
    p = _equal_pair(b_ops=[op(1, STORM_OP("b"), STORM_OP("b") + 20)])
    assert p["verdict"] == "PARTIAL"
    assert p["cluster_operations_gate"]["phase_results"] == {
        "storm": {"validity": "INVALID", "result": "INVALID"}, "steady": {"validity": "VALID", "result": "PASS"},
        "churn": {"validity": "INVALID", "result": "INVALID"}}


def test_a_failing_cell_beside_an_invalid_phase_is_still_a_fail():
    """Per-phase results are as ever: a FAIL decides the pair whatever phase is INVALID."""
    a, b = arm("a", []), arm("b", [op(1, STORM_OP("b"), STORM_OP("b") + 20)])
    b["report"]["customer_latency"]["gate_phases"] = copy.deepcopy(a["report"]["customer_latency"]["gate_phases"])
    b["report"]["customer_latency"]["gate_phases"]["steady"]["p95_ms"] *= 50
    rep = copy.deepcopy(REPLICA)
    rep["phases"]["steady"] = {m: 1.01 for m in custlat.METRICS}       # a between-run term, so steady has a FAIL bar
    p = custlat.pair(a, b, replica=rep)
    assert p["verdict"] == "FAIL"
    assert p["cluster_operations_gate"]["phase_results"]["steady"] == {"validity": "VALID", "result": "FAIL"}


def test_a_gate_phase_whose_bounds_are_not_recorded_leaves_the_arm_undecided():
    """gate_intervals' no-customers branch: a measured storm or churn step with no start or end names itself, and
    the gate section is UNKNOWN: the arm is INVALID (undecided), never valid."""
    ivs, missing = clusterops.gate_intervals({"customer_latency": {}}, [("storm", 1.0, None), ("churn:x", None, 5.0),
                                                                        ("churn:y", 5.0, 9.0), ("boot", None, None)])
    assert ivs == {"churn": [(5.0, 9.0)]}
    assert missing == ["phase storm: the phase's own start or end is not recorded",
                       "phase churn:x: the phase's own start or end is not recorded"]
    sec = {"state": "READ", "operations": [], "phases": []}
    g = clusterops.gate_section(sec, {"customer_latency": {}}, [("storm", 1.0, None)])
    assert g["state"] == clusterops.UNKNOWN and "phase storm" in g["why"]
    assert clusterops.gate_invalid(g).startswith(clusterops.UNDECIDED)


# ─── the launch's exit: PARTIAL is its own outcome, never INVALID by accident (run606_stats.sh / run606_pair.sh) ───

STATS = BENCH / "run606_stats.sh"


def _sh(script: str, cwd=BENCH, env=None):
    import os
    import subprocess
    return subprocess.run(["bash", "-c", script], cwd=cwd, capture_output=True, text=True, timeout=300,
                          env=dict(os.environ, **(env or {})))


@pytest.mark.parametrize("pairs,want", [
    ([0], 0), ([6], 6), ([0, 6], 6), ([6, 0], 6),               # PARTIAL is not a PASS
    ([6, 4], 4), ([4, 6], 4),                                    # INCONCLUSIVE outranks it
    ([6, 3], 3), ([3, 6], 3), ([6, 1], 1), ([1, 6], 1),          # INVALID, FAIL outrank it
    ([0, 7], 3), ([5], 3),                                       # exit 5 is no verdict: never PARTIAL, never PASS
])
def test_the_launch_ranks_partial_between_pass_and_inconclusive(pairs, want):
    r = _sh(f'source {STATS}; v=0; for p in {" ".join(map(str, pairs))}; do v=$(worse_vrc "$p" "$v"); done; echo $v')
    assert r.returncode == 0 and r.stdout.strip() == str(want), r.stderr


def test_the_launch_names_partial(tmp_path):
    names = {0: "PASS", 1: "FAIL", 3: "INVALID", 4: "INCONCLUSIVE", 6: "PARTIAL", 9: "INVALID"}
    for code, name in names.items():
        assert _sh(f"source {STATS}; verdict_name {code}").stdout.strip() == name


def test_a_stats_run_whose_pair_is_partial_exits_6_and_says_partial(tmp_path):
    """The statistics step of the launcher over a real PARTIAL pair (custlat's exit 6): STATS_VRC 6, the
    paired-verdict file says PARTIAL, and the log names the PARTIAL outcome beside its exit."""
    m = STORM_OP("b")
    a, b = arm("a", []), arm("b", [op(1, m, m + 20)])
    b["report"]["customer_latency"]["gate_phases"] = copy.deepcopy(a["report"]["customer_latency"]["gate_phases"])
    for x, v in (("A", a), ("B", b)):
        (tmp_path / x).mkdir()
        (tmp_path / x / "verdict.json").write_text(json.dumps(v))
    out = tmp_path / "pair"
    out.mkdir()
    da, db = (v["report"]["image_digest"]["expected"] for v in (a, b))
    r = _sh(f'''source {STATS}
log() {{ echo "$*"; }}
LABELS=(A B); PAIR_LIST=(A:B); PAIR_OUT={out}; PAIR_RUN_ID=t; REPLICA={BENCH}/customer_latency_replica_runs12_13.json
REPLICA_PAIR=""; NOT_COMPARABLE_WITH=""
SRC_A={tmp_path}/A; SRC_B={tmp_path}/B; EXPECTED_IMAGE_DIGEST_A={da}; EXPECTED_IMAGE_DIGEST_B={db}; DONE_A=1; DONE_B=1
stats_main
echo "STATS_VRC=$STATS_VRC outcome=$(verdict_name "$STATS_VRC")"''')
    assert "STATS_VRC=6 outcome=PARTIAL" in r.stdout, r.stdout[-1500:] + r.stderr[-1500:]
    assert "exit=6 (PARTIAL;" in r.stdout
    assert json.loads((out / "paired-verdict-A-B.json").read_text())["verdict"] == "PARTIAL"
