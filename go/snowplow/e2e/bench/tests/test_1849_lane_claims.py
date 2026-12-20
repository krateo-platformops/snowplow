"""snowplow #1849: the first-login lane's CLAIM counters (snowplow #1718, PR #1728) in mem606's samples and the
report.

The claim counters are one tagged map, `snowplow_first_login_lane` (snowplow cache/first_login_lane_stats.go), which
the lane family's prefix `snowplow_first_login_lane_` never captured. The next paired run must say how often a
customer /call takes over a landing unit the lane had not started (the lane losing the race). Report only: never a
check, never a validity gate.
"""

from __future__ import annotations

import json

from bench import instr1717, load606
from tests.test_1717_instrument_gaps import T0, TOKEN, _mem

KEY = "snowplow_first_login_lane"
#: the /debug/vars member names snowplow publishes (stat tags of cache.FirstLoginLaneStats)
SNOWPLOW_STATS = ("rejected_not_ready_total", "rejected_duplicate_total", "landing_empty_total", "units_claimed_total",
                  "units_built_total", "units_promoted_total", "units_released_unbuilt_total",
                  "call_joined_claim_total", "call_promoted_total", "call_no_claim_total")


def _claims(k):
    """The tagged map at sample k: 81 claimed per class, the lane builds 60 and loses 20, releases 1."""
    return {"rejected_not_ready_total": 0, "rejected_duplicate_total": 0, "landing_empty_total": 0,
            "units_claimed_total": 81 * k, "units_built_total": 60 * k, "units_promoted_total": 20 * k,
            "units_released_unbuilt_total": k, "call_joined_claim_total": 30 * k, "call_promoted_total": 20 * k,
            "call_no_claim_total": 100 * k}


def _mem_claims(present=True):
    mem = _mem()
    for m in mem:
        if m["kind"] == "mem" and present:
            m["extra"][KEY] = _claims((m["t"] - T0) / 15)
    return mem


def test_the_stats_the_bench_reads_are_the_ones_snowplow_publishes():
    assert set(load606.LANE_CLAIMS_STATS) <= set(SNOWPLOW_STATS)
    assert {"units_promoted_total", "units_built_total", "units_claimed_total", "call_joined_claim_total",
            "call_promoted_total", "call_no_claim_total"} <= set(load606.LANE_CLAIMS_STATS)


def test_the_sampler_captures_the_tagged_claims_map_with_the_default_prefixes():
    pre = tuple(load606.RUN8_VARS_PREFIXES)
    assert not load606.prefixes_missing(pre)
    doc = {"memstats": {"HeapInuse": 1048576}, KEY: _claims(2), KEY + "_enqueued_total": 3}

    class S:
        def get(self, path, token):
            return load606.Response(200, json.dumps(doc).encode() if path == "/debug/vars" else b"", 1)
    got = load606.mem_sample(S(), TOKEN, pre)
    assert got["extra"][KEY] == _claims(2)
    assert got["extra"][KEY + "_enqueued_total"] == 3     # the lane family is still captured beside it
    # the gap this closes: the family prefix alone never matched the map's key
    assert KEY not in load606.mem_sample(S(), TOKEN, ("snowplow_first_login_lane_",))["extra"]


def test_the_report_gives_the_deltas_per_phase_and_how_often_the_lane_lost_the_race():
    r = instr1717.lane_claims_report(_mem_claims())
    assert r["result"] == "INFO" and r["status"] == "present" and r["restarts"] == 0
    allp = r["by_phase"]["all"]
    assert allp["units_claimed_total"] == 81 * 40 and allp["units_promoted_total"] == 20 * 40
    assert allp["call_joined_claim_total"] == 30 * 40 and allp["call_no_claim_total"] == 100 * 40
    assert set(r["by_phase"]) >= {"storm", "burst", "steady", "all"}
    assert r["derived"] == {"units_promoted_share_of_claimed": 0.2469, "units_built_share_of_claimed": 0.7407,
                            "calls_promoted_share_of_claim_calls": 0.4}


def test_a_sut_without_the_map_is_absent_not_zero():
    r = instr1717.lane_claims_report(_mem_claims(present=False))
    assert r["status"] == "absent" and r["mem_samples"] == 41 and "not zero" in r["why"]
    assert "by_phase" not in r and "derived" not in r


def test_it_is_report_only_never_a_check_or_a_validity_gate():
    with_claims = load606.evaluate([], [], [], mem=_mem_claims())
    without = load606.evaluate([], [], [], mem=_mem_claims(present=False))
    assert with_claims["report"]["first_login_lane_claims_report_only"]["status"] == "present"
    assert without["report"]["first_login_lane_claims_report_only"]["status"] == "absent"
    for v in (with_claims, without):
        names = [c["check"] for c in v["validity"] + v["checks"]]
        assert not any("claim" in n for n in names), names
    strip = lambda v: {k: v[k] for k in ("verdict", "validity", "checks") if k in v}  # noqa: E731
    assert json.dumps(strip(with_claims), sort_keys=True, default=str) == json.dumps(strip(without), sort_keys=True,
                                                                                      default=str)
