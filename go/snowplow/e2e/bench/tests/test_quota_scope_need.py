"""The run's IN_USE_ADDRESSES need is stated per scope (#1641, 2026-11-30).

GCE's own numbers for operations-dev-krateo-io, read-only that day: `project-info describe` IN_USE_ADDRESSES usage 6 of
14, while 11 GKE node VMs and the osh-harness VM hold EXTERNAL ephemeral IPs, with 3 external forwarding rules (1 global
ingress, 2 regional LBs), 1 Cloud NAT auto IP and 3 RESERVED regional addresses: 6 = 3 forwarding rules + 3 reserved,
the 12 ephemeral VM IPs are not in the project-wide meter. Run 33's refusal ("Quota 'IN_USE_ADDRESSES' exceeded.
Limit: 14.0 globally", 13 leaked LB forwarding rules) and europe-west4's "1 of 24 used" agree: the node IPs count in the
REGIONAL meter. The fit still reads GCE's reported usage at each scope; only the need differs.

No cloud call: the fake gcloud plays the live API (tests/fake_region.py).
"""

from __future__ import annotations

import json

import pytest

from bench import gcevm, gke
from tests import fake_region
from tests.fake_region import address, forwarding_rule, vm
from tests.test_run33_project_scope_quotas import (PROJECT, _fp, _in_use, _lines, _project,  # noqa: F401
                                                   _with_row)


def _live_20261130() -> dict:
    vms = [vm("osh-harness", zone="europe-west4-a")]
    vms += [vm(f"gke-{k}", zone="europe-west1-b" if k % 2 else "europe-west3-a") for k in range(11)]
    return {"FAKE_REGION_INSTANCES": json.dumps(vms),
            "FAKE_REGION_FORWARDING_RULES": json.dumps([forwarding_rule("g-ingress", region=None, ip="35.1.1.1"),
                                                         forwarding_rule("lb1", region="europe-west1", ip="35.1.1.2"),
                                                         forwarding_rule("lb2", region="europe-west3", ip="35.1.1.3")]),
            "FAKE_REGION_ADDRESSES": json.dumps([address(f"r{k}", region="europe-west1") for k in range(3)]),
            "FAKE_LIMIT_IN_USE_ADDRESSES": "24", **_project(IN_USE_ADDRESSES=(14.0, 6.0))}


def test_two_arms_need_two_project_wide_and_ten_regionally_and_the_footprint_says_so():
    fp = _fp(runs=2)
    assert fp.in_use_need() == {"region": 10, "project": 2}
    assert fp.to_json()["in_use_addresses_need"] == {"region": 10, "project": 2}
    assert gke.Footprint.from_json(json.loads(json.dumps(fp.to_json()))) == fp
    with pytest.raises(ValueError):
        gke.Footprint.from_json({**fp.to_json(), "in_use_addresses_need": {"region": 10, "project": 12}})


def test_two_arms_fit_a_project_at_6_of_14_and_each_scope_names_its_need():
    fits, refusals = _lines(_live_20261130(), _fp(runs=2))
    assert not _in_use(refusals), refusals
    msg = next(m for m in fits if m.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 6 of 14 used, 8 free"))
    assert ("the run needs 2 (project-wide: forwarding rules + static addresses; node ephemeral IPs are not counted)"
            in msg), msg
    assert "2 LoadBalancer forwarding rule(s) + 0 static address(es) the bench reserves" in msg
    assert any(m.startswith("IN_USE_ADDRESSES in europe-west4: 1 of 24 used")
               and "the run needs 10 (regional: VM external IPs): 10 node external IP(s)" in m for m in fits), fits


def test_two_arms_are_refused_project_wide_at_13_of_14_naming_both_needs():
    env = {**_live_20261130(), **_project(IN_USE_ADDRESSES=(14.0, 13.0))}
    [msg] = _in_use(_lines(env, _fp(runs=2))[1])
    assert msg.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 13 of 14 used, 1 free; the run needs 2 "), msg
    assert "the regional need is a different one: the run needs 10 (regional: VM external IPs): 10 node external IP(s)" in msg
    assert not _in_use(_lines(env, _fp(runs=1))[1])             # one arm needs 1: the one free address


def test_regional_exhaustion_still_refuses_two_arms():
    env = {**_live_20261130(), "FAKE_LIMIT_IN_USE_ADDRESSES": "10"}        # 1 used, 9 free < 10
    fits, refusals = _lines(env, _fp(runs=2))
    [msg] = _in_use(refusals)
    assert msg.startswith("IN_USE_ADDRESSES in europe-west4: 1 of 10 used") and "the run needs 10" in msg, msg
    assert any(m.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 6 of 14 used") for m in fits)


def test_a_vms_ephemeral_ip_is_not_needed_project_wide(monkeypatch):
    env = {**_live_20261130(), **_project(IN_USE_ADDRESSES=(14.0, 14.0))}      # no free project-wide address
    answers = {"regions": fake_region.quotas(env), "project-info": fake_region.project_quotas(env),
               **{k: fake_region.region_list(k, env) for k in fake_region.LISTS}}
    monkeypatch.setattr(gcevm, "gcloud", lambda args, quiet=False: (0, json.dumps(answers[args[1]]), ""))
    fits, refusals = gcevm.quota_check(PROJECT, "europe-west4-a",
                                       (("IN_USE_ADDRESSES", 1, "its ephemeral external IP", ""),))
    assert not refusals, refusals
    assert any(m.startswith("IN_USE_ADDRESSES in europe-west4:") and "the VM needs 1" in m for m in fits)


def test_mutant_the_regional_need_applied_project_wide_is_caught(monkeypatch):
    assert not _in_use(_lines(_live_20261130(), _fp(runs=2))[1])
    _with_row(monkeypatch, "IN_USE_ADDRESSES", project_needs=None)             # the behaviour before this change
    fits, refusals = _lines(_live_20261130(), _fp(runs=2))
    assert any("PROJECT-WIDE" in m and "the run needs 10" in m for m in fits + refusals)
