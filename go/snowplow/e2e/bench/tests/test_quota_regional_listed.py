"""The regional LISTED IN_USE_ADDRESSES count is the set the regional meter counts (review of #1671).

europe-west3 on 2026-11-30: GCE's regional meter read 9 = its 9 VMs with an external IP, beside 6 regional LB forwarding
rules. The rules are in the PROJECT-WIDE meter only. Listing them regionally would count 15 where GCE reports 9 and
refuse an arm GCE allows. One definition per scope: the regional listing is VM external IPs plus addresses held by
neither a VM nor a forwarding rule (a reserved, unattached or router-held regional address: the docs say static
regional addresses count and no reading says whether an unattached one does, so it does); forwarding rules are listed
project-wide (gke.address_holders, attribution) only.
"""

from __future__ import annotations

import json

from bench import gke
from tests import fake_region
from tests.fake_region import forwarding_rule, vm
from tests.test_quota_scope_need import _in_use, _fp, _project, _with_row  # noqa: F401


def _west3(limit: float, reported: float = 9.0) -> tuple[dict, dict]:
    vms = [vm(f"gke-{k}", zone="europe-west3-a") for k in range(9)]
    rules = [forwarding_rule(f"lb{k}", region="europe-west3") for k in range(6)]
    region = fake_region.quotas({})
    region["name"] = "europe-west3"
    for q in region["quotas"]:
        if q["metric"] == "IN_USE_ADDRESSES":
            q["limit"], q["usage"] = limit, reported
    env = {"FAKE_REGION_INSTANCES": json.dumps(vms), "FAKE_REGION_FORWARDING_RULES": json.dumps(rules),
           "FAKE_REGION_ADDRESSES": "[]", **_project(IN_USE_ADDRESSES=(100.0, 6.0))}
    listed = {k: fake_region.region_list(k, env) for k in fake_region.LISTS}
    return {"region": region, "project": fake_region.project_quotas(env)}, listed


def _verdict(limit: float) -> tuple[list[str], list[str]]:
    quotas, listed = _west3(limit)
    fits, refusals = gke.region_fit(quotas, _fp(runs=1), listed)
    return _in_use(fits), _in_use(refusals)


def test_9_vm_ips_and_6_lb_rules_with_gce_reporting_9_fits_a_5_node_arm_when_gce_has_room():
    fits, refusals = _verdict(14.0)                      # 9 of 14: exactly the 5 the arm's nodes need
    assert not refusals, refusals
    assert any(m.startswith("IN_USE_ADDRESSES in europe-west3: 9 of 14 used (listed: 9 VM external IP(s) + 0 "
                            "address(es) held by neither = 9; GCE reports 9), 5 free; the run needs 5")
               for m in fits), fits


def test_the_same_region_still_refuses_when_gce_reports_no_room():
    _, refusals = _verdict(13.0)                         # 4 free < 5
    [msg] = refusals
    assert msg.startswith("IN_USE_ADDRESSES in europe-west3: 9 of 13 used") and "4 free; the run needs 5" in msg, msg


def test_forwarding_rules_are_listed_project_wide_only():
    _, listed = _west3(14.0)
    assert gke.in_use_addresses(listed, "europe-west3") == (9, "9 VM external IP(s) + 0 address(es) held by neither")
    assert len(gke.address_holders(listed)["europe-west3"]) == 15      # 9 VM IPs + 6 rules, for attribution


def test_mutant_re_adding_the_forwarding_rules_regionally_refuses_what_gce_allows(monkeypatch):
    assert not _verdict(14.0)[1]
    real = gke.in_use_addresses

    def with_rules(listed, region):
        n, why = real(listed, region)
        return n + sum(1 for r in listed["forwarding-rules"] if gke._in_region(r.get("region"), region)), why

    _with_row(monkeypatch, "IN_USE_ADDRESSES", used=with_rules)         # the row holds the function it was built with
    assert _verdict(14.0)[1]
