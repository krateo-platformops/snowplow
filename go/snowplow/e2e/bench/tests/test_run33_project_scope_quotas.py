"""Run 33 (2026-11-29): the launcher's quota pre-check passed, and GCE refused the run's forwarding rule 46 min in:

    Quota 'IN_USE_ADDRESSES' exceeded.  Limit: 14.0 globally.

The pre-check had read the REGIONAL quota only ("IN_USE_ADDRESSES in europe-west4: 1 of 24 used ... 23 free; the
run needs 6"). The project has a project-wide IN_USE_ADDRESSES limit as well (`compute project-info describe`:
14 of 14), which the clusters of the other regions fill. The rule, general: every quota the run consumes is checked at
every scope GCE enforces it, so a metric `regions describe` lists and `project-info describe` lists too is checked in
both. At the project's scope the fit is GCE's REPORTED usage and limit (the authoritative number): never the listed
count, never the larger of the two. The instance / forwarding-rule / address listings, over every region and the global
scope, only ATTRIBUTE the use (unique IPs by holder, both totals printed, a difference said).

No cloud call: the fake gcloud plays the live API (tests/fake_region.py).
"""

from __future__ import annotations

import json

import pytest

from bench import gcevm, gke
from tests import fake_region
from tests.fake_region import address, forwarding_rule, vm
from tests.test_gke_pvc_disks import NAME, _calls, fakes, quota_line  # noqa: F401  (fixture)

R = "europe-west4"
PROJECT = "operations-dev-krateo-io"


def _fp(runs: int = 1, lb: int = 1) -> gke.Footprint:
    spec = gke.default_spec(NAME)
    return sum((gke.footprint(spec, lb_services=lb) for _ in range(runs)), gke.Footprint())


def _project(**quotas: tuple[float, float]) -> dict:
    """FAKE_PROJECT_QUOTAS for {metric: (limit, usage)}."""
    return {"FAKE_PROJECT_QUOTAS": json.dumps([{"metric": m, "limit": lim, "usage": use}
                                               for m, (lim, use) in quotas.items()])}


def _run33_region(other_regions: int = 13) -> dict:
    """run 33's project: ONE VM in europe-west4 (24 limit), `other_regions` more in europe-west1 / europe-west3."""
    vms = [vm("gke-ours-0", zone="europe-west4-a")]
    vms += [vm(f"gke-other-{k}", zone="europe-west3-a" if k % 2 else "europe-west1-b") for k in range(other_regions)]
    return {"FAKE_REGION_INSTANCES": json.dumps(vms), "FAKE_REGION_FORWARDING_RULES": "[]",
            "FAKE_REGION_ADDRESSES": "[]", "FAKE_LIMIT_IN_USE_ADDRESSES": "24",
            **_project(IN_USE_ADDRESSES=(14.0, 14.0))}


def _lines(env: dict, fp=None) -> tuple[list[str], list[str]]:
    region = fake_region.quotas(env)
    listed = {k: fake_region.region_list(k, env) for k in fake_region.LISTS}
    return gke.region_fit({"region": region, "project": fake_region.project_quotas(env)}, fp or _fp(), listed)


def _in_use(lines: list[str]) -> list[str]:
    return [m for m in lines if m.startswith("IN_USE_ADDRESSES")]


# ─── the refusal ───────────────────────────────────────────────────────────

def test_run33_is_refused_before_anything_is_created_naming_both_readings_and_the_holders():
    """regional 1 of 24 (23 free, the run needs 6), project-wide 14 of 14: refused."""
    fits, refusals = _lines(_run33_region())
    assert any(m.startswith("IN_USE_ADDRESSES in europe-west4: 1 of 24 used") and "23 free; the run needs 6" in m
               for m in fits), fits
    [msg] = _in_use(refusals)
    assert msg.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 14 of 14 used"), msg
    assert "0 free; the run needs 6: 5 node external IP(s) + 1 LoadBalancer IP(s)" in msg
    assert "the regional reading is IN_USE_ADDRESSES in europe-west4: 1 of 24 used" in msg
    assert "held by (unique IPs): europe-west1: 7, europe-west3: 6, europe-west4: 1 = 14 unique external IP(s) listed; GCE reports 14" in msg, msg


def test_the_refusal_stops_gke_up_before_the_create(fakes, monkeypatch, capsys):  # noqa: F811
    for k, v in _run33_region().items():
        monkeypatch.setenv(k, v)
    assert gke.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"]) == 2
    err = capsys.readouterr().err
    assert f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 14 of 14 used" in err and "nothing was created" in err, err
    c = _calls(fakes)
    assert not any(x[:4] == ["gcloud", "container", "clusters", "create"] for x in c)
    # the project-wide count reads EVERY region's forwarding rules and addresses, not the cluster's region only
    for kind in ("forwarding-rules", "addresses"):
        reads = [x for x in c if x[:4] == ["gcloud", "compute", kind, "list"]]
        assert reads and not any("--regions" in x for x in reads), (kind, reads)


def _seven_of_fourteen() -> dict:
    """GCE reports 7 of 14 for the project while the listings hold 18 resources: 10 forwarding RULES on 3 IPs, 6
    reservations, 2 VMs. Per rule and per reservation that is 18 > 14; they are not 18 addresses charged to the quota."""
    rules = [forwarding_rule(f"w1-{k}", region="europe-west1", ip=f"35.9.9.{k % 3}") for k in range(10)]
    return {"FAKE_REGION_INSTANCES": json.dumps([vm("a"), vm("b", zone="europe-west1-b")]),
            "FAKE_REGION_FORWARDING_RULES": json.dumps(rules),
            "FAKE_REGION_ADDRESSES": json.dumps([address(f"r{k}", region="europe-west3") for k in range(6)]),
            **_project(IN_USE_ADDRESSES=(14.0, 7.0))}


def test_the_fit_is_gces_reported_usage_not_the_listed_count():
    """Reported 7 of 14 fits a need of 6 though the listings hold 18 by rule and reservation."""
    env = _seven_of_fourteen()
    listed = {k: fake_region.region_list(k, env) for k in fake_region.LISTS}
    assert sum(len(v) for v in listed.values()) == 18
    fits, refusals = _lines(env)
    assert not _in_use(refusals), refusals
    assert any(m.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 7 of 14 used, 7 free; the run needs 6")
               for m in fits), fits
    assert not any("listed:" in m for m in fits if "PROJECT-WIDE" in m)       # the line carries no listed count


def test_reported_14_of_14_refuses_whatever_the_listings_hold():
    """GCE's number refuses even when nothing is listed: the listing never lifts a refusal either."""
    env = {"FAKE_REGION_INSTANCES": "[]", "FAKE_REGION_FORWARDING_RULES": "[]", "FAKE_REGION_ADDRESSES": "[]",
           **_project(IN_USE_ADDRESSES=(14.0, 14.0))}
    [msg] = _in_use(_lines(env)[1])
    assert msg.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 14 of 14 used, 0 free; the run needs 6"), msg
    assert "nothing listed = 0 unique external IP(s) listed; GCE reports 14; they differ" in msg, msg


def test_two_rules_on_one_ip_are_one_address_and_a_global_rule_is_attributed_to_the_project():
    listed = {"instances": [vm("a")],
              "forwarding-rules": [forwarding_rule("r1", region="europe-west1", ip="35.1.1.1"),
                                   forwarding_rule("r2", region="europe-west1", ip="35.1.1.1"),         # same IP
                                   forwarding_rule("g1", region=None, ip="35.2.2.2"),                  # global
                                   forwarding_rule("internal", region="europe-west1", scheme="INTERNAL", ip="10.0.0.5")],
              "addresses": [address("res", region="europe-west1")]}
    holders = gke.address_holders(listed)
    assert {k: len(v) for k, v in holders.items()} == {"europe-west4": 1, "europe-west1": 2, "global": 1}
    assert "35.1.1.1" in holders["europe-west1"] and holders["global"] == {"35.2.2.2"}
    text = gke.held_by_scope(listed, 3.0)
    assert text.startswith("europe-west1: 2, europe-west4: 1, global: 1 = 4 unique external IP(s) listed; "
                           "GCE reports 3"), text
    assert "they differ" in text and "the fit uses GCE's 3" in text
    assert "they differ" not in gke.held_by_scope(listed, 4.0)


def test_a_reservation_in_another_region_is_attributed_not_decided():
    env = {"FAKE_REGION_INSTANCES": "[]", "FAKE_REGION_FORWARDING_RULES": "[]",
           "FAKE_REGION_ADDRESSES": json.dumps([address(f"r{k}", region="europe-west1") for k in range(10)]),
           **_project(IN_USE_ADDRESSES=(14.0, 10.0))}                      # GCE reports 10: 4 free < 6
    [msg] = _in_use(_lines(env)[1])
    assert "held by (unique IPs): europe-west1: 10 = 10 unique external IP(s) listed; GCE reports 10" in msg
    env.update(_project(IN_USE_ADDRESSES=(14.0, 0.0)))
    assert not _in_use(_lines(env)[1])                                       # GCE reports none: fits, listings aside


# ─── room: it passes ───────────────────────────────────────────────────────

def test_global_with_room_passes_and_says_so():
    env = {**_run33_region(), **_project(IN_USE_ADDRESSES=(24.0, 14.0))}      # 10 free >= 6
    fits, refusals = _lines(env)
    assert not _in_use(refusals), refusals
    assert any(m.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 14 of 24 used") and "10 free; the run needs 6"
               in m for m in fits), fits


def test_the_exact_boundary():
    """free == need fits, one less does not."""
    base = _run33_region()
    _, refusals = _lines({**base, **_project(IN_USE_ADDRESSES=(20.0, 14.0))})        # 6 free
    assert not _in_use(refusals)
    _, refusals = _lines({**base, **_project(IN_USE_ADDRESSES=(19.0, 14.0))})        # 5 free
    assert _in_use(refusals)


def test_a_project_that_lists_no_such_metric_has_no_project_wide_limit():
    project = fake_region.project_quotas({})
    project["quotas"] = [q for q in project["quotas"] if q["metric"] != "IN_USE_ADDRESSES"]
    listed = {k: [] for k in fake_region.LISTS}
    fits, refusals = gke.region_fit({"region": fake_region.quotas({}), "project": project}, _fp(), listed)
    assert not refusals and not any("PROJECT-WIDE" in m for m in fits if m.startswith("IN_USE_ADDRESSES"))


# ─── every other quota the run consumes, at every scope it is enforced ────

def test_every_regional_row_the_project_lists_too_is_checked_at_both_scopes():
    """The rule, not the one metric: a regional quota the project also lists is read in both."""
    fp = _fp()
    both = {m for row in gke.RUN_QUOTAS if row.source == "region" for m, _, _ in row.needs(fp)} & {
        q["metric"] for q in fake_region.project_quotas({})["quotas"]}
    assert {"IN_USE_ADDRESSES", "STATIC_ADDRESSES", "INSTANCE_TEMPLATES", "NETWORK_ENDPOINT_GROUPS"} <= both
    for metric in sorted(both):
        need = next(n for row in gke.RUN_QUOTAS for m, n, _ in row.needs(fp) if m == metric)
        if need == 0:
            continue
        # the project has `need - 1` free, the region plenty: refused at the project's scope, and only there
        env = _project(**{metric: (100.0, 100.0 - (need - 1))})
        fits, refusals = _lines(env, fp)
        hit = [m for m in refusals if m.startswith(f"{metric} PROJECT-WIDE in {PROJECT}")]
        assert hit, (metric, refusals)
        assert any(m.startswith(f"{metric} in europe-west4") for m in fits), (metric, fits)


def test_target_pools_and_health_checks_are_the_projects_and_the_run_consumes_them():
    """Run 33's project-info: TARGET_POOLS 41 of 50, HEALTH_CHECKS 39 of 75, both project-wide only. GKE < 1.37's
    external load balancers are target pool-based: one pool per LoadBalancer Service, one health check per cluster."""
    fp = _fp(runs=2, lb=2)                                    # a pair: 4 Services over 2 clusters
    needs = {m: n for row in gke.RUN_QUOTAS for m, n, _ in row.needs(fp)}
    assert needs["TARGET_POOLS"] == 4 and needs["HEALTH_CHECKS"] == 2
    _, refusals = _lines(_project(TARGET_POOLS=(50.0, 47.0)), fp)                   # 3 free < 4
    assert any(m.startswith(f"TARGET_POOLS in {PROJECT}: 47 of 50 used, 3 free; the run needs 4") for m in refusals)
    _, refusals = _lines(_project(TARGET_POOLS=(50.0, 46.0)), fp)
    assert not any(m.startswith("TARGET_POOLS") for m in refusals)
    _, refusals = _lines(_project(HEALTH_CHECKS=(75.0, 74.0)), fp)                  # 1 free < 2
    assert any(m.startswith(f"HEALTH_CHECKS in {PROJECT}: 74 of 75 used, 1 free; the run needs 2") for m in refusals)
    # GKE 1.37: backend services instead of target pools
    fp37 = gke.footprint(gke.default_spec(NAME, cluster_version="1.37"), lb_services=2)
    assert {m: n for row in gke.RUN_QUOTAS for m, n, _ in row.needs(fp37)}["TARGET_POOLS"] == 0


def test_every_project_row_names_a_metric_the_live_project_info_lists():
    listed = {q["metric"] for q in fake_region.project_quotas({})["quotas"]}
    fp = _fp()
    for row in gke.RUN_QUOTAS:
        if row.source == "project":
            assert {m for m, _, _ in row.needs(fp)} <= listed | {"CPUS_ALL_REGIONS"}, row.quota


# ─── a read that fails stays unknown ───────────────────────────────────────

def test_a_failed_project_read_is_still_a_refusal(fakes, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setenv("FAKE_FAIL_READ", "project-info")
    assert gke.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"]) == 2
    assert "could not read the project's quotas" in capsys.readouterr().err


# ─── the VM orchestrator's check (bench.gcevm) ─────────────────────────────

def test_a_vms_in_use_address_is_checked_project_wide_too(monkeypatch):
    env = _run33_region()
    answers = {
        "regions": fake_region.quotas(env),
        "project-info": fake_region.project_quotas(env),
        **{k: fake_region.region_list(k, env) for k in fake_region.LISTS},
    }

    def fake_gcloud(args, quiet=False):
        key = "regions" if args[1] == "regions" else ("project-info" if args[1] == "project-info" else args[1])
        return 0, json.dumps(answers[key]), ""

    monkeypatch.setattr(gcevm, "gcloud", fake_gcloud)
    fits, refusals = gcevm.quota_check(PROJECT, "europe-west4-a", (("IN_USE_ADDRESSES", 1, "its ephemeral external IP", ""),))
    assert any(m.startswith("IN_USE_ADDRESSES in europe-west4: 1 of 24") for m in fits), fits
    [msg] = refusals
    assert msg.startswith(f"IN_USE_ADDRESSES PROJECT-WIDE in {PROJECT}: 14 of 14 used") and "0 free" in msg
    assert "the regional reading is IN_USE_ADDRESSES in europe-west4: 1 of 24 used" in msg
    assert "held by (unique IPs): europe-west1: 7, europe-west3: 6, europe-west4: 1 = 14 unique external IP(s) listed; GCE reports 14" in msg
    # with room, the VM starts
    answers["project-info"] = fake_region.project_quotas({**env, **_project(IN_USE_ADDRESSES=(24.0, 14.0))})
    _, refusals = gcevm.quota_check(PROJECT, "europe-west4-a", (("IN_USE_ADDRESSES", 1, "its ephemeral external IP", ""),))
    assert not refusals


# ─── MUTANTS: each arm above must fail when the code is broken as run 33 was ──

def _check_run33_refused() -> bool:
    _, refusals = _lines(_run33_region())
    return bool(_in_use(refusals))


def test_mutant_no_project_scope_passes_run33(monkeypatch):
    """The pre-check as it was on run 33: regional only. The arm that refuses must not refuse."""
    assert _check_run33_refused()
    monkeypatch.setattr(gke, "_project_scope", lambda *a, **k: None)
    assert not _check_run33_refused()


def _with_row(monkeypatch, quota: str, **changes) -> None:
    monkeypatch.setattr(gke, "RUN_QUOTAS", tuple(gke.dataclasses.replace(r, **changes) if r.quota == quota else r
                                                 for r in gke.RUN_QUOTAS))


def _patch_project_fit(monkeypatch, decide) -> None:
    """quota_fit with the project's IN_USE_ADDRESSES decided by `decide(quotas, need, what, unit, real)`."""
    real = gke.quota_fit

    def mutated(q, m, need, what, unit="", listed=None):
        if q.get("name") == PROJECT and m == "IN_USE_ADDRESSES":
            return decide(q, need, what, unit, real)
        return real(q, m, need, what, unit, listed)

    monkeypatch.setattr(gke, "quota_fit", mutated)


def test_mutant_deciding_on_the_listed_count_refuses_a_run_that_fits(monkeypatch):
    """The first revision: the per-rule listed count (18) refused reported 7 of 14. The arm must fail the mutant."""
    env = _seven_of_fourteen()
    assert not _in_use(_lines(env)[1])
    _patch_project_fit(monkeypatch, lambda q, need, what, unit, real: real(q, "IN_USE_ADDRESSES", need, what, unit,
                                                                              (18, "per rule and reservation")))
    # listed 18 > reported 7: this mutant is max(listed, reported) too, so it covers the max() mutant as well
    assert _in_use(_lines(env)[1])


def test_mutant_listed_count_alone_lifts_a_refusal(monkeypatch):
    """Deciding on the listing (0 listed) would pass reported 14 of 14: the refusal arm fails it."""
    env = {"FAKE_REGION_INSTANCES": "[]", "FAKE_REGION_FORWARDING_RULES": "[]", "FAKE_REGION_ADDRESSES": "[]",
           **_project(IN_USE_ADDRESSES=(14.0, 14.0))}
    assert _in_use(_lines(env)[1])
    _patch_project_fit(monkeypatch, lambda q, need, what, unit, real: real(
        {**q, "quotas": [{**x, "usage": 0.0} if x["metric"] == "IN_USE_ADDRESSES" else x for x in q["quotas"]]},
        "IN_USE_ADDRESSES", need, what, unit))
    assert not _in_use(_lines(env)[1])


def test_mutant_per_rule_counting_overcounts_where_unique_ips_do_not():
    listed = {"instances": [], "forwarding-rules": [forwarding_rule("r1", ip="35.1.1.1"),
                                                      forwarding_rule("r2", ip="35.1.1.1")], "addresses": []}
    unique = sum(len(v) for v in gke.address_holders(listed).values())
    per_rule = sum(1 for r in listed["forwarding-rules"] if r.get("IPAddress"))      # what the mutant would count
    assert (unique, per_rule) == (1, 2)


def test_mutant_without_the_holders_or_the_regional_reading_is_caught(monkeypatch):
    [msg] = _in_use(_lines(_run33_region())[1])
    assert "held by (unique IPs):" in msg and "the regional reading is" in msg
    _with_row(monkeypatch, "IN_USE_ADDRESSES", held_by=None)
    [msg] = _in_use(_lines(_run33_region())[1])
    assert "held by (unique IPs):" not in msg                   # the mutant drops what holds the use: the arm's text check fails it


def test_mutant_strict_boundary_refuses_an_exact_fit(monkeypatch):
    """`free > need` for `free >= need`: test_the_exact_boundary's 6 free for a need of 6 would be refused."""
    real = gke.quota_fit
    monkeypatch.setattr(gke, "quota_fit", lambda q, m, need, *a, **k: real(q, m, need + 0.5, *a, **k))
    _, refusals = _lines({**_run33_region(), **_project(IN_USE_ADDRESSES=(20.0, 14.0))})   # exactly 6 free
    assert _in_use(refusals)
