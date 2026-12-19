"""Spot node pools (owner, Diego, 2026-12-19): every node pool of a bench cluster runs on Spot VMs, the
same shape (machine types and node counts unchanged), from run35e on. The coordinator VM (bench/vm606.py)
stays on standard provisioning.

  1. THE ARGS: `clusters create` (the default pool) and every `node-pools create` carry --spot; the
     spec's and the observed shape record say so per pool;
  2. THE READ-BACK: gke-up reads every pool's config.spot back from the describe after create and
     refuses (EXIT_NOT_SPOT, before anything else runs on the cluster) a pool that came up otherwise,
     a pool missing or extra, and a describe that does not answer;
  3. THE QUOTA: a Spot vCPU counts in PREEMPTIBLE_CPUS where the region GRANTS it (listed, limit > 0),
     else in its family's own quota (N2_CPUS), never both. The bench region's recorded listing
     (2026-10-25) lists PREEMPTIBLE_CPUS at limit 0: not granted, so N2_CPUS holds the whole need;
  4. PREEMPTION VOIDS THE RUN: a node preempted (or restarted, recreated, replaced, not Ready) between
     the up and the collect readings of the nodes makes the arm INVALID by environment
     (environment.node_restarts), and so does a reading that is missing or was not taken;
  5. THE PAIR: an arm whose node check FAILed voids the pair even when the candidate restarted (that restart may be
     the node's): INVALID over FAIL, with a precedence note; without a node_restarts FAIL a candidate restart
     FAILs the pair as before;
  6. THE UP READING is the node check's baseline: it must list exactly the asked nodes per pool, all Ready, or
     run606's up step fails (a failed reading too), before any paid hour is measured;
  7. MUTANTS: one per guard, each turns a check here red.

No cloud call: the fake gcloud / kubectl of tests/test_gke_pvc_disks.py and tests/test_run606_real_sequence.py
play GKE (tests/fake_gke_ops.py: a pool is Spot exactly when its create asked --spot) and the cluster's nodes.
"""

from __future__ import annotations

import copy
import io
import json
import subprocess
import sys
import types
from contextlib import redirect_stdout
from pathlib import Path

import pytest

from bench import custlat, gke, load606, nodes, vm606
from tests import fake_region
from tests.test_1171_run_quotas import granted_region
from tests.test_gke_pvc_disks import NAME, _calls, fakes, quota_line  # noqa: F401  (fixture)
from tests.manifests import old_evidence_manifest
from tests.test_run15_customer_latency import DIG_A, _write_run
from tests.test_run606_real_sequence import BENCH_DIR, harness  # noqa: F401  (fixture)

POOLS = ("default-pool", "snowplow", "loadgen")


def _spec(**kw):
    return gke.default_spec(NAME, now=1_800_000_000, loadgen_machine_type="n2-standard-16", **kw)


# ─── 1. the args ────────────────────────────────────────────────────────────

def _pool_creates(cmds):
    """{pool name: its create argv}: the cluster's create makes the default pool."""
    out = {}
    for a in cmds:
        if a[1:4] == ["container", "clusters", "create"]:
            out["default-pool"] = a
        elif a[1:4] == ["container", "node-pools", "create"]:
            out[a[4]] = a
    return out


def _spot_args_check(g=gke) -> list[str]:
    creates = _pool_creates(g.create_commands(g.default_spec(NAME, loadgen_machine_type="n2-standard-16")))
    bad = [n for n in POOLS if "--spot" not in creates.get(n, [])]
    return [f"{n}: no --spot" for n in bad] + ([] if set(creates) == set(POOLS) else [f"pools {sorted(creates)}"])


def test_every_pool_is_created_spot_with_the_same_shape():
    assert _spot_args_check() == []
    creates = _pool_creates(gke.create_commands(_spec()))
    shape = {n: (a[a.index("--machine-type") + 1], a[a.index("--num-nodes") + 1]) for n, a in creates.items()}
    # the shape is unchanged: 3 x n2-standard-8 platform, 1 x n2-standard-8 snowplow, 1 x n2-standard-16 loadgen
    assert shape == {"default-pool": ("n2-standard-8", "3"), "snowplow": ("n2-standard-8", "1"),
                     "loadgen": ("n2-standard-16", "1")}
    # no other provisioning flag rides along (preemptible is the legacy model; the bench asks Spot only)
    assert not any(t.startswith(("--preemptible", "--provisioning-model")) for a in creates.values() for t in a)
    assert "--spot" not in gke.create_commands(_spec())[-1]          # get-credentials is a read


def test_the_shape_records_say_spot_per_pool():
    asked = gke.cluster_shape(_spec())
    assert [(p["name"], p["spot"]) for p in asked["node_pools"]] == [(n, True) for n in POOLS]
    seen = gke.observed_shape({"name": NAME, "location": "europe-west4", "nodePools": [
        {"name": "default-pool", "config": {"machineType": "n2-standard-8", "spot": True}},
        {"name": "loadgen", "config": {"machineType": "n2-standard-16"}}]})     # the API leaves a false bool out
    assert [(p["name"], p["spot"]) for p in seen["node_pools"]] == [("default-pool", True), ("loadgen", False)]


def test_the_coordinator_vm_stays_standard():
    """bench/vm606.py's VM is not a node of the run: it must outlive a preemption, so no Spot flag."""
    argv = vm606.create_command("run35e", gke.DEFAULT_PROJECT, gke.DEFAULT_ZONE, 13, "/dev/null",
                                "2026-12-20T00:00:00Z")
    assert not any(t in ("--spot", "--preemptible") or t.startswith("--provisioning-model") for t in argv)


# ─── 2. the read-back ───────────────────────────────────────────────────────

def _describe(**pools):
    return {"name": NAME, "nodePools": [{"name": n, "config": {"machineType": "n2-standard-8",
                                                                **({"spot": True} if s else {})}}
                                        for n, s in pools.items()]}


def test_spot_check_reads_every_pool_back():
    spec = _spec()
    ok, why, got = gke.spot_check(_describe(**{n: True for n in POOLS}), spec)
    assert ok and why == "node pools as GKE reports them: default-pool Spot, snowplow Spot, loadgen Spot", why
    assert got == [{"name": n, "spot": True} for n in POOLS]
    for d, said in ((_describe(**{"default-pool": True, "snowplow": True, "loadgen": False}),
                     "loadgen: standard (config.spot is not true), asked Spot"),
                    (_describe(**{"default-pool": True, "snowplow": True}), "loadgen: not in the cluster"),
                    (_describe(**{n: True for n in (*POOLS, "extra")}), "extra: not a pool the run asked for"),
                    ({"name": NAME}, "default-pool: not in the cluster")):
        ok, why, _ = gke.spot_check(d, spec)
        assert not ok and said in why, why


def _verify_spot_with(g, rc, out):
    return g.verify_spot(_spec(), dry=False, timeout=5,
                         run=lambda argv, **kw: (kw["stderr_out"].append("ERROR: (gcloud) code=503") if rc else None,
                                                 (rc, out))[1])


def _timeout_run(argv, **kw):
    raise subprocess.TimeoutExpired(argv, kw.get("timeout"))


def _unread_check(g=gke) -> list[str]:
    bad = []
    ok, why = g.verify_spot(_spec(), dry=False, timeout=5, run=_timeout_run)
    if ok or "did not answer within 5 s: whether the pools are Spot is unknown" not in why:
        bad.append(f"a describe that timed out: {ok} {why}")
    for rc, out in ((1, ""), (0, "not json"), (0, "[]")):
        ok, why = _verify_spot_with(g, rc, out)
        if ok or "whether the pools are Spot is unknown" not in why:
            bad.append(f"rc={rc} out={out!r}: {ok} {why}")
    ok, why = _verify_spot_with(g, 0, json.dumps(_describe(**{n: True for n in POOLS})))
    return bad + ([] if ok else [f"a Spot cluster refused: {why}"])


def test_a_describe_that_does_not_answer_is_refused_never_spot():
    assert _unread_check() == []


def _gke_up(g, fakes: Path, monkeypatch, not_spot: str | None = None) -> tuple[int, list[list[str]], str]:
    """One gke-up --yes on the fakes, on a fresh cluster record (the pools its creates made, its exclusion, the
    calls), so one test can run the real module and then a mutant."""
    st = fakes / "state"
    for f in [*st.glob("pools-*.json"), *st.glob("maintenance-*.json"), st / "calls.jsonl"]:
        f.unlink(missing_ok=True)
    if not_spot:
        monkeypatch.setenv("FAKE_POOL_NOT_SPOT", not_spot)
    else:
        monkeypatch.delenv("FAKE_POOL_NOT_SPOT", raising=False)
    err = io.StringIO()
    with pytest.MonkeyPatch.context() as m:
        m.setattr(sys, "stderr", err)
        rc = g.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"])
    return rc, _calls(fakes), err.getvalue()


@pytest.fixture
def up(fakes, monkeypatch):  # noqa: F811
    return lambda g=gke, not_spot=None: _gke_up(g, fakes, monkeypatch, not_spot)


def _up_refuses_check(up, g=gke) -> list[str]:
    """gke-up on the fakes: a run asking Spot goes on; one whose pool GKE made standard is refused before
    anything runs on the cluster (no kubectl: the TTL CronJob, the proof, the install never start)."""
    bad = []
    rc, calls, err = up(g)
    if rc != 0:
        bad.append(f"a Spot cluster: gke-up exited {rc}: {err[-500:]}")
    if not any(c[:4] == ["gcloud", "container", "clusters", "describe"] for c in calls):
        bad.append("no read-back describe")
    return bad


def _refusal_check(up, g=gke) -> list[str]:
    rc, calls, err = up(g, "loadgen")
    bad = [] if rc == gke.EXIT_NOT_SPOT else [f"loadgen standard: gke-up exited {rc}"]
    if "node pools NOT as asked: " not in err or "loadgen: standard (config.spot is not true), asked Spot" not in err:
        bad.append(f"the refusal does not name the pool: {err[-500:]}")
    i = max((k for k, c in enumerate(calls) if c[:4] == ["gcloud", "container", "clusters", "describe"]), default=-1)
    if any(c[:1] == ["kubectl"] for c in calls[i + 1:]):
        bad.append("kubectl ran on the cluster after the refusal")
    return bad


def test_gke_up_reads_spot_back_and_goes_on(up):
    assert _up_refuses_check(up) == []


def test_gke_up_refuses_a_pool_gke_made_standard(up):
    assert _refusal_check(up) == []


def test_run606_names_the_refusal_exit():
    """run606's up: gke-up's non-zero exit fails the step (record_failure) and the EXIT trap tears the cluster
    down (CLUSTER_CREATED is set before the create): the refusal needs no exit code of its own there."""
    src = (BENCH_DIR / "run606.sh").read_text()
    assert '(( up_rc == 0 )) || { record_failure "up FAILED: gke-up exited ${up_rc}"; return 1; }' in src
    assert src.index("CLUSTER_CREATED=1") < src.index("python3 -m bench.gke gke-up")
    assert gke.EXIT_NOT_SPOT not in (0, 2, gke.EXIT_TTL_BACKSTOP_MISSING, gke.EXIT_EXCLUSION_MISSING)


# ─── 3. the quota ───────────────────────────────────────────────────────────

def _pair():
    spec = gke.default_spec(NAME, loadgen_machine_type="n2-standard-16")
    return gke.footprint(spec, lb_services=1) + gke.footprint(spec, lb_services=1)


def _lines(region):
    fits, refusals = gke.region_fit({"region": region, "project": fake_region.project_quotas({})}, _pair(),
                                    {k: [] for k in fake_region.LISTS})
    return fits, refusals


def _line(lines, metric):
    return next((m for m in lines if m.startswith(metric + " ")), None)


def test_the_footprint_counts_spot_vcpus():
    fp = _pair()
    assert fp.vcpus == fp.spot_vcpus == {"n2": 96}                  # two arms of 48 Spot n2 vCPUs
    assert gke.Footprint.from_json(json.loads(json.dumps(fp.to_json()))) == fp


def _ungranted_check(g=gke) -> list[str]:
    """The recorded region (PREEMPTIBLE_CPUS limit 0): never granted, so Spot counts in N2_CPUS, whole."""
    region = fake_region.quotas({})
    assert next(q for q in region["quotas"] if q["metric"] == "PREEMPTIBLE_CPUS")["limit"] == 0
    fits, refusals = g.region_fit({"region": region, "project": fake_region.project_quotas({})}, _pair(),
                                  {k: [] for k in fake_region.LISTS})
    bad = []
    n2 = _line(fits, "N2_CPUS")
    if not n2 or "96 of them Spot: the region grants no PREEMPTIBLE_CPUS" not in n2 or "the run needs 96 vCPUs" not in n2:
        bad.append(f"N2_CPUS: {n2}")
    if _line(fits + refusals, "PREEMPTIBLE_CPUS"):
        bad.append("PREEMPTIBLE_CPUS checked in a region that does not grant it")
    return bad + refusals


def _granted_check(g=gke) -> list[str]:
    """PREEMPTIBLE_CPUS granted: Spot vCPUs count there, all of them, and N2_CPUS holds none of them. N2_CPUS at
    196 of 200 used would refuse the pair if they counted there; 100 free PREEMPTIBLE_CPUS hold its 96."""
    region = granted_region(limit=150, usage=50)
    next(q for q in region["quotas"] if q["metric"] == "N2_CPUS")["usage"] = 196.0
    fits, refusals = g.region_fit({"region": region, "project": fake_region.project_quotas({})}, _pair(),
                                  {k: [] for k in fake_region.LISTS})
    bad = list(refusals)
    pre, n2 = _line(fits, "PREEMPTIBLE_CPUS"), _line(fits, "N2_CPUS")
    if not pre or not pre.startswith("PREEMPTIBLE_CPUS in europe-west4: 50 of 150 used, 100 free; the run needs 96"):
        bad.append(f"PREEMPTIBLE_CPUS: {pre}")
    if not n2 or "the run needs 0 vCPUs (n2 standard nodes; its 96 Spot vCPUs count in PREEMPTIBLE_CPUS" not in n2:
        bad.append(f"N2_CPUS: {n2}")
    # and a granted quota that is full refuses, naming it (a Spot VM cannot fall back to N2_CPUS there)
    _, refusals = g.region_fit({"region": granted_region(limit=150, usage=60),
                                "project": fake_region.project_quotas({})}, _pair(),
                               {k: [] for k in fake_region.LISTS})
    if not any(r.startswith("PREEMPTIBLE_CPUS in europe-west4: 60 of 150 used, 90 free; the run needs 96") for r in refusals):
        bad.append(f"a full PREEMPTIBLE_CPUS not refused: {refusals}")
    return bad


def test_spot_counts_in_n2_cpus_where_preemptible_cpus_is_not_granted():
    assert _ungranted_check() == []


def test_spot_counts_in_preemptible_cpus_where_it_is_granted():
    assert _granted_check() == []


def test_gke_up_reads_the_quota_and_says_which_it_used(fakes, capsys):  # noqa: F811
    rc = gke.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"])
    out = capsys.readouterr()
    assert rc == 0, out.err
    assert "N2_CPUS in europe-west4: 96 of 200 used, 104 free; the run needs 40 vCPUs (n2 nodes, 40 of them Spot: " \
           "the region grants no PREEMPTIBLE_CPUS, so Spot VMs count in the standard quota)" in out.out, out.out


# ─── 4. preemption voids the run ────────────────────────────────────────────

def _node(name, pool, boot="b0", uid=None, ready=True):
    return {"metadata": {"name": name, "uid": uid or "uid-" + name,
                         "labels": {nodes.POOL_LABEL: pool, nodes.ZONE_LABEL: "europe-west4-a",
                                    nodes.TYPE_LABEL: "n2-standard-8"}},
            "status": {"nodeInfo": {"bootID": f"{name}-{boot}"},
                       "conditions": [{"type": "Ready", "status": "True" if ready else "False"}]}}


CLUSTER = [("pool-0", "default-pool"), ("pool-1", "default-pool"), ("pool-2", "default-pool"),
           ("snowplow-0", "snowplow"), ("loadgen-0", "loadgen")]


def _reading(phase, t, **changes):
    """One node_platforms record; changes: node -> "boot" | "uid" | "gone" | "notready" | "new"."""
    items = []
    for n, p in CLUSTER:
        c = changes.get(n)
        if c == "gone":
            continue
        items.append(_node(n, p, boot="b1" if c == "boot" else "b0", uid=("uid2-" + n) if c == "uid" else None,
                           ready=c != "notready"))
    items += [_node(n, "default-pool") for n, c in changes.items() if c == "new"]
    return nodes.reading(phase, {"items": items}, {}, t=t)


CASES = {
    "rebooted (a Spot VM stopped and started again)": ({"loadgen-0": "boot"},
                                                       "loadgen-0 (loadgen) rebooted (boot ID loadgen-0-b0 -> loadgen-0-b1)"),
    "recreated": ({"snowplow-0": "uid"}, "snowplow-0 (snowplow) was recreated (Node uid uid-snowplow-0 -> uid2-snowplow-0)"),
    "gone": ({"pool-1": "gone"}, "pool-1 (default-pool) is gone (in the up reading, not at collect)"),
    "new": ({"pool-9": "new"}, "pool-9 (default-pool) is new (at collect, not in the up reading: a replacement)"),
    "not ready": ({"pool-2": "notready"}, "pool-2 (default-pool) is not Ready at collect"),
}


def _restart_check(g=nodes) -> list[str]:
    bad = []
    up = _reading("up", 1.0)
    chk = g.restart_check([up, _reading("collect", 2.0)])
    if chk["result"] != "PASS" or chk["value"] != 5:
        bad.append(f"unchanged nodes: {chk}")
    # the FIRST up reading is the baseline: a later up reading (a re-read) never replaces it
    chk = g.restart_check([up, _reading("up", 1.5, **{"loadgen-0": "boot"}),
                           _reading("collect", 2.0, **{"loadgen-0": "boot"})])
    if chk["result"] != "FAIL" or "loadgen-0 (loadgen) rebooted" not in str(chk.get("why")):
        bad.append(f"a later up reading taken as the baseline: {chk}")
    for case, (changes, said) in CASES.items():
        chk = g.restart_check([up, _reading("collect", 2.0, **changes)])
        if chk["result"] != "FAIL" or not chk["why"].startswith("INVALID by environment: a node was preempted (Spot)") \
                or said not in chk["why"]:
            bad.append(f"{case}: {chk}")
    return bad


def _undecided_check(g=nodes) -> list[str]:
    up, end = _reading("up", 1.0), _reading("collect", 2.0)
    no_boot = copy.deepcopy(end)
    no_boot["nodes"][0]["boot_id"] = None
    cases = {"no up reading": [end], "no collect reading": [up], "nothing": [],
             "up not taken": [nodes.reading("up", None, {}, nodes_why="kubectl get nodes exit 1", t=1.0), end],
             "collect listed no node": [up, nodes.reading("collect", {"items": []}, {}, t=2.0)],
             "a node without its boot ID": [up, no_boot]}
    bad = []
    for case, recs in cases.items():
        try:
            chk = g.restart_check(recs)
        except Exception as e:  # noqa: BLE001  (a check that crashes judges nothing)
            bad.append(f"{case}: {type(e).__name__}: {e}")
            continue
        if chk["result"] != "FAIL" or not chk["why"].startswith("INVALID by environment (undecided): "):
            bad.append(f"{case}: {chk}")
    return bad


def test_a_node_preempted_restarted_or_replaced_is_invalid_by_environment():
    assert _restart_check() == []


def test_a_reading_missing_or_untaken_is_undecided_never_pass():
    assert _undecided_check() == []


def _file_check(g=nodes, tmp=None) -> list[str]:
    """restart_check_file: a file that is missing, a directory, or holds a corrupt line never PASSes."""
    import tempfile
    d = Path(tmp or tempfile.mkdtemp())
    good = "".join(json.dumps(r) + "\n" for r in (_reading("up", 1.0), _reading("collect", 2.0)))
    (d / "corrupt.jsonl").write_text(good + "{not json\n")
    (d / "half.jsonl").write_text(good[:len(good) // 2])
    (d / "ok.jsonl").write_text(good)
    bad = []
    for path in (d / "missing.jsonl", d, d / "corrupt.jsonl", d / "half.jsonl", None):
        try:
            chk = g.restart_check_file(None if path is None else str(path))
        except Exception as e:  # noqa: BLE001
            bad.append(f"{path}: {type(e).__name__}: {e}")
            continue
        if chk["result"] != "FAIL" or not str(chk.get("why")).startswith("INVALID by environment (undecided): "):
            bad.append(f"{path}: {chk}")
    if g.restart_check_file(str(d / "ok.jsonl"))["result"] != "PASS":
        bad.append("a whole file of unchanged nodes did not PASS")
    return bad


def test_an_unreadable_or_corrupt_node_file_is_undecided_never_pass(tmp_path):
    assert _file_check(tmp=tmp_path) == []


# ─── 6. the up reading: the asked nodes, all Ready ──────────────────────────

def _up_check(g=nodes) -> list[str]:
    asked = {"default-pool": 3, "snowplow": 1, "loadgen": 1}
    bad = []
    if g.up_problems(_reading("up", 1.0), asked) != []:
        bad.append(f"the asked cluster: {g.up_problems(_reading('up', 1.0), asked)}")
    for case, rec, said in (
            ("a node missing", _reading("up", 1.0, **{"pool-2": "gone"}), "node pool default-pool: 2 node(s) listed, 3 asked"),
            ("a node more", _reading("up", 1.0, **{"pool-9": "new"}), "node pool default-pool: 4 node(s) listed, 3 asked"),
            ("not Ready", _reading("up", 1.0, **{"loadgen-0": "notready"}), "loadgen-0 (loadgen) is not Ready"),
            ("not read", nodes.reading("up", None, {}, nodes_why="kubectl get nodes exit 1", t=1.0),
             "the nodes were not read (kubectl get nodes exit 1)")):
        got = g.up_problems(rec, asked)
        if said not in got:
            bad.append(f"{case}: {got}")
    extra = g.up_problems(_reading("up", 1.0), {"default-pool": 3, "snowplow": 1})
    if "node pool loadgen: 1 node(s) listed, a pool not asked for" not in extra:
        bad.append(f"a pool not asked for: {extra}")
    return bad


def test_the_up_reading_must_be_the_asked_nodes_all_ready():
    assert _up_check() == []
    assert nodes.asked_pools(NAME, gke.DEFAULT_PROJECT, gke.DEFAULT_ZONE) == {"default-pool": 3, "snowplow": 1,
                                                                               "loadgen": 1}


def test_run606_fails_up_on_an_up_reading_that_is_not_the_asked_cluster():
    src = (BENCH_DIR / "run606.sh").read_text()
    assert '[[ "$phase" == "up" ]] && expect=(--expect-cluster "$RUN_NAME" --zone "$ZONE")' in src
    assert 'record_failure "up FAILED: the nodes read after gke-up are not the cluster the run asked for' in src
    # M5: the outer bound exceeds the reading's own, so the reading writes its record before any kill
    assert 'bounded "$(( COLLECT_TIMEOUT_S + 30 ))" python3 -m bench.nodes read' in src
    assert '--timeout-s "$COLLECT_TIMEOUT_S" ${expect[@]+"${expect[@]}"}' in src


@pytest.mark.parametrize("knob", ["FAKE_NODE_NOT_READY", "FAKE_NODES_FAIL"])
def test_run606_up_stops_when_the_up_reading_is_not_whole(harness, knob):  # noqa: F811
    env, state, _, tmp = harness
    env = dict(env, **{knob: "n1" if knob == "FAKE_NODE_NOT_READY" else "1"})
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True, timeout=600)
    log = (tmp / "out" / "run.log").read_text()
    assert p.returncode != 0
    assert "up FAILED: the nodes read after gke-up are not the cluster the run asked for, all Ready" in log, log[-3000:]
    assert ("n1 (snowplow) is not Ready" if knob == "FAKE_NODE_NOT_READY" else "the nodes were not read") in log
    assert "=== step psi ===" not in log                      # the run stops at up: nothing is installed or measured
    assert "cluster " + "snowplow-bench-1014-1300 deleted (gke-down OK)" in log   # and the cluster is torn down


def test_the_up_reading_and_the_last_collect_reading_are_compared_in_time_order():
    up = _reading("up", 1.0)
    later = _reading("collect", 3.0, **{"loadgen-0": "boot"})
    # the records in any order in the file: the up reading against the LAST collect reading, by time
    assert nodes.restart_check([later, _reading("collect", 2.0), up])["result"] == "FAIL"
    assert nodes.restart_check([_reading("collect", 2.0, **{"loadgen-0": "boot"}), up,
                                _reading("collect", 3.0)])["result"] == "PASS"


def test_the_identity_comes_from_kubectls_node_list():
    rows = nodes.node_rows({"items": [_node("n", "snowplow", ready=False)]})
    assert rows[0]["uid"] == "uid-n" and rows[0]["boot_id"] == "n-b0" and rows[0]["ready"] is False
    assert nodes.node_rows({"items": [{"metadata": {"name": "x"}}]})[0] | {} == {
        "node": "x", "pool": None, "bench_pool": None, "zone": None, "machine_type": None, "uid": None,
        "boot_id": None, "ready": False}
    assert "scheduling.provisioningModel" in nodes.DESCRIBE_FIELDS
    assert nodes.platform({"cpuPlatform": "Intel Ice Lake", "scheduling": {"provisioningModel": "SPOT"}},
                          None)["provisioning_model"] == "SPOT"


class _Flaky:
    """A Runner whose kubectl list fails `fails` times (rc 1), then answers the cluster's nodes."""

    def __init__(self, fails: int):
        self.fails, self.calls = fails, []

    def run(self, argv, timeout):
        self.calls.append(argv)
        if "nodes" in argv:
            if self.fails:
                self.fails -= 1
                return 1, b"", b"Unable to connect to the server: EOF", False
            return 0, json.dumps({"items": [_node(n, p) for n, p in CLUSTER]}).encode(), b"", False
        return 1, b"", b"NOT_FOUND", False


def test_a_failed_node_list_is_tried_again_within_the_bound():
    r = _Flaky(2)
    rec = nodes.read_live("collect", ["kubectl"], "p", 60, runner=r, sleep=lambda _s: None)
    assert rec["state"] == "read" and len(rec["nodes"]) == 5 and sum("nodes" in c for c in r.calls) == 3
    r = _Flaky(3)
    rec = nodes.read_live("collect", ["kubectl"], "p", 60, runner=r, sleep=lambda _s: None)
    assert rec["state"] == nodes.UNKNOWN and "(attempt 3 of 3)" in rec["why"], rec
    assert nodes.restart_check([_reading("up", 1.0), rec])["why"].startswith("INVALID by environment (undecided): ")


def _evaluate(tmp_path, recs) -> dict:
    tmp_path.mkdir(parents=True, exist_ok=True)
    d = tmp_path / "run"
    files = _write_run(d)
    f = tmp_path / "cluster-shape-nodes.jsonl"
    f.write_text("".join(json.dumps(r) + "\n" for r in recs))
    buf = io.StringIO()
    with redirect_stdout(buf):
        load606.main(["evaluate", *files, str(f), "--k6-out", str(d / "k6"), "--browser-out", str(d / "browser"),
                      "--browser-sessions", "5", "--no-viewers", "--expect-digest", DIG_A,
                      "--loadgen-job", old_evidence_manifest(d, 5), "--nodes", str(f)])
    return json.loads(buf.getvalue())


def test_evaluate_makes_a_preempted_run_invalid_and_says_which_node(tmp_path):
    clean = _evaluate(tmp_path / "a", [_reading("up", 1.0), _reading("collect", 2.0)])
    chk = next(c for c in clean["validity"] if c["check"] == nodes.RESTART_CHECK)
    assert chk["result"] == "PASS" and not any(r.startswith(nodes.RESTART_CHECK) for r in clean.get("invalid_reasons") or [])
    hit = _evaluate(tmp_path / "b", [_reading("up", 1.0), _reading("collect", 2.0, **{"loadgen-0": "boot"})])
    assert hit["verdict"] == "INVALID"
    assert any(r.startswith(f"{nodes.RESTART_CHECK}: INVALID by environment: a node was preempted (Spot)")
               and "loadgen-0 (loadgen) rebooted" in r for r in hit["invalid_reasons"]), hit["invalid_reasons"]


def test_run606_judges_the_node_readings_taken_before_teardown():
    src = (BENCH_DIR / "run606.sh").read_text()
    assert '--snowplow-env "$OUT/snowplow-env.json" --nodes "$OUT/cluster-shape-nodes.jsonl")' in src
    # the collect reading is taken in s_collect, which runs before gke-down (the teardown runs collect first)
    assert "  tracing_reading after\n  node_platforms collect\n" in src
    assert src.index("s_collect() {") < src.index("node_platforms collect") < src.index("s_evaluate() {")


def test_run606_a_node_preempted_mid_run_makes_the_verdict_invalid(harness):  # noqa: F811
    env, state, _, tmp = harness
    env = dict(env, FAKE_NODE_REBOOTED="n1")          # snowplow's node restarts after gke-up's reading
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True, timeout=600)
    v = json.loads((tmp / "out" / "verdict.json").read_text())
    assert v["verdict"] == "INVALID", (p.returncode, v.get("invalid_reasons"))
    assert any(r.startswith(f"{nodes.RESTART_CHECK}: INVALID by environment: a node was preempted (Spot)")
               and "n1 (snowplow) rebooted (boot ID boot-n1-0 -> boot-n1-1)" in r for r in v["invalid_reasons"])
    log = (tmp / "out" / "run.log").read_text()
    assert f"INVALID: {nodes.RESTART_CHECK}: INVALID by environment: a node was preempted (Spot)" in log
    # the teardown still ran, after the reading (the cluster is deleted at the end, as on every path)
    recs = [json.loads(ln) for ln in (tmp / "out" / "cluster-shape-nodes.jsonl").read_text().splitlines()]
    assert [r["phase"] for r in recs] == ["up", "collect"]


def test_run606_unpreempted_run_passes_the_node_check(harness):  # noqa: F811
    env, state, _, tmp = harness
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-2000:]
    v = json.loads((tmp / "out" / "verdict.json").read_text())
    chk = next(c for c in v["validity"] if c["check"] == nodes.RESTART_CHECK)
    assert chk["result"] == "PASS" and chk["value"] == 5


# ─── 5. the pair ────────────────────────────────────────────────────────────

def _pair_arms(tmp_path, *, node_fail: str | None, other_fail: bool = False) -> dict:
    """A pair whose candidate (B) restarted mid-run (snowplow pod REPLACED), and `node_fail` ("A", "B" or None)
    the arm whose own node check FAILed (a Spot preemption)."""
    from tests.test_pair_ready_time import DIG_B as PB, P14 as P, SHIFT, _down, _pair, _shift, _verdict
    _verdict(tmp_path / "a", P, DIG_A)
    _verdict(tmp_path / "b", _shift(_down(P, 900, 1100), SHIFT), PB)
    for x in ("a", "b"):
        v = json.loads((tmp_path / x / "verdict.json").read_text())
        if node_fail and x == node_fail.lower():
            v["verdict"] = "INVALID"
            v["validity"].append({"check": nodes.RESTART_CHECK, "result": "FAIL",
                                  "why": "INVALID by environment: a node was preempted (Spot) or restarted during "
                                         "the run, so the pods on it restarted cold and the load it carried was "
                                         "lost: n1 (snowplow) rebooted (boot ID b0 -> b1)"})
        if other_fail and x == "b":
            v["validity"].append({"check": "k6.stream_complete", "result": "FAIL", "why": "no end frame"})
        (tmp_path / x / "verdict.json").write_text(json.dumps(v))
    return _pair(tmp_path / "a", tmp_path / "b")


@pytest.mark.parametrize("arm", ["A", "B"])
def test_a_reclaimed_node_voids_the_pair_over_a_candidate_restart(tmp_path, arm):
    p = _pair_arms(tmp_path, node_fail=arm)
    assert p["verdict"] == "INVALID", (p["verdict"], p.get("notes"))
    assert p["candidate_restarts"]["result"] == "FAIL"                     # the FAIL's own reasons are kept
    assert any(r.startswith("customer_latency.pair.candidate_restarts") for r in p["fail_reasons"])
    assert any(n.startswith(f"PRECEDENCE: INVALID (a node of {arm}'s cluster was preempted or restarted") and
               "n1 (snowplow) rebooted" in n for n in p["notes"]), p["notes"]
    assert any(nodes.RESTART_CHECK in r for r in p["invalid_reasons"]), p["invalid_reasons"]


def test_without_a_node_restart_fail_a_candidate_restart_still_fails_the_pair(tmp_path):
    assert _pair_arms(tmp_path / "x", node_fail=None)["verdict"] == "FAIL"
    p = _pair_arms(tmp_path / "y", node_fail=None, other_fail=True)        # another INVALID reason: FAIL stands
    assert p["verdict"] == "FAIL" and not any(n.startswith("PRECEDENCE: INVALID (a node") for n in p["notes"])


# ─── 7. MUTANTS ─────────────────────────────────────────────────────────────

SOURCES = {m: (BENCH_DIR / "bench" / f"{m}.py").read_text() for m in ("gke", "nodes")}


def mutant(module: str, old: str, new: str) -> types.ModuleType:
    src = SOURCES[module]
    assert src.count(old) == 1, old
    name = f"bench_{module}_mutant_{abs(hash((old, new)))}"
    mod = types.ModuleType(name)
    mod.__file__ = str(BENCH_DIR / "bench" / f"{module}.py")
    sys.modules[name] = mod                  # dataclasses resolves the module's annotations through it
    exec(compile(src.replace(old, new), f"bench/{module}.py (mutant)", "exec"), mod.__dict__)
    return mod


MUTANTS = {
    "no --spot on the pools": ("gke", '        flags.append("--spot")', "        pass", "args"),
    "no --spot: the read-back refuses the run": ("gke", '        flags.append("--spot")', "        pass", "up"),
    "the read-back ignores config.spot": (
        "gke", "for n in want if n in have and have[n] != want[n]]", "for n in want if False]", "refusal"),
    "a describe that does not answer read as Spot": (
        "gke", '        return False, ("the describe after create "', '        return True, ("the describe after create "',
        "unread"),
    "Spot counted in N2_CPUS where PREEMPTIBLE_CPUS is granted": (
        "gke", "    granted = preemptible_cpus_granted(quotas)", "    granted = False", "granted"),
    "the CPU row not given the region's quotas": (
        "gke", 'RunQuota("<FAMILY>_CPUS", "region", "", _cpus_need, reads_quotas=True)',
        'RunQuota("<FAMILY>_CPUS", "region", "", _cpus_need, reads_quotas=False)', "granted"),
    "PREEMPTIBLE_CPUS listed at limit 0 read as granted": (
        "gke", 'return q is not None and float(q.get("limit") or 0) > 0', "return q is not None", "ungranted"),
    "a rebooted node not caught": ("nodes", '        elif a["boot_id"] != b["boot_id"]:', "        elif False:",
                                   "restart"),
    "a recreated node not caught": ("nodes", '        if a["uid"] != b["uid"]:', "        if False:", "restart"),
    "a node gone not caught": ("nodes", "    for k in sorted(set(first) - set(last)):", "    for k in []:", "restart"),
    "a new node not caught": ("nodes", "    for k in sorted(set(last) - set(first)):", "    for k in []:", "restart"),
    "a node not Ready not caught": ("nodes", '        if b.get("ready") is not True:', "        if False:", "restart"),
    "a missing reading read as no restart": ("nodes", "        if r is None:\n", "        if False:\n", "undecided"),
    "an untaken reading read as no restart": ("nodes", '        if r.get("state") != "read":', "        if False:",
                                              "undecided"),
    "a node without its identity read as unchanged": ("nodes", "    if no_id0 or no_id1:", "    if False:",
                                                      "undecided"),
    "a describe that timed out read as Spot": (
        "gke", '        return False, f"the describe after create did not answer within',
        '        return True, f"the describe after create did not answer within', "unread"),
    "the last up reading taken as the baseline": (
        "nodes", '    up = next((r for r in rs if r.get("phase") == "up"), None)',
        '    up = next((r for r in reversed(rs) if r.get("phase") == "up"), None)', "restart"),
    "an unreadable node file read as PASS": (
        "nodes", "    except (OSError, ValueError):\n        recs = []\n    return restart_check(",
        '    except (OSError, ValueError):\n        return {"check": RESTART_CHECK, "result": "PASS"}\n'
        "    return restart_check(", "file"),
    "the up reading's node counts not checked": (
        "nodes", "           if got.get(p, 0) != k]", "           if False]", "up_asked"),
    "the up reading's Ready not checked": (
        "nodes", '    out += [f"{_node_said(n)} is not Ready" for n in rec.get("nodes") or [] if n.get("ready") is not True]',
        "    out += []", "up_asked"),
}

CHECKS = {
    "args": lambda up, g: _spot_args_check(g),
    "up": lambda up, g: _up_refuses_check(up, g),
    "refusal": lambda up, g: _refusal_check(up, g),
    "unread": lambda up, g: _unread_check(g),
    "granted": lambda up, g: _granted_check(g),
    "ungranted": lambda up, g: _ungranted_check(g),
    "restart": lambda up, g: _restart_check(g),
    "undecided": lambda up, g: _undecided_check(g),
    "file": lambda up, g: _file_check(g),
    "up_asked": lambda up, g: _up_check(g),
}


@pytest.mark.parametrize("guard", sorted(MUTANTS))
def test_each_guard_has_a_mutant_that_the_checks_catch(up, guard):
    module, old, new, check = MUTANTS[guard]
    real = {"gke": gke, "nodes": nodes}[module]
    assert CHECKS[check](up, real) == [], guard            # the real code passes the check
    assert CHECKS[check](up, mutant(module, old, new)) != [], guard      # the mutant fails it


# ─── B1: a re-evaluation keeps the node check ───────────────────────────────

def test_reevaluate_derives_the_node_check_and_passes_it_in_run606s_place(tmp_path):
    from bench import reevaluate
    cases = {
        "identity": ("".join(json.dumps(r) + "\n" for r in (_reading("up", 1.0), _reading("collect", 2.0))), None, True),
        "old readings": (json.dumps({"kind": "node_platforms", "phase": "up", "state": "read", "nodes": []}) + "\n",
                         None, False),
        "lost readings, the log says": (None, f"[10:00:00] {reevaluate.NODE_BASELINE_LOG}\n", True),
        "an older bench": (None, "[10:00:00] === step settle ===\n", False),
        "nothing": (None, None, None),
    }
    for case, (jl, log, want) in cases.items():
        d = tmp_path / case.replace(" ", "_").replace(",", "")
        d.mkdir()
        if jl is not None:
            (d / "cluster-shape-nodes.jsonl").write_text(jl)
        if log is not None:
            (d / "run.log").write_text(log)
        assert reevaluate.derive(str(d))["nodes"][0] is want, case
    src = (BENCH_DIR / "run606.sh").read_text()
    assert f'log "{reevaluate.NODE_BASELINE_LOG}"' in src            # the marker the log fallback reads
    d = str(tmp_path / "identity")
    base = {"run8": (False, ""), "expect_digest": ("sha256:" + "ab" * 32, ""), "driver": ("tester", ""),
            "settle": (True, ""), "frontend": ("none", "")}
    on = reevaluate.argv_for(d, dict(base, nodes=(True, "")))
    i = on.index("--nodes")
    assert on[i + 1] == d + "/cluster-shape-nodes.jsonl"
    assert on[i - 2] == "--snowplow-env" and on[i + 2] == "--apf"     # run606's order
    assert "--nodes" not in reevaluate.argv_for(d, dict(base, nodes=(False, "")))
