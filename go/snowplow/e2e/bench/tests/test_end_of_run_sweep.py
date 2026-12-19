"""The end-of-run sweep (owner, 2026-12-17): every GKE cluster a bench run creates is gone at the end of the run,
pass or fail, with its PVC disks, its load balancers' leftovers, its VMs and its kubeconfig (bench/sweep.py).

  1. EACH KIND: what is this run's is deleted, what is another cluster's is left alone, by identifiers GKE
     wrote for the cluster, never a name prefix: the project's own firewall rules of 2026-11-12
     (tests/fixtures/firewalls_bench_20261112.json) hold snowplow-bench-run24n1 AND snowplow-bench-run24n1b,
     whose names share that prefix;
  2. LOUD: a list that fails (as real gcloud fails with the partial-error property false), a delete that
     leaves the item, an item in use, or a cluster still listed: never "clean", exit non-zero, the record says;
  3. NEVER krateo-057, krateo-demo, a forbidden or a non-snowplow-bench name;
  4. --expired: only runs whose cluster is gone (listed AFTER the leftovers) and past their TTL;
  5. the kubeconfig goes; the dry modes delete nothing (--print-only calls nothing);
  6. run606.sh: the sweep runs after gke-down on every exit path and its failure makes the run exit non-zero;
     the expired sweep runs at the start of `up`, before anything is created;
  7. MUTANTS: one per guard, each turns a check here red.

No cloud call: a fake gcloud on PATH plays GCE (its lists, its deletes) and GKE's cluster list.
"""

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
import tempfile
import textwrap
import time
import types
from pathlib import Path

import pytest

from bench import gke, sweep
from tests.test_run606_real_sequence import (BENCH_DIR, RUN_NAME as HARNESS_RUN, SWEEP_TAIL, TEARDOWN_TAIL,  # noqa: F401
                                             _calls as _harness_calls, harness)

FIX = Path(__file__).resolve().parent / "fixtures"
LIVE = json.loads((FIX / "firewalls_bench_20261112.json").read_text())["rules"]
PROJECT = gke.DEFAULT_PROJECT
PARTIAL = "CLOUDSDK_COMPUTE_ALLOW_PARTIAL_ERROR"
API = f"https://www.googleapis.com/compute/v1/projects/{PROJECT}"
R, Z = "europe-west4", "europe-west4-a"

# the project's real bench clusters of 2026-11-12, named as run606_pair.sh names them: <run>-<the bench commit's
# sha8> (c2967676 is this repository's merge of #1349); GKE's node tag adds ONE hash of its own (c03bb5d8)
OURS = "snowplow-bench-run24n1-c2967676"
TWIN = "snowplow-bench-run24n1b-c2967676"     # a live cluster whose name shares ours up to "run24n1"
SHALESS = "snowplow-bench-run24n1"            # our run's name without its sha8
TAG = "gke-snowplow-bench-run24n1-c2967676-c03bb5d8-node"           # the fixture's, read from the project
TWIN_TAG = "gke-snowplow-bench-run24n1b-c2967676-d0278485-node"
CUID, TWIN_CUID = "4cbfae1c54819e83", "591f79338590b13e"
LB_FW = "aeecd17d1dd5947939b8fef6b9a72471"      # named by our own k8s-fw rule (the fixture's)
TWIN_LB = "accc1aebf4c5348e69bd062e31c5d1c8"    # the twin's
LB_REC = gke.lb_address_name("0c2f7a10-5b8e-4d6a-9f31-27c4e8a1b9d0")   # recorded by gke-down from our Service
OTHER_LB = "a" + "1" * 31
ID_OURS = "d8cac43bc0ac45d28fe8bdd1ccbe101a68fc42887613486d883c5066a9fc7796"
ID_PREV = "1a37d77f990840b4b94ce7bd6c3ab9faae8ec5029701420687056e120bff8fed"   # an earlier cluster of the same name
B32, PREV_B32 = gke.cluster_id_b32({"id": ID_OURS}), gke.cluster_id_b32({"id": ID_PREV})
# a margin no suite outlasts, either way: this is read at import, and the CI suite runs for over an hour, so a one-hour
# FUTURE was in the past by the time this test ran (0e4f260b's bench job swept the "young" run)
PAST, FUTURE = str(int(time.time()) - 30 * 86400), str(int(time.time()) + 30 * 86400)


def bench_labels(name, ttl=PAST):
    """GKE's labels on a node or PVC disk of a bench cluster: its own, and the cluster's resource labels."""
    return {"goog-k8s-cluster-name": name, "goog-k8s-cluster-location": R, **gke.BENCH_LABELS,
            "owner": "t", gke.TTL_LABEL: ttl}


def _fw(name, tags, desc=None):
    return {"name": name, "targetTags": tags, "network": f"{API}/global/networks/default",
            **({"description": json.dumps(desc)} if desc else {})}


def _regional(name, region=R, **kw):
    return {"name": name, "region": f"{API}/regions/{region}", **kw}


def _zonal(name, zone=Z, **kw):
    return {"name": name, "zone": f"{API}/zones/{zone}", **kw}


def world() -> dict:
    """Everything the project lists: this run's leftovers, a live twin's, 057's, the demo's, the vm606 VM's."""
    # GCE answers a description as a string; the fixture keeps its kubernetes.io keys as an object
    fws = [_fw(r["name"], r["targetTags"], r.get("description")) for r in LIVE]
    fws += [
        _fw("gke-krateo-057-1a2b3c4d-all", ["gke-krateo-057-1a2b3c4d-node"]),
        _fw("k8s-fw-" + OTHER_LB, ["gke-krateo-demo-11111111-node"],
            {"kubernetes.io/service-name": "krateo-system/frontend"}),
        # a gone cluster whose name extends ours (a retry of the run): its rules are its own
        _fw(f"gke-{OURS}-retry-1a2b3c4d-all", [f"gke-{OURS}-retry-1a2b3c4d-node"]),
        _fw("allow-debug", [TAG]),                              # someone's own rule on our nodes: not GKE's
        _fw("k8s-fw-mixed", [TAG, "some-other-tag"]),           # targets something else as well
        _fw(f"k8s-fw-{LB_REC}", ["gke-snowplow-bench-run24n1-trunc-node"]),   # recorded name, untagged shape
    ]
    return {
        "firewall-rules": fws,
        "forwarding-rules": [_regional(LB_FW), _regional(LB_REC), _regional(TWIN_LB), _regional(OTHER_LB),
                             _regional("k8s2-4cbfae1c-krateo-s-frontend-abcd1234")],
        "target-pools": [_regional(LB_FW), _regional(TWIN_LB), _regional(OTHER_LB)],
        "backend-services": [_regional(LB_REC), _regional(TWIN_LB), {"name": OTHER_LB}],
        "health-checks": [{"name": LB_REC}, {"name": f"k8s-{TWIN_CUID}-node"}, {"name": OTHER_LB}],
        "http-health-checks": [{"name": f"k8s-{CUID}-node"}, {"name": LB_FW}, {"name": f"k8s-{TWIN_CUID}-node"},
                               {"name": "k8s-0000000000000000-node"}],
        "addresses": [_regional(LB_FW, status="RESERVED"), _regional(LB_REC, status="RESERVED"),
                      _regional(TWIN_LB, status="RESERVED"), {"name": OTHER_LB, "status": "RESERVED"}],
        "instances": [
            _zonal("gke-snowplow-bench-run24n1-default-pool-c03bb5d8-abcd", labels=bench_labels(OURS), tags={"items": [TAG]}),
            _zonal("gke-snowplow-bench-run24n1b-default-pool-d0278485-wxyz", labels=bench_labels(TWIN, FUTURE)),
            _zonal("by-hand-vm", labels={"goog-k8s-cluster-name": OURS}),     # our name label, no bench labels
            _zonal("gke-krateo-057-default-pool-1a2b3c4d-0001", zone="europe-west3-a",
                   labels={"goog-k8s-cluster-name": "krateo-057", **gke.BENCH_LABELS, gke.TTL_LABEL: PAST}),
            _zonal("snowplow-bench-orch-run24e", labels={"owner": "snowplow-bench"}),
        ],
        "disks": [
            _zonal("pvc-ours", labels=dict(bench_labels(OURS), **{"cluster-id-gke-io": B32})),
            _zonal("pvc-ours-id-only", labels={"cluster-id-gke-io": B32}),          # #954: provisioned late
            _zonal("pvc-same-name-earlier", labels=dict(bench_labels(OURS), **{"cluster-id-gke-io": PREV_B32})),
            _zonal("pvc-our-id-other-name", labels={"goog-k8s-cluster-name": "snowplow-bench-other",
                                                    "cluster-id-gke-io": B32}),
            _zonal("pvc-twin", labels=bench_labels(TWIN, FUTURE)),
            _zonal("pvc-057", zone="europe-west3-a", labels={"goog-k8s-cluster-name": "krateo-057",
                                                             **gke.BENCH_LABELS, gke.TTL_LABEL: PAST}),
            _zonal("pvc-unlabelled"),
        ],
    }


LIVE_CLUSTERS = [{"name": TWIN}, {"name": "krateo-057"}, {"name": "krateo-demo"}]

# what the in-run sweep (gke-down's record: LB_REC and the cluster's id) deletes of world(), per kind
OURS_RULES = {r["name"] for r in LIVE if r["targetTags"] == [TAG]}
EXPECTED = {
    "firewall-rules": OURS_RULES | {f"k8s-fw-{LB_REC}"},
    "forwarding-rules": {LB_FW, LB_REC},
    "target-pools": {LB_FW},
    "backend-services": {LB_REC},
    "health-checks": {LB_REC},
    "http-health-checks": {f"k8s-{CUID}-node", LB_FW},
    "addresses": {LB_FW, LB_REC},
    "instances": {"gke-snowplow-bench-run24n1-default-pool-c03bb5d8-abcd"},
    "disks": {"pvc-ours", "pvc-ours-id-only"},
}
RECORD = {"cluster": OURS, "cluster_id_b32": B32,
          "lb_services": [{"service": "krateo-system/frontend", "uid": "0c2f7a10-5b8e-4d6a-9f31-27c4e8a1b9d0",
                           "address": LB_REC}]}

FAKE = textwrap.dedent("""\
    #!/usr/bin/env python3
    # a fake gcloud: GCE's lists and deletes over $FAKE_STATE/<kind>.json, GKE's cluster list
    import fcntl, json, os, sys
    st = os.environ["FAKE_STATE"]
    _lock = open(os.path.join(st, ".lock"), "w")
    fcntl.flock(_lock, fcntl.LOCK_EX)          # one call at a time: two sweeps at once read and write the same state
    a = sys.argv[1:]
    with open(os.path.join(st, "calls.jsonl"), "a") as fh:
        fh.write(json.dumps({"argv": a, "partial_error": os.environ.get("%(partial)s")}) + "\\n")
    def flag(f):
        return a[a.index(f) + 1] if f in a else None
    def load(kind):
        p = os.path.join(st, kind + ".json")
        return json.load(open(p)) if os.path.exists(p) else []
    if a[:3] == ["container", "clusters", "list"]:
        if os.environ.get("FAKE_CLUSTERS_FAIL"):
            sys.stderr.write("ERROR: (gcloud.container.clusters.list) PERMISSION_DENIED\\n"); sys.exit(1)
        print(json.dumps(load("clusters")))
        if os.environ.get("FAKE_RACE"):        # a cluster made right after this list, and its firewall rule
            json.dump(load("clusters") + [{"name": "snowplow-bench-racer"}], open(os.path.join(st, "clusters.json"), "w"))
            json.dump(load("firewall-rules") + [{"name": "gke-snowplow-bench-racer-11111111-all",
                                                 "targetTags": ["gke-snowplow-bench-racer-11111111-node"]}],
                      open(os.path.join(st, "firewall-rules.json"), "w"))
        sys.exit(0)
    if a[:1] == ["compute"] and a[2:3] == ["list"]:
        if a[1] in (os.environ.get("FAKE_FAIL_KINDS") or "").split(","):
            # real gcloud (SDK 561) on a list whose requests failed: rc 0, [] and a WARNING unless the
            # partial-error property is false, then rc 1 and an ERROR
            sys.stdout.write("[]\\n")
            if (os.environ.get("%(partial)s") or "").lower() == "false":
                sys.stderr.write("ERROR: (gcloud.compute." + a[1] + ".list) Some requests did not succeed:\\n"); sys.exit(1)
            sys.stderr.write("WARNING: Some requests did not succeed.\\n"); sys.exit(0)
        # FAKE_DELETE_SLOW=<kind>:<n>: a deleted item is still listed by the next n lists (GCE carrying the delete out)
        slow = json.load(open(os.path.join(st, "slow.json"))) if os.path.exists(os.path.join(st, "slow.json")) else {}
        rows, out = load(a[1]), []
        for r in rows:
            k = a[1] + "/" + r["name"]
            if k in slow and slow[k] <= 0:
                continue
            if k in slow:
                slow[k] -= 1
            out.append(r)
        json.dump(slow, open(os.path.join(st, "slow.json"), "w"))
        json.dump([r for r in rows if r in out], open(os.path.join(st, a[1] + ".json"), "w"))
        print(json.dumps(out)); sys.exit(0)
    if a[:1] == ["compute"] and a[2:3] == ["delete"]:
        if a[1] in (os.environ.get("FAKE_DELETE_NOOP") or "").split(","):
            sys.exit(0)                          # answers OK and leaves it
        names = []
        for t in a[3:]:
            if t.startswith("-"):
                break
            names.append(t)
        def at(item):
            if flag("--zone"):
                return str(item.get("zone", "")).rsplit("/", 1)[-1] == flag("--zone")
            if flag("--region"):
                return str(item.get("region", "")).rsplit("/", 1)[-1] == flag("--region")
            return not item.get("zone") and not item.get("region")
        rows = load(a[1])
        hit = [r for r in rows if r["name"] in names and at(r)]
        slow_kind, _, n = (os.environ.get("FAKE_DELETE_SLOW") or "::").partition(":")
        if a[1] == slow_kind:
            p = os.path.join(st, "slow.json")
            slow = json.load(open(p)) if os.path.exists(p) else {}
            busy = [r["name"] for r in hit if a[1] + "/" + r["name"] in slow]
            for r in hit:
                slow.setdefault(a[1] + "/" + r["name"], int(n))
            json.dump(slow, open(p, "w"))
            if busy:                             # GCE: a delete of a resource already being deleted is refused
                sys.stderr.write("ERROR: (gcloud.compute." + a[1] + ".delete) The resource is not ready\\n"); sys.exit(1)
            sys.exit(0)
        if len(hit) < len(names):                # another sweep deleted some first: GCE answers 404 for those
            json.dump([r for r in rows if r not in hit], open(os.path.join(st, a[1] + ".json"), "w"))
            sys.stderr.write("ERROR: (gcloud.compute." + a[1] + ".delete) Could not fetch resource: not found\\n")
            sys.exit(1)
        json.dump([r for r in rows if r not in hit], open(os.path.join(st, a[1] + ".json"), "w"))
        sys.exit(0)
    sys.stderr.write("fake gcloud: unexpected call\\n"); sys.exit(2)
    """) % {"partial": PARTIAL}


@pytest.fixture
def gce(tmp_path, monkeypatch):
    b = tmp_path / "bin"
    b.mkdir()
    (b / "gcloud").write_text(FAKE)
    (b / "gcloud").chmod(0o755)
    st = tmp_path / "state"
    st.mkdir()
    monkeypatch.setenv("PATH", f"{b}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_STATE", str(st))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv(PARTIAL, raising=False)
    for k in ("FAKE_FAIL_KINDS", "FAKE_DELETE_NOOP", "FAKE_CLUSTERS_FAIL", "FAKE_RACE", "FAKE_DELETE_SLOW"):
        monkeypatch.delenv(k, raising=False)
    seed(st, world(), LIVE_CLUSTERS)
    kdir = tmp_path / "home" / ".kube" / "snowplow-bench"
    kdir.mkdir(parents=True)
    return st


def seed(st: Path, w: dict, clusters: list) -> None:
    for kind, rows in w.items():
        (st / f"{kind}.json").write_text(json.dumps(rows))
    (st / "clusters.json").write_text(json.dumps(clusters))


def names(st: Path, kind: str) -> set:
    p = st / f"{kind}.json"
    return {r["name"] for r in json.loads(p.read_text())} if p.exists() else set()


def calls(st: Path) -> list[dict]:
    p = st / "calls.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def deletes(st: Path) -> list[list[str]]:
    return [c["argv"] for c in calls(st) if c["argv"][:1] == ["compute"] and c["argv"][2:3] == ["delete"]]


def kubeconfig(name: str, project: str = PROJECT) -> Path:
    """The run's kubeconfig as get-credentials writes it: one context, gke_<project>_<region>_<name>."""
    p = Path(os.environ["HOME"]) / ".kube" / "snowplow-bench" / f"{name}.kubeconfig"
    ctx = f"gke_{project}_{R}_{name}"
    p.write_text(f"apiVersion: v1\nkind: Config\ncurrent-context: {ctx}\ncontexts:\n- name: {ctx}\n"
                 f"  context: {{cluster: {ctx}, user: {ctx}}}\n")
    return p


SLEPT: list[float] = []


def run_ours(mod=sweep, *, record=RECORD, yes=True, name=OURS, kubeconfig=None):
    log: list[str] = []
    rc, rec = mod.sweep_run(name, project=PROJECT, yes=yes, record_in=copy.deepcopy(record), log=log.append,
                            kubeconfig=kubeconfig, sleep=SLEPT.append)
    return rc, rec, log


def violations(st: Path, rc: int, rec: dict, *, expected=EXPECTED, want_rc=0) -> list[str]:
    """What the in-run sweep did wrong over world(): anything of another cluster's deleted, anything of ours
    left, a wrong exit code or outcome."""
    bad = []
    w = world()
    for kind in sweep.KINDS:
        before = {r["name"] for r in w[kind]}
        gone = before - names(st, kind)
        if gone - expected.get(kind, set()):
            bad.append(f"{kind}: deleted what is not this run's: {sorted(gone - expected.get(kind, set()))}")
        if expected.get(kind, set()) - gone:
            bad.append(f"{kind}: left this run's: {sorted(expected.get(kind, set()) - gone)}")
    if rc != want_rc:
        bad.append(f"rc {rc}, not {want_rc}")
    return bad


# ─── 1. each kind: this run's deleted, another cluster's left alone ────────

@pytest.mark.parametrize("kind", sweep.KINDS)
def test_each_kind_deletes_this_runs_and_leaves_another_clusters(gce, kind):
    rc, rec, log = run_ours()
    gone = {r["name"] for r in world()[kind]} - names(gce, kind)
    assert gone == EXPECTED[kind], (kind, sorted(gone))
    assert violations(gce, rc, rec) == [], rec["problems"]
    assert rec["outcome"].startswith("clean"), rec["outcome"]
    assert {(g["kind"], g["name"]) for g in rec["gone"] if g["kind"] == kind} == {(kind, n) for n in EXPECTED[kind]}
    assert rec["remaining"] == [] and rec["unknown"] == []


def test_every_selection_says_why_and_names_no_other_cluster(gce):
    rc, rec, log = run_ours()
    assert rc == 0
    whys = {(f["kind"], f["name"]): f["why"] for f in rec["found"]}
    assert whys[("firewall-rules", f"k8s-fw-{LB_FW}")] == f"targets only this cluster's nodes ({TAG})"
    assert "recorded from this cluster's Service krateo-system/frontend" in whys[("addresses", LB_REC)]
    assert f"named by this cluster's firewall rule k8s-fw-{LB_FW}" in whys[("target-pools", LB_FW)]
    assert CUID in whys[("http-health-checks", f"k8s-{CUID}-node")]
    assert "id" in whys[("disks", "pvc-ours-id-only")]
    ident = rec["identities"][0]
    assert ident["node_tags"] == [TAG] and ident["cluster_uids"] == [CUID]
    blob = json.dumps(rec["found"])
    for other in (TWIN_TAG, TWIN_LB, TWIN_CUID, "krateo-057", "krateo-demo", OTHER_LB, "pvc-twin"):
        assert other not in blob, other
    # every list is project-wide and unfiltered, and every compute list ran with the partial-error property false
    lists = [c for c in calls(gce) if c["argv"][:1] == ["compute"] and c["argv"][2:3] == ["list"]]
    assert lists and all("--filter" not in c["argv"] and c["partial_error"] == "false" for c in lists)
    # one delete per kind and location, in dependency order, by exact names
    order = [d[1] for d in deletes(gce)]
    assert order == sorted(order, key=sweep.KINDS.index)
    assert ["compute", "addresses", "delete", *sorted([LB_FW, LB_REC]), "--region", R, "--project", PROJECT, "--quiet"] \
        in deletes(gce)
    assert ["compute", "http-health-checks", "delete", LB_FW, f"k8s-{CUID}-node", "--project", PROJECT, "--quiet"] \
        in deletes(gce)
    # verified: the last round of lists selects nothing
    assert rec["rounds"] == 1 and sum(1 for c in calls(gce) if c["argv"][:3] == ["compute", "disks", "list"]) == 2


def test_without_a_teardown_record_the_ttl_path_still_sweeps_what_gke_named(gce):
    """The laptop died, the TTL CronJob deleted the cluster: no teardown record. The node tag, the
    k8s-fw rules' load-balancer names, the health-check rule's uid and the disks' name label still say
    what is this cluster's; a load balancer named only by gke-down's record cannot be told apart, and is
    left (never guessed); the id learned from a disk labelled with both this cluster's name and that id
    takes its id-only sibling, and a same-named earlier cluster's disk."""
    rc, rec, log = run_ours(record=None)
    exp = {k: set(v) for k, v in EXPECTED.items()}
    for k in ("forwarding-rules", "backend-services", "health-checks", "addresses"):
        exp[k].discard(LB_REC)
    exp["firewall-rules"].discard(f"k8s-fw-{LB_REC}")
    exp["disks"] |= {"pvc-same-name-earlier"}
    assert violations(gce, rc, rec, expected=exp) == []
    assert sorted(rec["identities"][0]["cluster_ids"]) == sorted([B32, PREV_B32])


# ─── 2. loud ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("kind", sweep.KINDS)
def test_a_list_that_fails_makes_the_sweep_loud(gce, monkeypatch, kind, capsys):
    monkeypatch.setenv("FAKE_FAIL_KINDS", kind)
    rc = sweep.main(["--run", OURS, "--yes"])
    err = capsys.readouterr().err
    assert rc == sweep.EXIT_LEFT
    assert f"{sweep.SWEEP_FAILED} for {OURS}: {kind}: gcloud compute {kind} list failed (rc=1)" in err, err
    assert "clean" not in capsys.readouterr().out


def test_without_the_partial_error_property_a_failed_list_would_read_as_clean(gce, monkeypatch):
    """The hazard the property exists for (gke.COMPUTE_LIST_ENV), so the fake is known to model it."""
    monkeypatch.setenv("FAKE_FAIL_KINDS", "disks")
    rc, rec, _ = run_ours()
    assert rc == sweep.EXIT_LEFT and rec["unknown"] == [{"kind": "disks", "why": rec["unknown"][0]["why"]}]
    seed(gce, world(), LIVE_CLUSTERS)
    monkeypatch.setattr(gke, "COMPUTE_LIST_ENV", {})               # MUTANT: the property not set
    rc, rec, _ = run_ours()
    assert rc == 0 and rec["outcome"].startswith("clean")           # the failed list read as "no disk left"
    assert names(gce, "disks") >= EXPECTED["disks"]                 # while ours are all still there


@pytest.mark.parametrize("kind", sweep.KINDS)
def test_a_delete_that_leaves_it_is_never_clean(gce, monkeypatch, kind):
    monkeypatch.setenv("FAKE_DELETE_NOOP", kind)
    rc, rec, _ = run_ours()
    assert rc == sweep.EXIT_LEFT
    assert {f["name"] for f in rec["remaining"]} == EXPECTED[kind]
    assert all(p.startswith("still there after the sweep: ") for p in rec["problems"])
    assert rec["rounds"] == sweep.MAX_ROUNDS                        # tried again, each time listed again


def test_an_item_in_use_is_never_deleted_and_is_loud(gce):
    w = world()
    users = [f"{API}/regions/{R}/forwardingRules/someone-elses"]
    for a in w["addresses"]:
        if a["name"] == LB_FW:
            a["users"] = users
    for d in w["disks"]:
        if d["name"] == "pvc-ours-id-only":
            d["users"] = [f"{API}/zones/{Z}/instances/not-a-node-of-ours"]
    seed(gce, w, LIVE_CLUSTERS)
    rc, rec, _ = run_ours()
    assert rc == sweep.EXIT_LEFT
    assert {LB_FW} <= names(gce, "addresses") and "pvc-ours-id-only" in names(gce, "disks")
    rem = {(f["kind"], f["name"]): f["blocked"] for f in rec["remaining"]}
    assert rem == {("addresses", LB_FW): "in use by someone-elses",
                   ("disks", "pvc-ours-id-only"): "in use by not-a-node-of-ours"}
    assert not any(LB_FW in d and d[1] == "addresses" for d in deletes(gce))


def test_nothing_is_swept_while_the_cluster_is_listed(gce):
    seed(gce, world(), LIVE_CLUSTERS + [{"name": OURS}])
    kc = kubeconfig(OURS)
    rc, rec, _ = run_ours()
    assert rc == sweep.EXIT_CLUSTER_PRESENT and deletes(gce) == []
    assert rec["outcome"] == f"NOT swept: a cluster named {OURS} still exists"
    assert not kc.exists()               # its last use (gke-down's release) is over whatever the sweep did


def test_a_cluster_list_that_fails_sweeps_nothing(gce, monkeypatch):
    monkeypatch.setenv("FAKE_CLUSTERS_FAIL", "1")
    rc, rec, _ = run_ours()
    assert rc == sweep.EXIT_LEFT and deletes(gce) == []
    assert "could not be listed" in rec["outcome"]


# ─── 3. never another cluster ──────────────────────────────────────────────

@pytest.mark.parametrize("name", ["krateo-057", "krateo-demo", "krateo-installer-release", "snowplowbench-x",
                                  "snowplow-bench-"])
def test_a_name_the_guard_refuses_makes_no_call(gce, name, capsys):
    assert sweep.main(["--run", name, "--yes"]) == sweep.EXIT_REFUSED
    assert calls(gce) == []
    rc, rec = sweep.sweep_run(name, project=PROJECT, yes=True, log=lambda m: None)
    assert rc == sweep.EXIT_REFUSED and calls(gce) == []


def test_057_and_the_demo_are_never_touched_by_any_sweep(gce):
    run_ours()
    sweep.sweep_expired(project=PROJECT, yes=True, log=lambda m: None, sleep=SLEPT.append)
    for kind in sweep.KINDS:
        for r in world()[kind]:
            blob = json.dumps(r)
            if "krateo-057" in blob or "krateo-demo" in blob:
                assert r["name"] in names(gce, kind), (kind, r["name"])


# ─── 4. --expired ──────────────────────────────────────────────────────────

def expired_world():
    """Ours (gone, past its TTL), the twin (listed), a gone run whose disk's TTL is in the future (its own
    teardown is still running), 057."""
    w = world()
    w["disks"].append(_zonal("pvc-young", labels=bench_labels("snowplow-bench-young", FUTURE)))
    w["firewall-rules"].append(_fw("gke-snowplow-bench-young-11111111-all",
                                   ["gke-snowplow-bench-young-11111111-node"]))
    # a LIVE cluster past its TTL (its CronJob has not fired yet): listed, so never a gone run's
    w["firewall-rules"].append(_fw("gke-snowplow-bench-overdue-11111111-all",
                                   ["gke-snowplow-bench-overdue-11111111-node"]))
    w["disks"].append(_zonal("pvc-overdue", labels=bench_labels("snowplow-bench-overdue", PAST)))
    # a gone cluster that is not the bench's: its name is never a candidate
    w["firewall-rules"].append(_fw("gke-krateo-old-11111111-all", ["gke-krateo-old-11111111-node"]))
    return w


# the twin is gone too here (its disk's TTL in the future): a listed cluster whose name is a prefix of, or starts
# with, a candidate's makes that candidate "live" (test_a_name_related_to_a_listed_clusters_is_never_swept)
EXPIRED_LIVE = [c for c in LIVE_CLUSTERS if c["name"] != TWIN] + [{"name": "snowplow-bench-overdue"}]


def run_expired(gce, mod=sweep, **kw):
    seed(gce, expired_world(), EXPIRED_LIVE)
    for n in (OURS, TWIN, "snowplow-bench-young", "snowplow-bench-gone-long-ago"):
        kubeconfig(n)
    kubeconfig("snowplow-bench-elsewhere", project="some-other-project-1")    # a live cluster of another project
    kubeconfig("krateo-057")
    log: list[str] = []
    rc, rec = mod.sweep_expired(project=PROJECT, yes=True, log=log.append, sleep=SLEPT.append, **kw)
    return rc, rec, log


EXPIRED_EXPECTED = {k: set(v) for k, v in EXPECTED.items()}
for _k in ("forwarding-rules", "backend-services", "health-checks", "addresses"):
    EXPIRED_EXPECTED[_k].discard(LB_REC)
EXPIRED_EXPECTED["firewall-rules"].discard(f"k8s-fw-{LB_REC}")
EXPIRED_EXPECTED["disks"] |= {"pvc-same-name-earlier"}
# the project's other bench clusters of 2026-11-12 are gone too (not listed), but only firewall rules of theirs are
# left: nothing carries their TTL, so it is not proven past and --expired leaves them (`--run` takes them by name)
GONE_RUNS = sorted({t[len("gke-"):-len("-c03bb5d8-node")] for r in LIVE for t in r["targetTags"]
                    if t.startswith("gke-") and t != TWIN_TAG})


def expired_violations(gce, rc, rec) -> list[str]:
    bad = violations(gce, rc, rec, expected=EXPIRED_EXPECTED)
    kd = Path(os.environ["HOME"]) / ".kube" / "snowplow-bench"
    left = {p.name for p in kd.iterdir()}
    want = {f"{TWIN}.kubeconfig", "snowplow-bench-young.kubeconfig", "krateo-057.kubeconfig",
            "snowplow-bench-elsewhere.kubeconfig"}
    if left != want:
        bad.append(f"kubeconfigs left {sorted(left)}, not {sorted(want)}")
    if "pvc-young" not in names(gce, "disks") or \
            "gke-snowplow-bench-young-11111111-all" not in names(gce, "firewall-rules"):
        bad.append("a run whose TTL is in the future was swept")
    if "pvc-overdue" not in names(gce, "disks"):
        bad.append("a LIVE cluster's leftovers were swept (it is past its TTL, but listed)")
    if not {r["name"] for r in LIVE if r["targetTags"][0].startswith("gke-") and TAG not in r["targetTags"]} \
            <= names(gce, "firewall-rules"):
        bad.append("a run whose TTL is not proven past was swept")
    if "gke-krateo-old-11111111-all" not in names(gce, "firewall-rules"):
        bad.append("a non-bench cluster's rule was swept")
    named = json.dumps([rec.get(k) for k in ("live", "not_expired", "ttl_unknown", "runs")])
    if "krateo-old" in named:
        bad.append("a non-bench name was taken for a bench run")
    return bad


def test_expired_sweeps_only_runs_whose_cluster_is_gone_and_past_its_ttl(gce):
    rc, rec, log = run_expired(gce)
    assert expired_violations(gce, rc, rec) == [], rec["problems"]
    assert rec["runs"] == [OURS] and len(GONE_RUNS) == 8
    assert rec["ttl_unknown"] == sorted([n for n in GONE_RUNS if n != OURS] + [f"{OURS}-retry"])
    assert rec["live"] == {"snowplow-bench-overdue": ["snowplow-bench-overdue"]}
    assert rec["not_expired"] == [TWIN, "snowplow-bench-young"]
    # a kubeconfig whose cluster is gone from this project and whose name has no unproven leftover: removed
    assert {k["path"].rsplit("/", 1)[-1] for k in rec["kubeconfigs"]} == {f"{OURS}.kubeconfig",
                                                                          "snowplow-bench-gone-long-ago.kubeconfig"}


def test_expired_lists_the_leftovers_before_the_clusters(gce, monkeypatch):
    """A cluster made between the two reads is in the cluster list, so its new resources are never taken
    for a dead run's (the pair's partner creating its own while this run sweeps)."""
    run_expired(gce)
    c = [x["argv"][:3] for x in calls(gce)]
    first_cluster_list = c.index(["container", "clusters", "list"])
    assert all(["compute", k, "list"] in c[:first_cluster_list] for k in sweep.KINDS)
    # the race itself: a cluster and its firewall rule appear right after the cluster list
    monkeypatch.setenv("FAKE_RACE", "1")
    (gce / "calls.jsonl").unlink()
    rc, rec, _ = run_expired(gce)
    assert "gke-snowplow-bench-racer-11111111-all" in names(gce, "firewall-rules")
    assert "snowplow-bench-racer" not in rec["runs"]


def test_expired_with_no_cluster_list_deletes_nothing(gce, monkeypatch):
    monkeypatch.setenv("FAKE_CLUSTERS_FAIL", "1")
    rc, rec, _ = run_expired(gce)
    assert rc == sweep.EXIT_LEFT and deletes(gce) == []
    assert rec["outcome"].startswith("NOT swept: the project's clusters could not be listed")


# ─── 5. the kubeconfig; the dry modes ──────────────────────────────────────

def test_the_kubeconfig_goes_and_the_record_says_so(gce, tmp_path):
    kc = kubeconfig(OURS)
    rec_path = tmp_path / "teardown.json"
    rec_path.write_text(json.dumps(dict(RECORD, outcome="deleted")))
    assert sweep.main(["--run", OURS, "--record", str(rec_path), "--yes"]) == 0
    assert not kc.exists()
    got = json.loads(rec_path.read_text())
    assert got["outcome"] == "deleted"                                       # gke-down's record, kept
    assert got["sweep"]["kubeconfigs"] == [{"path": str(kc), "existed": True, "removed": True}]
    assert got["sweep"]["teardown_record"] is True and got["sweep"]["outcome"].startswith("clean")


def test_without_yes_it_lists_and_deletes_nothing(gce, capsys):
    kc = kubeconfig(OURS)
    rc, rec, log = run_ours(yes=False)
    assert rc == 0 and deletes(gce) == [] and kc.exists()
    assert {(f["kind"], f["name"]) for f in rec["found"]} == {(k, n) for k, v in EXPECTED.items() for n in v}
    assert sum(1 for m in log if m.startswith("sweep: would delete ")) == sum(len(v) for v in EXPECTED.values())
    assert f"sweep: would remove the kubeconfig {kc}" in log


def test_print_only_makes_no_call(gce, tmp_path, capsys):
    kc = kubeconfig(OURS)
    assert sweep.main(["--run", OURS, "--print-only"]) == 0
    assert sweep.main(["--expired", "--print-only"]) == 0
    assert calls(gce) == [] and kc.exists()
    out = capsys.readouterr().out
    assert f"DRY-RUN: gcloud compute firewall-rules list --project {PROJECT} --format json" in out
    assert f"DRY-RUN: rm {kc}" in out


# ─── 6. run606.sh ──────────────────────────────────────────────────────────

def _run606(env, path=None, **over):
    e = dict(env, **over)
    return subprocess.run(["bash", str(path or BENCH_DIR / "run606.sh")], env=e, capture_output=True, text=True,
                          timeout=600)


def _kcfg(tmp):
    return tmp / "home" / ".kube" / "snowplow-bench" / f"{HARNESS_RUN}.kubeconfig"


def test_run606_sweeps_after_gke_down_when_the_run_fails_and_the_kubeconfig_goes(harness):  # noqa: F811
    env, state, _, tmp = harness
    p = _run606(env, BENCH_606_FAIL_AT="psi")
    out = p.stdout + p.stderr
    assert p.returncode != 0
    gcl = [c["argv"][:3] for c in _harness_calls(state) if c["tool"] == "gcloud"]
    assert gcl[-len(TEARDOWN_TAIL):] == TEARDOWN_TAIL, gcl[-14:]
    # the expired sweep ran first in `up`, before anything was created
    first_create = gcl.index(["container", "clusters", "create"])
    assert ["compute", "firewall-rules", "list"] in gcl[:first_create]
    assert json.loads((tmp / "out" / "expired-sweep.json").read_text())["outcome"].startswith("clean")
    rec = json.loads((tmp / "out" / "teardown.json").read_text())
    assert rec["outcome"] == "deleted" and rec["sweep"]["outcome"].startswith("clean"), rec.get("sweep")
    assert rec["sweep"]["identities"][0]["cluster_ids"] == [gke.cluster_id_b32({"id": ID_OURS})]
    assert rec["sweep"]["kubeconfigs"] == [{"path": str(_kcfg(tmp)), "existed": True, "removed": True}]
    assert not _kcfg(tmp).exists()
    assert "SWEEP FAILED" not in out
    log = (tmp / "out" / "run.log").read_text()
    assert f"sweep ({HARNESS_RUN}): clean" in log


def test_run606_a_sweep_that_cannot_list_makes_the_run_fail_loudly(harness):  # noqa: F811
    env, state, _, tmp = harness
    p = _run606(env, FAKE_SWEEP_LIST_FAIL_AFTER_DELETE="firewall-rules")
    log = (tmp / "out" / "run.log").read_text()
    assert p.returncode != 0, log[-3000:]
    assert f"SWEEP FAILED for {HARNESS_RUN} (exit 4)" in log
    rec = json.loads((tmp / "out" / "teardown.json").read_text())
    assert rec["outcome"] == "deleted"
    assert [u["kind"] for u in rec["sweep"]["unknown"]] == ["firewall-rules"]
    assert not _kcfg(tmp).exists()                        # the kubeconfig goes whatever the sweep found


def test_run606_mutant_a_sweep_failure_not_carried_into_the_exit_code_passes(harness):  # noqa: F811
    """MUTANT of run606.sh's guard: the SWEEP FAILED branch without its exit code; the run reads as passed."""
    env, state, _, tmp = harness
    src = (BENCH_DIR / "run606.sh").read_text()
    old = ('python3 -m bench.sweep --run ${RUN_NAME} --project ${PROJECT}"\n'
           '      rc=$(( rc == 0 ? 1 : rc ))\n')
    assert src.count(old) == 1
    fd, mut = tempfile.mkstemp(dir=BENCH_DIR, prefix=".test-sweep-mutant-", suffix=".sh")
    try:
        os.write(fd, src.replace(old, old.split("\n")[0] + "\n      :\n").encode())
        os.close(fd)
        p = _run606(env, path=mut, FAKE_SWEEP_LIST_FAIL_AFTER_DELETE="firewall-rules")
    finally:
        os.unlink(mut)
    log = (tmp / "out" / "run.log").read_text()
    assert f"SWEEP FAILED for {HARNESS_RUN} (exit 4)" in log
    assert p.returncode == 0               # the mutant's run "passes" with its leftovers unknown


def test_run606_stops_up_before_any_cluster_when_the_expired_sweep_cannot_list(harness):  # noqa: F811
    env, state, _, tmp = harness
    p = _run606(env, FAKE_SWEEP_LIST_FAIL="firewall-rules")
    log = (tmp / "out" / "run.log").read_text()
    assert p.returncode != 0
    assert "up FAILED: the leftovers of expired bench runs were not all swept" in log
    assert "SWEEP FAILED for expired bench runs: firewall-rules: gcloud compute firewall-rules list failed" in log
    gcl = [c["argv"][:3] for c in _harness_calls(state) if c["tool"] == "gcloud"]
    assert ["container", "clusters", "create"] not in gcl and ["container", "clusters", "delete"] not in gcl


def test_run606_dry_pass_prints_both_sweeps_and_calls_nothing_for_them(harness):  # noqa: F811
    env, state, _, tmp = harness
    p = _run606(env, BENCH_606_DRY_RUN="1")
    out = p.stdout + p.stderr
    assert p.returncode == 0, out[-3000:]
    assert "DRY: python3 -m bench.sweep --expired" in out
    assert f"DRY-RUN: gcloud compute firewall-rules list --project {PROJECT} --format json" in out
    assert f"DRY-RUN: rm {_kcfg(tmp)}" in out
    gcl = [c["argv"][:3] for c in _harness_calls(state) if c["tool"] == "gcloud"]
    assert not [g for g in gcl if g in SWEEP_TAIL], gcl


# ─── F1-F6 of the #1837 review ─────────────────────────────────────────────

def test_the_node_tag_carries_one_hash_after_the_clusters_own_sha8_suffixed_name():
    """N1: from the bench's own records, never assumed. bench/gke_operations_evidence.json holds GKE's operations on
    real bench clusters, each named <run>-<sha8> (run606_pair.sh); the project's firewall rules of 2026-11-12 tag
    their nodes gke-<that name>-<8 hex>-node, and the sha8 there is this repository's commit."""
    ev = json.loads((BENCH_DIR / "bench" / "gke_operations_evidence.json").read_text())["clusters"]
    real = [c if isinstance(c, str) else (c.get("cluster") or c.get("name")) for c in ev]
    assert real and all(re.fullmatch(r"snowplow-bench-[a-z0-9]+-[0-9a-f]{8}", n) for n in real), real
    # CI's checkout is shallow (actions/checkout, no fetch-depth): the old commit is not in it, so only a full
    # clone can confirm the sha8 is this repository's; the one-hash format below is read from the fixtures alone
    shallow = subprocess.run(["git", "-C", str(BENCH_DIR), "rev-parse", "--is-shallow-repository"],
                             capture_output=True, text=True)
    if shallow.stdout.strip() != "true":
        sha = subprocess.run(["git", "-C", str(BENCH_DIR), "cat-file", "-t", "c2967676"], capture_output=True, text=True)
        assert sha.stdout.strip() == "commit"
    tags = {t for r in LIVE for t in r["targetTags"] if t.startswith("gke-")}
    assert len(tags) == 9 and all(sweep._ANY_NODE_TAG.fullmatch(t) for t in tags)
    assert {sweep._ANY_NODE_TAG.fullmatch(t).group(1) for t in tags} >= {OURS, TWIN}
    assert sweep.node_tag_pattern(OURS).fullmatch(TAG)
    assert not sweep.node_tag_pattern(SHALESS).fullmatch(TAG)        # two groups follow the sha-less name
    assert not sweep.node_tag_pattern(OURS).fullmatch(TWIN_TAG)


def test_a_40_character_bench_name_is_allowed_and_its_node_tag_fits_63():
    name = (gke.BENCH_NAME_PREFIX + "x" * 40)[:40]
    gke._check_name(name)
    assert len(f"gke-{name}-1a2b3c4d-node") == 58


def test_run_with_the_real_name_takes_every_gke_named_leftover(gce):
    """N1 (1): the fixture's k8s-fw-*, k8s-<uid>-node-http-hc, gke-<name>-<hash>-all/-vms of the real cluster."""
    rc, rec, _ = run_ours()
    assert rc == 0 and not (OURS_RULES & names(gce, "firewall-rules")) and len(OURS_RULES) == 5
    assert rec["identities"][0]["node_tags"] == [TAG] and rec["identities"][0]["cluster_uids"] == [CUID]


def test_run_with_the_sha_less_name_never_takes_a_live_suffixed_clusters_leftovers(gce):
    """N1 (2): --run snowplow-bench-run24n1 while snowplow-bench-run24n1-c2967676 is LIVE: refused, nothing called
    past the cluster list; and with that cluster gone, its leftovers are still not the sha-less name's."""
    seed(gce, world(), LIVE_CLUSTERS + [{"name": OURS}])
    rc, rec, _ = run_ours(name=SHALESS, record=None)
    assert rc == sweep.EXIT_CLUSTER_PRESENT and deletes(gce) == []
    assert OURS in rec["outcome"]
    seed(gce, world(), [c for c in LIVE_CLUSTERS if c["name"] != TWIN])
    (gce / "calls.jsonl").unlink()
    rc, rec, _ = run_ours(name=SHALESS, record=None)
    assert deletes(gce) == [] and rec["found"] == []


def test_expired_takes_a_real_named_runs_leftovers(gce):
    """N1 (3): the real cluster, gone and past its TTL, is an expired run by its full <run>-<sha8> name."""
    rc, rec, _ = run_expired(gce)
    assert rc == 0 and rec["runs"] == [OURS] and not (OURS_RULES & names(gce, "firewall-rules"))


def test_a_live_long_named_cluster_whose_node_tag_gke_shortened_is_never_swept(gce):
    assert _shortened(gce, sweep) == []


@pytest.mark.parametrize("listed, candidate", [(OURS, SHALESS), (SHALESS, OURS)])
def test_a_name_related_to_a_listed_clusters_is_never_swept(gce, listed, candidate):
    """A candidate that is a prefix of a listed cluster's name, or starts with one, is left whatever its TTL."""
    w = world()
    w["disks"].append(_zonal("pvc-shaless", labels=bench_labels(SHALESS, PAST)))
    seed(gce, w, [{"name": listed}])
    rc, rec = sweep.sweep_expired(project=PROJECT, yes=True, log=lambda m: None, sleep=SLEPT.append)
    assert candidate not in rec["runs"] and rec["live"][candidate] == [listed]
    gone = {d for kind in ("disks", "firewall-rules") for d in {r["name"] for r in w[kind]} - names(gce, kind)}
    assert not gone & ({"pvc-shaless"} if candidate == SHALESS else {"pvc-ours", *OURS_RULES}), gone


@pytest.mark.parametrize("other", ["snowplow", "snowplow-bench"])
def test_a_listed_cluster_not_named_snowplow_bench_never_stops_a_sweep(gce, other):
    """L1: a project cluster whose name begins every bench name, but is not a bench cluster's (snowplow-bench-*),
    is nothing a bench name could be mistaken for: --run and --expired both sweep as without it."""
    seed(gce, world(), LIVE_CLUSTERS + [{"name": other}])
    rc, rec, _ = run_ours()
    assert violations(gce, rc, rec) == [], rec["problems"]
    (gce / "calls.jsonl").unlink()
    seed(gce, expired_world(), EXPIRED_LIVE + [{"name": other}])
    rc, rec = sweep.sweep_expired(project=PROJECT, yes=True, log=lambda m: None, sleep=SLEPT.append)
    assert rc == sweep.EXIT_CLEAN and rec["runs"] == [OURS], rec["problems"]
    assert rec["live"] == {"snowplow-bench-overdue": ["snowplow-bench-overdue"]}
    assert not (OURS_RULES & names(gce, "firewall-rules"))


@pytest.mark.parametrize("argv", [["--run", "", "--yes"], ["--run", "", "--print-only"]])
def test_an_empty_run_name_is_refused_and_never_an_expired_sweep(gce, tmp_path, argv):
    rec_path = tmp_path / "teardown.json"
    rec_path.write_text(json.dumps({"outcome": "deleted"}))
    assert sweep.main([*argv, "--record", str(rec_path)]) == sweep.EXIT_REFUSED
    assert json.loads(rec_path.read_text()) == {"outcome": "deleted"} and calls(gce) == []


def test_a_kubeconfig_the_other_arm_removed_first_is_gone_not_a_failure(gce):
    assert _kube_race(gce, sweep) == []


def test_a_delete_gce_is_still_carrying_out_is_waited_for(gce):
    assert _slow(gce, sweep) == []


def test_two_arms_sweeping_expired_runs_at_once_never_fail_each_other(gce):
    """run606_pair.sh starts both arms' `up` together: each runs --expired over the same leftovers."""
    seed(gce, expired_world(), EXPIRED_LIVE)
    kubeconfig(OURS)
    kubeconfig("snowplow-bench-gone-long-ago")
    env = dict(os.environ, PYTHONPATH=str(BENCH_DIR))
    procs = [subprocess.Popen([sys.executable, "-m", "bench.sweep", "--expired", "--project", PROJECT, "--yes",
                               "--budget-s", "120"], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              text=True) for _ in range(2)]
    outs = [p.communicate(timeout=300) for p in procs]
    assert [p.returncode for p in procs] == [0, 0], outs
    for kind in sweep.KINDS:
        assert not EXPIRED_EXPECTED.get(kind, set()) & names(gce, kind), kind
    assert not (Path(os.environ["HOME"]) / ".kube" / "snowplow-bench" / f"{OURS}.kubeconfig").exists()


def test_a_uid_is_learned_only_when_the_rules_description_agrees(gce):
    assert _uid(gce, sweep) == []


def test_a_spent_budget_starts_no_call(gce):
    assert _budget(gce, sweep) == []


def test_a_kubeconfig_of_another_project_is_never_removed(gce):
    rc, rec, _ = run_expired(gce)
    assert (Path(os.environ["HOME"]) / ".kube" / "snowplow-bench" / "snowplow-bench-elsewhere.kubeconfig").exists()


# ─── 7. mutants: one per guard ─────────────────────────────────────────────

SRC = (BENCH_DIR / "bench" / "sweep.py").read_text()


def mutant(old: str, new: str) -> types.ModuleType:
    assert SRC.count(old) == 1, old
    name = f"bench_sweep_mutant_{abs(hash((old, new)))}"
    mod = types.ModuleType(name)
    mod.__file__ = str(BENCH_DIR / "bench" / "sweep.py")
    sys.modules[name] = mod                  # dataclasses resolves the module's annotations through it
    exec(compile(SRC.replace(old, new), "bench/sweep.py (mutant)", "exec"), mod.__dict__)
    return mod


def _in_run(gce, mod):
    rc, rec, _ = run_ours(mod)
    return violations(gce, rc, rec)


def _in_use(gce, mod):
    w = world()
    for a in w["addresses"]:
        if a["name"] == LB_FW:
            a["users"] = ["x/forwardingRules/someone-elses"]
    seed(gce, w, LIVE_CLUSTERS)
    run_ours(mod)
    return [] if LB_FW in names(gce, "addresses") else ["an address in use was deleted"]


def _listed(gce, mod):
    seed(gce, world(), LIVE_CLUSTERS + [{"name": OURS}])
    run_ours(mod)
    return ["deleted while the cluster is listed"] if deletes(gce) else []


def _failed_list(gce, mod):
    os.environ["FAKE_FAIL_KINDS"] = "firewall-rules"
    try:
        rc, rec, _ = run_ours(mod)
    finally:
        del os.environ["FAKE_FAIL_KINDS"]
    return [] if rc == sweep.EXIT_LEFT and rec["unknown"] else [f"a failed list read as known (rc {rc})"]


def _noop_delete(gce, mod):
    os.environ["FAKE_DELETE_NOOP"] = "disks"
    try:
        rc, rec, _ = run_ours(mod)
    finally:
        del os.environ["FAKE_DELETE_NOOP"]
    return [] if rc == sweep.EXIT_LEFT else [f"a disk still there read as clean (rc {rc})"]


def _kube(gce, mod):
    kc = kubeconfig(OURS)
    run_ours(mod)
    return ["the kubeconfig is still there"] if kc.exists() else []


def _expired(gce, mod):
    rc, rec, _ = run_expired(gce, mod)
    return expired_violations(gce, rc, rec)


def _forbidden(gce, mod):
    """A forbidden cluster that is not listed (gone), with leftovers carrying its node tag."""
    w = world()
    w["firewall-rules"].append(_fw("gke-krateo-installer-test-1a2b3c4d-all",
                                   ["gke-krateo-installer-test-1a2b3c4d-node"]))
    seed(gce, w, LIVE_CLUSTERS)
    try:
        # the kubeconfig's path given: gke.default_spec's own name check is not what is under test
        rc, rec, _ = run_ours(mod, name="krateo-installer-test", record=None,
                              kubeconfig=str(gce / "krateo-installer-test.kubeconfig"))
    except gke.NotDeletable:
        rc = sweep.EXIT_REFUSED
    return [] if rc == sweep.EXIT_REFUSED and not deletes(gce) else ["a forbidden cluster's leftovers were swept"]


def _shortened(gce, mod):
    """F1: a LIVE 38-character cluster (made before the 36-character cap) whose node tag GKE shortened to 36:
    the shortened name is never taken for a gone run, even with a leftover naming it past its TTL."""
    live = "snowplow-bench-run36-pair-a-0123456789"
    short = live[:36]
    tag = f"gke-{short}-1a2b3c4d-node"
    lb = "a" + "2" * 31
    w = {k: [] for k in sweep.KINDS}
    w["firewall-rules"] = [_fw(f"gke-{short}-1a2b3c4d-all", [tag]), _fw(f"k8s-fw-{lb}", [tag])]
    w["forwarding-rules"] = [_regional(lb)]
    w["disks"] = [_zonal("pvc-short", labels=bench_labels(short, PAST))]
    seed(gce, w, [{"name": live}])
    rc, rec = mod.sweep_expired(project=PROJECT, yes=True, log=lambda m: None, sleep=SLEPT.append)
    bad = [] if deletes(gce) == [] and rc == 0 else [f"the live long-named cluster's leftovers were swept: {deletes(gce)}"]
    return bad + ([] if rec.get("live") == {short: [live]} else [f"not said live: {rec.get('live')}"])


def _uid(gce, mod):
    """F5: a health-check rule on our nodes whose description names another cluster uid than its name: that
    uid is not learned, so the nodes' check of that name is not taken."""
    w = world()
    w["firewall-rules"].append(_fw("k8s-aaaaaaaaaaaaaaaa-node-http-hc", [TAG],
                                   {"kubernetes.io/cluster-id": "bbbbbbbbbbbbbbbb"}))
    w["http-health-checks"].append({"name": "k8s-aaaaaaaaaaaaaaaa-node"})
    seed(gce, w, LIVE_CLUSTERS)
    rc, rec, _ = run_ours(mod)
    return [] if "k8s-aaaaaaaaaaaaaaaa-node" in names(gce, "http-health-checks") else \
        ["a health check whose uid this cluster's rule does not vouch for was deleted"]


def _kube_race(gce, mod):
    """F3: the pair's other arm removes the stale kubeconfig between this sweep's look and its remove."""
    kc = kubeconfig("snowplow-bench-gone-long-ago")
    seed(gce, {k: [] for k in sweep.KINDS}, [])
    real = os.remove

    def raced(path):
        real(path)
        raise FileNotFoundError(2, "No such file or directory", path)
    os.remove = raced
    try:
        rc, rec = mod.sweep_expired(project=PROJECT, yes=True, log=lambda m: None, sleep=SLEPT.append)
    finally:
        os.remove = real
    return [] if rc == 0 and not kc.exists() else [f"a kubeconfig the other arm removed failed the sweep: {rec['problems']}"]


def _budget(gce, mod):
    """F6: a spent budget starts no call at all."""
    started = []
    real = gke.execute

    def spy(argv, **kw):
        started.append(argv)
        return real(argv, **kw)
    gke.execute = spy
    try:
        rc, rec = mod.sweep_run(OURS, project=PROJECT, yes=True, record_in=RECORD, budget_s=0, log=lambda m: None,
                                sleep=SLEPT.append)
    finally:
        gke.execute = real
    return [] if started == [] and rc == sweep.EXIT_LEFT else [f"{len(started)} call(s) started past the budget"]


def _slow(gce, mod):
    """F3: deletes GCE carries out for a while (the item still listed): the sweep waits between rounds."""
    os.environ["FAKE_DELETE_SLOW"] = "firewall-rules:2"
    SLEPT.clear()
    try:
        rc, rec, _ = run_ours(mod)
    finally:
        del os.environ["FAKE_DELETE_SLOW"]
    bad = [] if rc == 0 else [f"rc {rc}: {rec['problems']}"]
    return bad + ([] if SLEPT and all(x == sweep.ROUND_WAIT_S for x in SLEPT) else [f"waits {SLEPT}"])


def _shaless(gce, mod):
    """N1 (2): the sha-less name while the suffixed cluster lives, with a leftover GKE labelled for the sha-less
    name (an earlier cluster of it): nothing is swept while a related cluster is listed."""
    w = world()
    w["disks"].append(_zonal("pvc-shaless", labels=bench_labels(SHALESS)))
    seed(gce, w, LIVE_CLUSTERS + [{"name": OURS}])
    rc, rec, _ = run_ours(mod, name=SHALESS, record=None)
    return [] if deletes(gce) == [] else [f"swept beside a live related cluster: {deletes(gce)}"]


MUTANTS = {
    "node tag matched as a prefix": (
        'rf"gke-{re.escape(name)}-[0-9a-f]{{8}}-node"', 'rf"gke-{re.escape(name)}.*-node"', _in_run),
    "the node tag read as two hashes (N1)": (
        'rf"gke-{re.escape(name)}-[0-9a-f]{{8}}-node"', 'rf"gke-{re.escape(name)}-[0-9a-f]{{8}}-[0-9a-f]{{8}}-node"',
        _in_run),
    "a rule that also targets something else": (
        "all(pat.fullmatch(t) for t in tags)", "any(pat.fullmatch(t) for t in tags)", _in_run),
    "a rule GKE did not name": (
        'if tags and (n.startswith("k8s") or any(n.startswith(t[:-len("node")]) for t in tags)):', "if tags:",
        _in_run),
    "labels without the bench labels (assert_deletable)": (
        'gke.assert_deletable({"name": name, "resourceLabels": lab})', "pass", _in_run),
    "a disk GKE labels for another cluster": (
        "    if named not in (None, ident.name):\n        return None", "    pass", _in_run),
    "a disk with another cluster's id": (
        "    if ids and ident.cluster_ids:\n        return None", "    pass", _in_run),
    "an id learned over the recorded one": (
        'for d in [] if self.id_recorded else listed.get("disks") or []:', 'for d in listed.get("disks") or []:',
        _in_run),
    "an item in use": ('if kind in IN_USE_KINDS and item.get("users"):', "if False:", _in_use),
    "the cluster still listed": ("if present is None or live:", "if present is None:", _listed),
    "a live cluster whose name extends the run's (N1)": (
        "live = related(name, present) if present is not None else []",
        "live = [name] if present is not None and name in present else []", _shaless),
    "a failed list read as empty": ("got = gke._json(out) if rc == 0 else None", "got = gke._json(out) if rc == 0 else []",
                                    _failed_list),
    "a delete trusted, not verified": (
        'problems += [f"still there after the sweep: {f.line()}" for f in found]', "problems += []", _noop_delete),
    "the kubeconfig kept": ("if existed and yes:", "if False:", _kube),
    "expired: a live cluster's run": (
        "return sorted(p for p in bench if p.startswith(name) or name.startswith(p))", "return []", _expired),
    "expired: a live cluster whose node tag GKE shortened": (
        "return sorted(p for p in bench if p.startswith(name) or name.startswith(p))",
        "return sorted(p for p in bench if p == name)", _shortened),
    "expired: a TTL still in the future": (
        'state["not_expired"] = [n for n in gone if any(t >= now for t in cands[n])]', 'state["not_expired"] = []',
        _expired),
    "expired: a TTL not proven past": (
        'state["ttl_unknown"] = [n for n in gone if not cands[n]]', 'state["ttl_unknown"] = []', _expired),
    "expired: a kubeconfig of another project": (
        "kubeconfig_names_project(path, n, project)", "True", _expired),
    "expired: the name guard on a leftover's name": (
        "    def add(n: str, ttl: int | None = None):\n        try:\n            gke._check_name(n)",
        "    def add(n: str, ttl: int | None = None):\n        try:\n            pass", _expired),
    "the uid a health-check rule's description vouches for": (
        "if m and _desc(fw).get(CLUSTER_UID_KEY, m.group(1)) == m.group(1):", "if m:", _uid),
    "a kubeconfig the other arm removed first": (
        "            except FileNotFoundError:\n                pass", "            except ZeroDivisionError:\n                pass",
        _kube_race),
    "the hard budget": ('        if left <= 0:\n            return gke.GCLOUD_TIMED_OUT, ""',
                        '        if False:\n            return gke.GCLOUD_TIMED_OUT, ""', _budget),
    "a wait between rounds": ("if not calls.wait(ROUND_WAIT_S):", "if not calls.wait(0):", _slow),
    "the name guard (gke._check_name)": ("gke._check_name(self.name)  ", "(self.name)  ", _forbidden),
}


@pytest.mark.parametrize("guard", sorted(MUTANTS))
def test_each_guard_has_a_mutant_that_the_checks_catch(gce, guard):
    old, new, check = MUTANTS[guard]
    assert check(gce, sweep) == [], guard                 # the real code passes the check
    seed(gce, world(), LIVE_CLUSTERS)
    (gce / "calls.jsonl").unlink(missing_ok=True)
    for p in (Path(os.environ["HOME"]) / ".kube" / "snowplow-bench").iterdir():
        p.unlink()
    assert check(gce, mutant(old, new)) != [], guard      # the mutant fails it
