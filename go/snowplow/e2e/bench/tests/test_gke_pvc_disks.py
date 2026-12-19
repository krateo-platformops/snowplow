"""#895: gke-down leaked the CSI PVC disks; europe-west4's SSD_TOTAL_GB (500)
filled up and run 16 attempt 1 died at the platform step (ClickStack's MongoDB
PVC: QUOTA_EXCEEDED).

  1. teardown deletes the PVCs and waits for the CSI driver to delete their
     disks BEFORE it deletes the cluster — only through the bench kubeconfig
     whose server is this cluster's endpoint, and only ever reclaiming by
     Delete a disk the PD CSI driver provisioned here;
  2. after the cluster is gone, an exact-name backstop deletes what is left of
     THIS cluster only (its own PVs' disks; disks GKE labelled with this
     cluster's name AND id) — never a disk of another cluster; a backstop that
     cannot list, cannot delete, or never ran (the budget ended first) is
     loud: DISK BACKSTOP FAILED, gke-down exit 4, run606 says so;
  3. gke-up (and run606_pair.sh for two clusters) refuses a run whose PVC
     disks do not fit the region's SSD_TOTAL_GB;
  4. the disks are attributable through GKE itself: it copies the cluster's
     resource labels (created-by=bench-gke...) and its name and id onto every
     PD CSI disk, so the cluster create carrying the bench labels is enough
     (the StorageClass re-create of d39129ee is gone, review of #896).

No cloud call: a fake gcloud / kubectl on PATH plays GKE. The disk label
shapes are the project's real ones (read 2026-10-25): krateo-057's PVC disks
carry cluster-id-gke-io AND goog-gke-cluster-id-base32, the release
cluster's goog-gke-cluster-id-base32 only, both base32 of the cluster id;
a leaked bench disk carries the bench cluster's own labels.
tests/fixtures/pvcs_run14.json is run 14's diagnostics/pvcs.json;
tests/fixtures/region_europe_west4_quotas_20261025.json the region's quotas.
tests/test_gke_kubeconfig_guard.py runs the release against REAL kubectl.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import textwrap
from pathlib import Path

import pytest

from bench import gke
from tests import fake_gke_api, fake_gke_ops, fake_region

FIX = Path(__file__).resolve().parent / "fixtures"
BENCH = Path(__file__).resolve().parents[1]
QUOTAS = json.loads((FIX / "region_europe_west4_quotas_20261025.json").read_text())
PVCS14 = json.loads((FIX / "pvcs_run14.json").read_text())
PVCS_KAGENT = json.loads((FIX / "pvcs_kagent.json").read_text())

# real cluster ids (gcloud container clusters list --format=value(name,id))
# and the disk label values GKE derived from them
ID_RELEASE = "7c8fc7a854f04d21ad7e1e7b3967ba3340feb65f4aca4c29a999c95ef007f84c"
B32_RELEASE = "psh4pkcu6bgsdll6dz5tsz52gnap5ns7jlfeyknjthev54ah7bga"
ID_057 = "e59515e1af274dc082d2e2b3bf3bf64ee86eb6b43865406f8e060902d288b642"
B32_057 = "4wkrlynpe5g4baws4kz36o7wj3ug5nvuhbsua34oayeqfuuiwzba"
NAME = "snowplow-bench-r16x"
ID_OURS = "d8cac43bc0ac45d28fe8bdd1ccbe101a68fc42887613486d883c5066a9fc7796"   # a 64-hex id shape
ID_PREVIOUS = "1a37d77f990840b4b94ce7bd6c3ab9faae8ec5029701420687056e120bff8fed"  # same name, earlier cluster
ZONE = "europe-west4-a"
PROJECT = gke.DEFAULT_PROJECT
ENDPOINT = "127.0.0.1"         # the bench kubeconfig's server host (test_gke_kubeconfig_guard's too)


def _gke_labels(name, b32, location, *, both_ids=False, publish=None):
    """GKE's own PVC disk labels, in the shapes the project's disks carry."""
    lab = {"goog-gke-cluster-id-base32": b32, "goog-gke-cost-management": "",
           "goog-gke-node-pool-provisioning-model": "on-demand", "goog-gke-volume": "",
           "goog-k8s-cluster-location": location, "goog-k8s-cluster-name": name,
           "goog-k8s-node-pool-name": "default-pool"}
    if both_ids:
        lab.update({"cluster-id-gke-io": b32, "reclaim-policy-gke-io": "delete"})
    if publish:
        lab["volume-publish-status-gke-io"] = publish
    return lab


def _disk(name, labels, *, zone=ZONE, users=None, pvc=None):
    return {"name": name, "zone": f"https://www.googleapis.com/compute/v1/projects/p/zones/{zone}",
            "sizeGb": "10", "type": "pd-balanced", "labels": labels, **({"users": users} if users else {}),
            # the PD CSI driver's description (run 17's leftovers: gcloud compute disks list)
            **({"description": json.dumps({"kubernetes.io/created-for/pv/name": name,
                                           "kubernetes.io/created-for/pvc/name": pvc[1],
                                           "kubernetes.io/created-for/pvc/namespace": pvc[0],
                                           "storage.gke.io/created-by": "pd.csi.storage.gke.io"})}
               if pvc else {})}


OURS_B32 = gke.cluster_id_b32({"id": ID_OURS})
PREV_B32 = gke.cluster_id_b32({"id": ID_PREVIOUS})
DISKS = [
    # GKE copies the cluster's resource labels (create_commands) onto the disk
    _disk("pvc-ours-leftover", {**_gke_labels(NAME, OURS_B32, ZONE), **gke.BENCH_LABELS}),
    _disk("pvc-ours-attached", _gke_labels(NAME, OURS_B32, ZONE), users=["projects/p/zones/z/instances/n1"]),
    _disk("pvc-ours-recorded-unlabelled", None),              # older shape: no labels at all
    # same cluster NAME, an earlier cluster's id: not this cluster's
    _disk("pvc-same-name-other-cluster", _gke_labels(NAME, PREV_B32, ZONE)),
    # our id under another cluster's name: both must agree, neither alone decides
    _disk("pvc-our-id-other-name", _gke_labels("snowplow-bench-other", OURS_B32, ZONE)),
    # the live clusters' real shapes (unattached here, to prove the filter, not the users check)
    _disk("pvc-release-kagent", _gke_labels("krateo-installer-release", B32_RELEASE, "europe-west4",
                                            publish="attaching"), zone="europe-west4-c"),
    _disk("pvc-release-in-our-zone", _gke_labels("krateo-installer-release", B32_RELEASE, "europe-west4"),
          zone=ZONE),
    _disk("pvc-057-mongodb", _gke_labels("krateo-057", B32_057, "europe-west3-a", both_ids=True),
          zone="europe-west3-a"),
    _disk("pvc-057-mongodb-in-our-zone", _gke_labels("krateo-057", B32_057, "europe-west3-a", both_ids=True)),
    # our labels, another zone: not ours to delete from here
    _disk("pvc-ours-other-zone", _gke_labels(NAME, OURS_B32, ZONE), zone="europe-west4-b"),
    # #954, run 17: a claim the StatefulSet re-created during the PVC release; its disk was
    # provisioned seconds before the cluster went and carries the id label ONLY (no
    # goog-k8s-cluster-name), and no PV of it was recorded
    _disk("pvc-reprovisioned-id-only", {"cluster-id-gke-io": OURS_B32},
          pvc=("krateo-system", "datadir-krateo-clickstack-mongodb-0")),
    # the same shape for an EARLIER cluster of the same name: not ours
    _disk("pvc-prev-cluster-id-only", {"cluster-id-gke-io": PREV_B32}),
]


# ─── labels, footprint, quota (pure) ───────────────────────────────────────

def test_the_live_clusters_disk_ids_are_base32_of_their_cluster_ids():
    assert gke.cluster_id_b32({"id": ID_RELEASE}) == B32_RELEASE
    assert gke.cluster_id_b32({"id": ID_057}) == B32_057
    assert gke.cluster_id_b32({}) is None and gke.cluster_id_b32({"id": "zz"}) is None


def test_the_cluster_create_carries_the_labels_gke_copies_onto_its_disks():
    """4: no StorageClass is touched; the bench labels ride on the cluster."""
    create = gke.create_commands(gke.default_spec(NAME))[0]
    labels = dict(kv.split("=", 1) for kv in create[create.index("--labels") + 1].split(","))
    assert {k: labels[k] for k in gke.BENCH_LABELS} == gke.BENCH_LABELS
    assert not hasattr(gke, "label_storageclasses") and not hasattr(gke, "labelled_storageclasses")


def test_the_footprint_is_run14s_recorded_pvcs_and_kagents():
    """BENCH_PVC_FOOTPRINT_GB is what run 14's PVCs provision (15Gi + 5Gi +
    10G + 2G) plus kagent's bundled PostgreSQL (500Mi, installed with
    coreAgents, which the bench runs as krateo-057 does: bench/installer_features.py),
    each rounded up to the whole GB a GCE disk has."""
    from bench import installer_features
    assert [p["request"] for p in PVCS14] == ["15Gi", "5Gi", "10G", "2G"]
    assert [p["request"] for p in PVCS_KAGENT] == ["500Mi"]
    assert installer_features.bench_features()["coreAgents"] is True
    assert gke.pvc_footprint_gb(PVCS14 + PVCS_KAGENT) == gke.BENCH_PVC_FOOTPRINT_GB == 33
    assert [gke.disk_gb(q) for q in ("15Gi", "10G", "2G", "1Mi", "1.5Gi", "100Gi")] == [15, 10, 2, 1, 2, 100]
    with pytest.raises(ValueError):
        gke.disk_gb("lots")


def runs_footprint(runs: int, lb_services: int = 1) -> "gke.Footprint":
    """`runs` bench runs of the default spec (#1171), each with `lb_services`."""
    return sum((gke.footprint(gke.default_spec(NAME), lb_services=lb_services) for _ in range(runs)),
               gke.Footprint())


def quota_line(region: dict, fp, metric: str, env: dict | None = None) -> tuple[bool, str]:
    """(fits, line) of one quota among RUN_QUOTAS's region and project rows
    (#1171), the region's resources and the project's quotas those of the fake
    (`env`: FAKE_REGION_* / FAKE_PROJECT_QUOTAS; tests/fake_region.py)."""
    env = env or {}
    listed = {k: fake_region.region_list(k, env) for k in fake_region.LISTS}
    fits, refusals = gke.region_fit({"region": region, "project": fake_region.project_quotas(env)}, fp, listed)
    # the metric's own scope: its project-wide line (PROJECT-WIDE, run 33) is test_run33_project_scope_quotas.py's
    line = next(m for m in fits + refusals if m.startswith((metric + " ", metric + ":"))
                and not m.startswith(metric + " PROJECT-WIDE"))
    return line in fits, line


def test_quota_fit_on_the_regions_real_quotas():
    """2026-10-25: 397 of 500 GB used (the release cluster's 333 + run 16's two
    clusters): two more bench clusters fit, four do not."""
    ok, msg = quota_line(QUOTAS, runs_footprint(2), "SSD_TOTAL_GB")
    assert ok and "397 of 500 GB used, 103 free" in msg
    ok, msg = quota_line(QUOTAS, runs_footprint(4), "SSD_TOTAL_GB")
    assert not ok and f"needs {4 * gke.BENCH_PVC_FOOTPRINT_GB} GB" in msg
    ok, msg = quota_line({"name": "x", "quotas": []}, runs_footprint(1), "SSD_TOTAL_GB")
    assert not ok and "unknown" in msg


def test_the_default_teardown_budget_is_run606s():
    """3: one bound for every teardown wait, run606's DOWN_BUDGET_S default."""
    src = (BENCH / "run606.sh").read_text()
    assert float(re.search(r'DOWN_BUDGET_S="\$\{DOWN_BUDGET_S:-(\d+)\}"', src).group(1)) == gke.DEFAULT_DOWN_BUDGET_S
    import argparse
    p = argparse.ArgumentParser()
    gke.add_parsers(p.add_subparsers(dest="cmd"))
    assert p.parse_args(["gke-down", "--name", NAME]).budget_s == gke.DEFAULT_DOWN_BUDGET_S


# ─── 2. the backstop's exact filter ────────────────────────────────────────

def test_the_backstop_takes_this_clusters_leftovers_only():
    got = gke.backstop_disks(DISKS, name=NAME, cluster_id=OURS_B32, zone=ZONE,
                             recorded=["pvc-ours-recorded-unlabelled"])
    assert got == ["pvc-ours-leftover", "pvc-ours-recorded-unlabelled", "pvc-reprovisioned-id-only"]


def test_a_disk_with_only_this_clusters_id_label_is_found():
    """#954, the non-vacuous control: run 17's leftovers carried
    cluster-id-gke-io alone. The old filter (goog-k8s-cluster-name AND an id)
    found none of them while they were there."""
    only = [d for d in DISKS if d["name"] in ("pvc-reprovisioned-id-only", "pvc-prev-cluster-id-only")]
    got = gke.cluster_disks(only, name=NAME, cluster_id=OURS_B32, zone=ZONE)
    assert [d["name"] for d in got] == ["pvc-reprovisioned-id-only"]
    assert gke.disk_pvc(got[0]) == "krateo-system/datadir-krateo-clickstack-mongodb-0"
    assert "goog-k8s-cluster-name" not in got[0]["labels"]
    # attached: still this cluster's disk (waited for), just not deletable yet
    att = [dict(only[0], users=["projects/p/zones/z/instances/n1"])]
    assert [d["name"] for d in gke.cluster_disks(att, name=NAME, cluster_id=OURS_B32, zone=ZONE)] == [
        "pvc-reprovisioned-id-only"]
    assert gke.backstop_disks(att, name=NAME, cluster_id=OURS_B32, zone=ZONE) == []


@pytest.mark.parametrize("other", ["pvc-release-kagent", "pvc-release-in-our-zone", "pvc-057-mongodb",
                                   "pvc-057-mongodb-in-our-zone", "pvc-same-name-other-cluster",
                                   "pvc-our-id-other-name", "pvc-prev-cluster-id-only"])
def test_the_backstop_never_takes_another_clusters_disk(other):
    """Not even when that disk is in our zone, unattached, and named among
    this cluster's recorded PVs (a corrupted record)."""
    got = gke.backstop_disks(DISKS, name=NAME, cluster_id=OURS_B32, zone=ZONE, recorded=[other])
    assert other not in got
    # and as THEIR cluster's backstop it would be refused outright
    for live in gke.FORBIDDEN_CLUSTER_NAMES:
        with pytest.raises(gke.NotDeletable):
            gke.backstop_disks(DISKS, name=live, cluster_id=B32_057, zone=ZONE)


def test_the_backstop_without_this_clusters_id_takes_only_recorded_unlabelled_disks():
    got = gke.backstop_disks(DISKS, name=NAME, cluster_id=None, zone=ZONE,
                             recorded=["pvc-ours-recorded-unlabelled", "pvc-ours-leftover"])
    assert got == ["pvc-ours-recorded-unlabelled"]


# ─── 1+2. teardown, end to end against fakes ───────────────────────────────

FAKE = ("#!/usr/bin/env python3\nimport json, os, sys\n" + fake_region.LOADER + fake_gke_api.LOADER
        + fake_gke_ops.LOADER + textwrap.dedent("""\
    st = os.environ["FAKE_STATE"]
    tool = os.path.basename(sys.argv[0])
    a = [x for x in sys.argv[1:] if not x.startswith(("--kubeconfig=", "--context=", "--request-timeout="))]
    with open(os.path.join(st, "calls.jsonl"), "a") as fh:
        fh.write(json.dumps([tool] + a) + "\\n")
    def has(f):
        return os.path.exists(os.path.join(st, f))
    if tool == "kubectl":
        # #1387 review: where the proof Job's pod ran, as the API server lists it (FAKE_TTL_PROOF_POOL: the pool
        # label of its node, default platform; "none": no pod listed)
        if a[:2] == ["get", "pods"] and "job-name=ttl-delete-proof" in a:
            none = os.environ.get("FAKE_TTL_PROOF_POOL") == "none"
            print(json.dumps({"items": [] if none else [{"metadata": {"name": "ttl-delete-proof-x"},
                                                         "spec": {"nodeName": "gke-node-proof"}}]})); sys.exit(0)
        if a[:3] == ["get", "node", "gke-node-proof"]:
            print(json.dumps({"metadata": {"name": a[2], "labels": {
                "bench.krateo.io/pool": os.environ.get("FAKE_TTL_PROOF_POOL", "platform")}}})); sys.exit(0)
        if a[:2] == ["config", "view"]:
            print("https://" + os.environ.get("FAKE_SERVER", "127.0.0.1") + ":443", end=""); sys.exit(0)
        if a[:2] == ["get", "pv"]:
            pvs = [] if has("pvcs_deleted") and not os.environ.get("FAKE_PV_STUCK") else json.load(
                open(os.environ["FAKE_PVS"]))
            if has("pvcs_deleted") and os.environ.get("FAKE_REPROVISIONED"):
                # a claim created before the policy took hold: a new PV, a new disk
                pvs = pvs + [json.loads(os.environ["FAKE_REPROVISIONED"])]
            if has("sts_recreated"):
                pvs = pvs + [json.loads(os.environ["FAKE_STS_CLAIM"])]
            print(json.dumps({"items": pvs})); sys.exit(0)
        guard = has("guard_applied") and not os.environ.get("FAKE_GUARD_IGNORED")
        lb_guard = has("lb_guard_applied") and not os.environ.get("FAKE_LB_GUARD_IGNORED")
        if a[:2] == ["apply", "--server-side"] and "bench-teardown" in " ".join(a):
            text = sys.stdin.read()
            if "bench-teardown-no-new-loadbalancers" in text:          # #1026: the LB guard
                if os.environ.get("FAKE_LB_GUARD_APPLY_RC"):
                    sys.exit(int(os.environ["FAKE_LB_GUARD_APPLY_RC"]))
                open(os.path.join(st, "lb_guard_applied"), "w").write(text); sys.exit(0)
            if os.environ.get("FAKE_GUARD_APPLY_RC"):
                sys.exit(int(os.environ["FAKE_GUARD_APPLY_RC"]))
            open(os.path.join(st, "guard_applied"), "w").write(text); sys.exit(0)
        probe = sys.stdin.read() if a[:2] == ["create", "--dry-run=server"] else ""
        if a[:2] == ["create", "--dry-run=server"] and "kind: Service" in probe:
            if lb_guard:   # #1026: the API server's answer to a LoadBalancer Service the policy refuses
                sys.stderr.write("The services \\"bench-teardown-probe\\" is invalid: : ValidatingAdmissionPolicy "
                                 "'bench-teardown-no-new-loadbalancers' with binding "
                                 "'bench-teardown-no-new-loadbalancers' denied request: bench teardown (#1026)\\n")
                sys.exit(1)
            sys.exit(0)
        if a[:3] == ["get", "svc", "--all-namespaces"]:              # #1026: the cluster's Services
            if os.environ.get("FAKE_SVC_LIST_RC"):
                sys.exit(int(os.environ["FAKE_SVC_LIST_RC"]))
            dl = os.path.join(st, "svcs_deleted")
            gone = set(open(dl).read().split()) if has("svcs_deleted") and not os.environ.get(
                "FAKE_SVC_STUCK") else set()
            svcs = [x for x in json.loads(os.environ.get("FAKE_LB_SVCS", "[]"))
                    if x["metadata"]["name"] not in gone]
            if has("svcs_recreated"):
                svcs += json.loads(open(os.path.join(st, "svcs_recreated")).read())
            print(json.dumps({"items": svcs})); sys.exit(0)
        if a[:2] == ["delete", "svc"]:
            with open(os.path.join(st, "svcs_deleted"), "a") as fh:
                fh.write(a[4] + " ")
            if os.environ.get("FAKE_LB_RECREATE") and not lb_guard and a[4] == "krateo-agent-gateway-platform":
                # the agentgateway controller: its Gateway's Service is gone, so it makes a NEW one
                # (a new UID: a new address name) unless the API server refuses it
                new = json.loads(os.environ["FAKE_LB_RECREATE"])
                open(os.path.join(st, "svcs_recreated"), "w").write(json.dumps([new]))
            sys.exit(0)
        if a[:2] == ["create", "--dry-run=server"]:
            if os.environ.get("FAKE_PROBE_REFUSAL"):     # refused, but NOT by our policy
                sys.stderr.write(os.environ["FAKE_PROBE_REFUSAL"] + "\\n"); sys.exit(1)
            if guard:      # the API server's answer to a claim the policy refuses
                sys.stderr.write('The persistentvolumeclaims "bench-teardown-probe" is invalid: : '
                                 "ValidatingAdmissionPolicy 'bench-teardown-no-new-claims' with binding "
                                 "'bench-teardown-no-new-claims' denied request: bench teardown (#954)\\n")
                sys.exit(1)
            sys.exit(0)
        if a[:3] == ["delete", "pod", "-n"] and a[4] == "mongodb-0" and os.environ.get("FAKE_STS_CLAIM"):
            # the StatefulSet controller: its pod is gone, so it re-creates the pod AND its claim
            # (volumeClaimTemplates) unless the API server refuses the claim
            if not guard and has("pvcs_deleted"):
                open(os.path.join(st, "sts_recreated"), "w").write("1")
            sys.exit(0)
        if a[:2] == ["patch", "pv"] and os.environ.get("FAKE_PATCH_FAIL") == a[2]:
            sys.stderr.write('Error from server (Forbidden): persistentvolumes "x" is forbidden: User '
                             '"someone@example.invalid" cannot patch resource\\n'); sys.exit(1)
        if a[:2] == ["delete", "pvc"]:
            open(os.path.join(st, "pvcs_deleted"), "w").write("1"); sys.exit(0)
        if a[:2] == ["get", "pods"]:
            print(json.dumps({"items": [
                {"metadata": {"name": "mongodb-0", "namespace": "krateo-system"},
                 "spec": {"volumes": [{"name": "d", "persistentVolumeClaim": {"claimName": "data"}}]}},
                {"metadata": {"name": "web-0", "namespace": "krateo-system"},
                 "spec": {"volumes": [{"name": "c", "configMap": {"name": "x"}}]}}]})); sys.exit(0)
        # #1383: gke-up's TTL CronJob apply (FAKE_TTL_APPLY_RC: refused) and its proof Job, as the API server and
        # GKE answer (run 26h, tests/fake_gke_api.py): FAKE_TTL_PROOF=granted (default: node-sa's grant) | denied
        # (no grant) | unlimited (the role with no condition) | disabled (the GKE API off; its 403 names the
        # caller) | silent (the pod printed no answer) | failed (the Job failed, its log empty) | never |
        # body (run 26g: every probe answers the Google API error in the JSON file FAKE_TTL_PROOF_BODY names)
        proof = os.environ.get("FAKE_TTL_PROOF", "granted")
        if a[:2] == ["apply", "-f"]:
            text = sys.stdin.read()
            with open(os.path.join(st, "applied.txt"), "a") as fh:
                fh.write(text + "\\n---\\n")
            if "ttl-self-destruct" in text and os.environ.get("FAKE_TTL_APPLY_RC"):
                sys.exit(int(os.environ["FAKE_TTL_APPLY_RC"]))
            sys.exit(0)
        if a[:3] == ["get", "job", "ttl-delete-proof"]:
            st_ = {"failed": {"failed": 1}, "never": {"active": 1}}.get(proof, {"succeeded": 1})
            print(json.dumps({"kind": "Job", "status": st_})); sys.exit(0)
        if a[:2] == ["logs", "job/ttl-delete-proof"]:
            applied = os.path.join(st, "applied.txt")
            if proof != "failed":
                sys.stdout.write(ttl_proof_logs(open(applied).read() if os.path.exists(applied) else "", proof))
            sys.exit(0)
        sys.exit(0)
    if a[:2] == ["container", "get-server-config"]:             # #1383 gap 8 (tests/fake_region.py)
        print(json.dumps(server_config())); sys.exit(0)
    if a[:3] == ["container", "clusters", "describe"]:
        if has("deleted") and not os.environ.get("FAKE_NEVER_GONE"):
            sys.stderr.write("ERROR: ResponseError: code=404, message=Not found: clusters/x.\\n"); sys.exit(1)
        print(json.dumps({"name": a[3], "id": os.environ["FAKE_ID"],
                          "endpoint": os.environ.get("FAKE_ENDPOINT", "127.0.0.1"),
                          "maintenancePolicy": maintenance_policy(st, a[3]),     # #1422 (tests/fake_gke_ops.py)
                          "createTime": create_time(st, a[3]),
                          "nodePools": node_pools(st, a[3]),      # what the creates made (tests/fake_gke_ops.py)
                          "resourceLabels": {
            "purpose": "snowplow-bench", "issue": "606", "created-by": "bench-gke", "owner": "t",
            "ttl-expires": "9999999999"}})); sys.exit(0)
    # #1422 (tests/fake_gke_ops.py): the region's operations, GKE's own record of each call that is one, and
    # the maintenance exclusion gke-up adds and reads back
    if a[:3] == ["container", "operations", "list"]:
        answer_operations(st, a)
    if a[:3] == ["container", "clusters", "update"]:
        answer_exclusion_update(st, a)
    if a[:3] == ["container", "clusters", "create"]:
        ops_note(st, "CREATE_CLUSTER", a)
    if a[:3] == ["container", "node-pools", "create"]:
        ops_note(st, "CREATE_NODE_POOL", a)
    if a[:3] == ["container", "clusters", "delete"]:
        with open(os.path.join(st, "cluster_deletes"), "a") as fh:
            fh.write(a[3] + "\\n")
        if os.environ.get("FAKE_CLUSTER_DELETE_RC"):           # #1383 gap 5: GKE refused the delete
            sys.exit(int(os.environ["FAKE_CLUSTER_DELETE_RC"]))
        if os.environ.get("FAKE_CLUSTER_DELETE_BUSY"):         # #1387 review: its CronJob is deleting it already
            open(os.path.join(st, "deleted"), "w").write("1")
            sys.stderr.write("ERROR: (gcloud.container.clusters.delete) Some requests did not succeed:\\n"
                             " - ResponseError: code=400, message=Cluster is running incompatible operation "
                             + os.environ["FAKE_CLUSTER_DELETE_BUSY"] + ".\\n")
            sys.exit(1)
        open(os.path.join(st, "deleted"), "w").write("1"); sys.exit(0)
    if a[:3] == ["compute", "disks", "list"]:
        if os.environ.get("FAKE_DISK_LIST_RC"):
            sys.exit(int(os.environ["FAKE_DISK_LIST_RC"]))
        # gcloud's filter, as the backstop writes it (zone AND (label=v OR name=(a b))); any other
        # shape is refused, so the test sees exactly what the argv would list
        import re
        m = re.fullmatch(r"zone:\\((\\S+)\\) AND \\((.+)\\)", a[a.index("--filter") + 1])
        if not m:
            sys.stderr.write("ERROR: (gcloud.compute.disks.list) unexpected filter\\n"); sys.exit(2)
        terms = m.group(2).split(" OR ")
        def hit(d):
            if d["zone"].rsplit("/", 1)[-1] != m.group(1):
                return False
            for t in terms:
                lm = re.fullmatch(r"labels\\.([\\w-]+)=(\\S+)", t)
                nm = re.fullmatch(r"name=\\((.+)\\)", t)
                if lm and (d.get("labels") or {}).get(lm.group(1)) == lm.group(2):
                    return True
                if nm and d["name"] in nm.group(1).split():
                    return True
            return False
        gone = set(open(os.path.join(st, "deleted_disks")).read().split()) if has("deleted_disks") else set()
        # FAKE_DETACH_AFTER=n: the first n lists after the cluster delete still see the disks
        # attached (the nodes go with the operation, the disks detach after)
        n = 0
        if has("deleted"):
            with open(os.path.join(st, "lists_after_delete"), "a") as fh:
                fh.write("x")
            n = len(open(os.path.join(st, "lists_after_delete")).read())
        out = []
        for d in json.load(open(os.environ["FAKE_DISKS"])):
            if d["name"] in gone or not hit(d):
                continue
            if (has("deleted") and not os.environ.get("FAKE_STAY_ATTACHED")
                    and n > int(os.environ.get("FAKE_DETACH_AFTER", "0"))):
                d.pop("users", None)                     # the nodes went with the cluster
            out.append(d)
        print(json.dumps(out)); sys.exit(0)
    if a[:3] == ["compute", "disks", "describe"]:
        sys.exit(1)                                       # #954: never relied upon (run 17's rc=1s)
    if a[:3] == ["compute", "disks", "delete"]:
        rc = int(os.environ.get("FAKE_DISK_DELETE_RC", "0"))
        if rc == 0 and not os.environ.get("FAKE_DELETE_NOOP"):
            names = a[3:a.index("--zone")]
            with open(os.path.join(st, "deleted_disks"), "a") as fh:
                fh.write(" ".join(names) + " ")
        sys.exit(rc)
    if a[:3] == ["compute", "regions", "describe"]:
        # #1173: IN_USE_ADDRESSES as the live API reports it (tests/fake_region.py)
        q = json.load(open(os.environ["FAKE_QUOTAS"])); print(json.dumps(region_reported(q))); sys.exit(0)
    if a[:3] == ["compute", "project-info", "describe"]:       # #1171: the project's global quotas
        answer_read("project-info", project_quotas())
    if a[:2] in (["compute", "instances"], ["compute", "forwarding-rules"], ["compute", "addresses"]) \\
            and a[2] == "list" and "--filter" not in a:          # #1173: what holds the region's addresses
        answer_read(a[1], region_list(a[1]))
    if a[:2] in (["compute", "addresses"], ["compute", "forwarding-rules"]) and a[2] == "list":
        # #1026: GCE by the filter the bench writes (name=(a b)) in --regions; the leftovers
        # (FAKE_ADDRESSES) are there once the cluster was deleted under its Services
        import re
        if os.environ.get("FAKE_ADDR_LIST_RC") and a[1] == "addresses":
            sys.exit(int(os.environ["FAKE_ADDR_LIST_RC"]))
        if os.environ.get("FAKE_FWD_LIST_RC") and a[1] == "forwarding-rules":
            sys.exit(int(os.environ["FAKE_FWD_LIST_RC"]))
        # FAKE_ADDR_RELIST_RC: the address list after a delete fails (the verifying list)
        if os.environ.get("FAKE_ADDR_RELIST_RC") and a[1] == "addresses" and has("addr_delete_called"):
            sys.exit(int(os.environ["FAKE_ADDR_RELIST_RC"]))
        if os.environ.get("FAKE_GCE_LIST_SLEEP"):                # a hung gcloud list
            import time
            time.sleep(float(os.environ["FAKE_GCE_LIST_SLEEP"]))
        m = re.fullmatch(r"name=\\((.+)\\)", a[a.index("--filter") + 1])
        if not m or "--regions" not in a:
            sys.stderr.write("ERROR: unexpected filter\\n"); sys.exit(2)
        want, reg = set(m.group(1).split()), a[a.index("--regions") + 1]
        src = os.environ.get("FAKE_ADDRESSES") if a[1] == "addresses" else os.environ.get("FAKE_FWD_RULES")
        rows = json.load(open(src)) if src else []
        if a[1] == "addresses" and not has("deleted"):
            rows = []
        if a[1] == "forwarding-rules":
            # FAKE_FWD_GONE_AFTER=n: the controller releases the forwarding rules n lists later
            with open(os.path.join(st, "fwd_lists"), "a") as fh:
                fh.write("x")
            if len(open(os.path.join(st, "fwd_lists")).read()) > int(os.environ.get("FAKE_FWD_GONE_AFTER", "0")):
                rows = []
        gone = set(open(os.path.join(st, "deleted_addresses")).read().split()) if has("deleted_addresses") else set()
        # gcloud's filter as the server applies it: the bench re-checks name and region itself, so a
        # fake that returns MORE (FAKE_LOOSE_FILTER: the whole region) must not change what is deleted
        loose = bool(os.environ.get("FAKE_LOOSE_FILTER"))
        print(json.dumps([r for r in rows if r["name"] not in gone and
                          (loose or (r["name"] in want and r["region"].rsplit("/", 1)[-1] == reg))]))
        sys.exit(0)
    if a[:3] == ["compute", "addresses", "delete"]:
        open(os.path.join(st, "addr_delete_called"), "w").write("1")
        if not os.environ.get("FAKE_ADDR_DELETE_NOOP"):
            with open(os.path.join(st, "deleted_addresses"), "a") as fh:
                fh.write(" ".join(a[3:a.index("--region")]) + " ")
        sys.exit(int(os.environ.get("FAKE_ADDR_DELETE_RC", "0")))
    if a[:3] == ["auth", "print-access-token"]:          # #985: the Cloud Quotas read
        print("fake-access-token"); sys.exit(0)
    if a[:3] == ["container", "clusters", "list"]:
        # #1383 gap 5: FAKE_MISSING_ZONES: GKE's ListClusters names locations that did not respond; gcloud 561
        # (surface/container/clusters/list.py) prints what did answer, rc 0, and only warns
        print(os.environ.get("FAKE_CLUSTERS", "[]"))
        if os.environ.get("FAKE_MISSING_ZONES"):
            sys.stderr.write("WARNING: The following zones did not respond: " + os.environ["FAKE_MISSING_ZONES"]
                             + ". List results may be incomplete.\\n")
        sys.exit(0)
    sys.exit(0)
    """))


def _pv(name, handle, reclaim, *, dynamic=True, size="10Gi"):
    return {"metadata": {"name": name, **({"annotations": {gke.PROVISIONED_BY: gke.PD_CSI}} if dynamic else {})},
            "spec": {"csi": {"driver": gke.PD_CSI, "volumeHandle": handle},
                     "persistentVolumeReclaimPolicy": reclaim, "capacity": {"storage": size}}}


PVS = [
    _pv("pvc-ours-leftover", f"projects/{PROJECT}/zones/{ZONE}/disks/pvc-ours-leftover", "Delete"),
    _pv("pvc-ours-recorded-unlabelled", f"projects/{PROJECT}/zones/{ZONE}/disks/pvc-ours-recorded-unlabelled",
        "Retain", size="2G"),
    # bound statically to a disk this cluster did not provision: never Delete
    _pv("static-foreign", f"projects/{PROJECT}/zones/{ZONE}/disks/pvc-057-mongodb-in-our-zone", "Delete",
        dynamic=False),
    # provisioned by the driver, but in another project: not ours either
    _pv("other-project", f"projects/someone-else/zones/{ZONE}/disks/theirs", "Retain"),
    {"metadata": {"name": "nfs"}, "spec": {"nfs": {"server": "x"}}},
]


@pytest.fixture
def fakes(tmp_path, monkeypatch):
    b = tmp_path / "bin"
    b.mkdir()
    for t in ("gcloud", "kubectl"):
        (b / t).write_text(FAKE)
        (b / t).chmod(0o755)
    st = tmp_path / "state"
    st.mkdir()
    (tmp_path / "pvs.json").write_text(json.dumps(PVS))
    (tmp_path / "disks.json").write_text(json.dumps(DISKS))
    (tmp_path / "quotas.json").write_text(json.dumps(fake_region.quotas({})))   # #1171: the full listing
    monkeypatch.setenv("PATH", f"{b}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    for k, v in (("FAKE_STATE", st), ("FAKE_PVS", tmp_path / "pvs.json"), ("FAKE_DISKS", tmp_path / "disks.json"),
                 ("FAKE_QUOTAS", tmp_path / "quotas.json"), ("FAKE_ID", ID_OURS)):
        monkeypatch.setenv(k, str(v))
    # #985: GKE's per-location cluster limit, from the Cloud Quotas fake (state/cluster_limit moves it)
    from tests import fake_cloudquotas
    url, stop = fake_cloudquotas.serve(st / "cluster_limit")
    monkeypatch.setenv("CLOUDSDK_API_ENDPOINT_OVERRIDES_CLOUDQUOTAS", url)
    yield tmp_path
    stop()


def _calls(tmp):
    p = tmp / "state" / "calls.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def _first(calls, prefix, start=0):
    return next(i for i, c in enumerate(calls) if i >= start and c[:len(prefix)] == prefix)


def _pvc_release(calls):
    """Where the PVC release starts (#1026: the LoadBalancer release, with its own guard, runs first)."""
    return _first(calls, ["kubectl", "get", "pv"])


def _mutating(calls):
    return [c for c in calls if c[0] == "kubectl" and c[1] in ("delete", "patch", "create", "apply")]


def _ticks(step=10):
    it = iter(range(0, 10_000_000, step))
    return lambda: next(it)


def test_teardown_releases_the_pvcs_before_the_cluster_then_backstops_exactly(fakes):
    log = []
    assert gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60,
                        sleep=lambda s: None) == []
    c = _calls(fakes)
    i_view = _first(c, ["kubectl", "config", "view"])
    i_patch = _first(c, ["kubectl", "patch", "pv", "pvc-ours-recorded-unlabelled"])   # Retain -> Delete
    i_guard = _first(c, ["kubectl", "apply", "--server-side"], _pvc_release(c))
    i_probe = _first(c, ["kubectl", "create", "--dry-run=server"], _pvc_release(c))
    i_pvc = _first(c, ["kubectl", "delete", "pvc", "--all", "--all-namespaces"])
    assert i_patch < i_guard < i_probe < i_pvc
    i_pod = _first(c, ["kubectl", "delete", "pod", "-n", "krateo-system", "mongodb-0"])
    i_gone_pv = max(i for i, x in enumerate(c) if x[:3] == ["kubectl", "get", "pv"])
    i_del = _first(c, ["gcloud", "container", "clusters", "delete", NAME])
    i_list = _first(c, ["gcloud", "compute", "disks", "list"])
    i_disk = _first(c, ["gcloud", "compute", "disks", "delete"])
    assert i_view < i_patch < i_pvc < i_pod < i_gone_pv < i_del < i_list < i_disk
    assert not any(x[:4] == ["kubectl", "delete", "pod", "-n"] and "web-0" in x for x in c)   # no PVC: left alone
    deleted = c[i_disk][4:c[i_disk].index("--zone")]
    # the attached one too, once the cluster (and its nodes) went; the id-only one by its label
    assert deleted == ["pvc-ours-attached", "pvc-ours-leftover", "pvc-ours-recorded-unlabelled",
                       "pvc-reprovisioned-id-only"]
    assert c[i_disk][c[i_disk].index("--zone") + 1] == ZONE
    assert any("the 2 recorded PV(s) are gone; their disks are checked after the cluster delete" in m
               for m in log)
    assert not any("every PV is gone" in m for m in log)
    # the delete is verified by a second list, which finds none
    assert sum(1 for x in c if x[:3] == ["gcloud", "compute", "disks"] and x[3] == "list") == 2
    assert any(m.startswith("disk backstop: verified, no disk of " + NAME + " left") for m in log)
    assert not any(x[:4] == ["gcloud", "compute", "disks", "describe"] for x in c)


def test_only_a_disk_provisioned_here_is_reclaimed_by_delete(fakes):
    """5: the Retain->Delete patch only for PVs the PD CSI driver provisioned
    in this project and zone; a static PV on a foreign disk reclaimed by
    Delete is set to Retain BEFORE any PVC goes; another project's: untouched."""
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=lambda m: None, budget_s=60, sleep=lambda s: None)
    c = _calls(fakes)
    patches = {x[3]: json.loads(x[-1])["spec"]["persistentVolumeReclaimPolicy"]
               for x in c if x[:3] == ["kubectl", "patch", "pv"]}
    assert patches == {"pvc-ours-recorded-unlabelled": "Delete", "static-foreign": "Retain"}
    assert _first(c, ["kubectl", "patch", "pv", "static-foreign"]) < _first(c, ["kubectl", "delete", "pvc"])


@pytest.mark.parametrize("pv, refused", [("static-foreign", True), ("pvc-ours-recorded-unlabelled", False)])
def test_a_failed_retain_patch_deletes_no_pvc(fakes, monkeypatch, capsys, pv, refused):
    """#896 reviewer: the exit code of the Retain patch decides. A foreign
    Delete-reclaimed PV that could not be set to Retain: no `delete pvc --all`
    (it could take that disk), said loudly; the cluster delete and the disk
    backstop still run. A failed Delete patch on OUR PV only leaves the disk to
    the backstop: the PVCs still go."""
    monkeypatch.setenv("FAKE_PATCH_FAIL", pv)
    logs: list[str] = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=logs.append, budget_s=60, sleep=lambda s: None)
    c = _calls(fakes)
    deleted_pvcs = any(x[:3] == ["kubectl", "delete", "pvc"] for x in c)
    assert deleted_pvcs is not refused
    err = capsys.readouterr().err
    assert ("PVC release REFUSED: static-foreign" in err) is refused
    assert any(x[:4] == ["gcloud", "container", "clusters", "delete"] for x in c)      # the cluster still goes
    assert any(x[:4] == ["gcloud", "compute", "disks", "list"] for x in c)            # and the backstop runs
    assert not any("@" in m for m in logs + [err])                                    # B1: no user in a log


def test_a_kubeconfig_that_is_not_this_cluster_changes_nothing(fakes, monkeypatch):
    """5: the bench kubeconfig's server must be the cluster's endpoint
    (describe.endpoint) before any mutating kubectl call."""
    monkeypatch.setenv("FAKE_SERVER", "34.90.12.7")         # some other cluster
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60, sleep=lambda s: None)
    c = _calls(fakes)
    assert _mutating(c) == []
    assert any("refusing — the bench kubeconfig's server (34.90.12.7) is not" in m for m in log)
    i_disk = _first(c, ["gcloud", "compute", "disks", "delete"])
    assert c[i_disk][4:c[i_disk].index("--zone")] == [                    # the backstop, by the id label
        "pvc-ours-attached", "pvc-ours-leftover", "pvc-reprovisioned-id-only"]


def test_a_stuck_pv_is_bounded_and_the_backstop_still_runs(fakes, monkeypatch):
    monkeypatch.setenv("FAKE_PV_STUCK", "1")
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60,
                 clock=_ticks(), sleep=lambda s: None)
    c = _calls(fakes)
    assert any("still there at the budget's end" in m for m in log)
    assert _first(c, ["gcloud", "container", "clusters", "delete"]) < _first(c, ["gcloud", "compute", "disks",
                                                                                 "delete"])


def test_without_a_budget_every_wait_is_bounded_by_the_default(fakes, monkeypatch):
    """3: no --budget-s (gke-up's own teardown after a failed create): a PV
    that never goes and a cluster that never reads NotFound still end, at
    DEFAULT_DOWN_BUDGET_S — loudly, since the backstop could not run."""
    monkeypatch.setenv("FAKE_PV_STUCK", "1")
    monkeypatch.setenv("FAKE_NEVER_GONE", "1")
    t = [0.0]

    def clock():
        t[0] += 5
        return t[0]
    problems = gke.teardown(gke.default_spec(NAME), dry_run=False, log=lambda m: None, clock=clock,
                            sleep=lambda s: None)
    assert problems and "budget ran out" in problems[0]
    assert gke.DEFAULT_DOWN_BUDGET_S <= t[0] <= gke.DEFAULT_DOWN_BUDGET_S + 20


def test_an_unreachable_cluster_skips_the_release_but_not_the_backstop(fakes, monkeypatch):
    (fakes / "bin" / "kubectl").write_text("#!/bin/sh\nexit 1\n")
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60, sleep=lambda s: None)
    c = _calls(fakes)
    assert any("could not list" in m for m in log)
    i_disk = _first(c, ["gcloud", "compute", "disks", "delete"])
    assert c[i_disk][4:c[i_disk].index("--zone")] == [                    # by the id label alone
        "pvc-ours-attached", "pvc-ours-leftover", "pvc-reprovisioned-id-only"]


@pytest.mark.parametrize("how, env", [
    ("the disks cannot be deleted", {"FAKE_DISK_DELETE_RC": "1"}),
    ("the disks cannot be listed", {"FAKE_DISK_LIST_RC": "1"}),       # 1: never "no disk left"
    ("the cluster never reads gone", {"FAKE_NEVER_GONE": "1"}),       # 2: the skip is loud
    # #954: a disk still attached at the deadline, and a delete that "succeeds" and leaves it
    ("a disk never detaches", {"FAKE_STAY_ATTACHED": "1"}),
    ("a delete leaves the disk", {"FAKE_DELETE_NOOP": "1"}),
    ("the cluster's id is unknown", {"FAKE_ID": ""}),
])
def test_a_backstop_that_could_not_do_its_job_is_loud(fakes, monkeypatch, capsys, how, env):
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    log = []
    problems = gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60,
                            clock=_ticks(), sleep=lambda s: None)
    err = capsys.readouterr().err
    assert problems and f"{gke.BACKSTOP_FAILED} for {NAME}" in err, how
    assert not any("no disk of" in m for m in log)
    # gke-down: exit 4 (the cluster is deleted; its disks may not be); #1383 gap 2: exit 6 when the
    # cluster never read gone (its delete requested, NOT confirmed: not "deleted")
    (fakes / "state" / "deleted").unlink()
    monkeypatch.setattr(gke, "_POLL_S", 0.01)                # gke-down's real clock and sleep
    want = gke.EXIT_NOT_CONFIRMED_GONE if "FAKE_NEVER_GONE" in env else gke.EXIT_BACKSTOP_FAILED
    assert gke.main(["gke-down", "--name", NAME, "--budget-s", "1", "--yes"]) == want


def test_a_claim_re_created_during_the_release_is_recorded_and_its_disk_deleted(fakes, monkeypatch):
    """#954, run 17: deleting a StatefulSet's pod and claim makes it re-create
    both; the new claim's PV (and disk) appear while the release waits for the
    recorded ones. The release says so, records it, and the backstop lists it
    by NAME too."""
    monkeypatch.setenv("FAKE_REPROVISIONED", json.dumps(_pv(
        "pvc-reprovisioned-id-only", f"projects/{PROJECT}/zones/{ZONE}/disks/pvc-reprovisioned-id-only",
        "Delete")))
    log = []
    assert gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60,
                        sleep=lambda s: None) == []
    assert any("PVC release: 1 PV(s) provisioned DURING the release" in m
               and "pvc-reprovisioned-id-only" in m for m in log)
    c = _calls(fakes)
    lst = next(x for x in c if x[:4] == ["gcloud", "compute", "disks", "list"])
    flt = lst[lst.index("--filter") + 1]
    assert flt == (f"zone:({ZONE}) AND (labels.goog-gke-cluster-id-base32={OURS_B32} OR "
                   f"labels.cluster-id-gke-io={OURS_B32} OR name=(pvc-ours-leftover pvc-ours-recorded-unlabelled "
                   f"pvc-reprovisioned-id-only))")
    assert any("for PVC krateo-system/datadir-krateo-clickstack-mongodb-0" in m for m in log)


MONGO_PV = _pv("pvc-sts-recreated", f"projects/{PROJECT}/zones/{ZONE}/disks/pvc-sts-recreated", "Delete")


def test_a_statefulset_re_creates_its_claim_when_nothing_refuses_it(fakes, monkeypatch, capsys):
    """#954, the REPRODUCTION (the old order: claims and pods deleted while new
    claims are allowed). mongodb-0's StatefulSet re-creates its claim: a new
    PV, a new disk, after the release has recorded its PVs."""
    monkeypatch.setenv("FAKE_STS_CLAIM", json.dumps(MONGO_PV))
    monkeypatch.setattr(gke, "block_new_claims", lambda k, **kw: True)     # the old order: no guard
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60, sleep=lambda s: None)
    assert (fakes / "state" / "sts_recreated").exists()
    assert any("1 PV(s) provisioned DURING the release: pvc-sts-recreated" in m for m in log)
    assert "provisioned DURING the release" in capsys.readouterr().err                   # said loudly


def test_the_release_refuses_new_claims_before_it_deletes_any(fakes, monkeypatch):
    """#954: the new order. The API server refuses every new claim (verified
    by a denied dry-run claim) BEFORE the claims and their pods go, so the
    StatefulSet cannot re-create one."""
    monkeypatch.setenv("FAKE_STS_CLAIM", json.dumps(MONGO_PV))
    log = []
    assert gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60,
                        sleep=lambda s: None) == []
    c = _calls(fakes)
    r = _pvc_release(c)
    assert _first(c, ["kubectl", "apply", "--server-side"], r) < _first(c, ["kubectl", "create", "--dry-run=server"], r) \
        < _first(c, ["kubectl", "delete", "pvc"]) < _first(c, ["kubectl", "delete", "pod"])
    assert not (fakes / "state" / "sts_recreated").exists()
    assert not any("provisioned DURING" in m for m in log)
    assert any(f"new claims refused ({gke.NO_NEW_CLAIMS} in force)" in m for m in log)
    applied = (fakes / "state" / "guard_applied").read_text()
    assert "kind: ValidatingAdmissionPolicy" in applied and "operations: [\"CREATE\"]" in applied
    assert 'resources: ["persistentvolumeclaims"]' in applied and "validationActions: [Deny]" in applied


@pytest.mark.parametrize("env", [{"FAKE_GUARD_IGNORED": "1"}, {"FAKE_GUARD_APPLY_RC": "1"}])
def test_no_claim_is_deleted_unless_new_claims_are_refused(fakes, monkeypatch, capsys, env):
    """A policy the API server does not enforce (or could not apply): no claim
    deleted — nothing to re-create — and the disks are left to the backstop,
    which runs; the wait for the policy is bounded by the release's budget."""
    monkeypatch.setenv("FAKE_STS_CLAIM", json.dumps(MONGO_PV))
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60, clock=_ticks(),
                 sleep=lambda s: None)
    c = _calls(fakes)
    assert not any(x[:3] == ["kubectl", "delete", "pvc"] for x in c)
    assert not any(x[:3] == ["kubectl", "delete", "pod"] for x in c)
    assert "PVC release REFUSED: the API server of" in capsys.readouterr().err
    assert any(x[:4] == ["gcloud", "compute", "disks", "delete"] for x in c)            # the backstop ran


@pytest.mark.parametrize("why, stderr", [
    ("a quota", 'Error from server (Forbidden): persistentvolumeclaims "bench-teardown-probe" is forbidden: '
                "exceeded quota: storage, requested: requests.storage=1Gi, used: requests.storage=40Gi, "
                "limited: requests.storage=40Gi"),
    ("another webhook", 'Error from server (InternalError): Internal error occurred: failed calling webhook '
                        '"validate.kyverno.svc": failed to call webhook: context deadline exceeded'),
    ("another admission policy", "The persistentvolumeclaims \"bench-teardown-probe\" is invalid: : "
                                 "ValidatingAdmissionPolicy 'require-storage-class' with binding "
                                 "'require-storage-class' denied request: storageClassName is required"),
    ("Unauthorized", "error: You must be logged in to the server (Unauthorized)"),
    ("a client error", "error: unable to recognize \"STDIN\": no matches for kind \"PersistentVolumeClaim\""),
])
def test_a_probe_refused_for_any_other_reason_deletes_no_claim(fakes, monkeypatch, capsys, why, stderr):
    """#956 review R1 (the reviewer's Z5): only a refusal BY bench-teardown-no-new-claims
    proves new claims are refused. A probe refused by a quota, another webhook or
    policy, Unauthorized or a client error says nothing about re-created claims:
    no claim is deleted, and the disks are left to the backstop."""
    monkeypatch.setenv("FAKE_STS_CLAIM", json.dumps(MONGO_PV))
    monkeypatch.setenv("FAKE_PROBE_REFUSAL", stderr)
    log = []
    gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=60, clock=_ticks(),
                 sleep=lambda s: None)
    c = _calls(fakes)
    assert not any(x[:3] == ["kubectl", "delete", "pvc"] for x in c), why
    assert not any(x[:3] == ["kubectl", "delete", "pod"] for x in c), why
    assert "PVC release REFUSED: the API server of" in capsys.readouterr().err
    assert not (fakes / "state" / "sts_recreated").exists()
    assert any(x[:4] == ["gcloud", "compute", "disks", "delete"] for x in c)            # the backstop ran


def test_the_backstop_waits_for_an_attached_disk_to_detach_then_deletes_it(fakes, monkeypatch):
    """#954: wait on the REAL condition. pvc-ours-attached stays attached for
    3 lists after the cluster went: never deleted while attached; deleted on
    the list that sees it free; the run ends on a list that finds none."""
    monkeypatch.setenv("FAKE_DETACH_AFTER", "3")
    sleeps, log = [], []
    assert gke.teardown(gke.default_spec(NAME), dry_run=False, log=log.append, budget_s=600,
                        clock=_ticks(1), sleep=sleeps.append) == []
    c = _calls(fakes)
    ops = [x[3] for x in c if x[:3] == ["gcloud", "compute", "disks"]]
    first = [x for x in c if x[:4] == ["gcloud", "compute", "disks", "delete"]]
    assert "pvc-ours-attached" not in first[0][4:first[0].index("--zone")]   # the free ones go at once
    assert any("pvc-ours-attached" in x for x in first[1:])                   # it goes once free
    i_att = next(i for i, x in enumerate(c) if x[:4] == ["gcloud", "compute", "disks", "delete"]
                 and "pvc-ours-attached" in x)
    lists_before = sum(1 for x in c[:i_att] if x[:4] == ["gcloud", "compute", "disks", "list"])
    assert lists_before == 4 and ops[-1] == "list"
    assert gke._POLL_S in sleeps                                              # it waited, on the poll
    assert any(m.startswith("disk backstop: verified, no disk of") for m in log)


def test_the_disks_list_is_by_name_and_by_id_never_by_the_name_label():
    argv = gke.disks_list_command(gke.default_spec(NAME), cluster_id=OURS_B32, names=["b", "a", "a"])
    flt = argv[argv.index("--filter") + 1]
    assert flt == (f"zone:({ZONE}) AND (labels.goog-gke-cluster-id-base32={OURS_B32} OR "
                   f"labels.cluster-id-gke-io={OURS_B32} OR name=(a b))")
    assert "goog-k8s-cluster-name" not in flt
    with pytest.raises(RuntimeError, match="cannot be listed"):
        gke.disks_list_command(gke.default_spec(NAME), cluster_id=None, names=[])


def test_the_dry_run_teardown_names_every_step_and_runs_nothing(monkeypatch, capsys):
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("ran")))
    gke.teardown(gke.default_spec(NAME), dry_run=True)
    out = capsys.readouterr().out
    i_pvc, i_del, i_list = (out.index("DRY-RUN: kubectl"), out.index("DRY-RUN: gcloud container clusters delete"),
                            out.index("DRY-RUN: gcloud compute disks list"))
    assert i_pvc < i_del < i_list and "delete pvc --all" in out


# ─── 3. the quota refusal, through gke-up ──────────────────────────────────

def test_gke_up_refuses_a_run_that_does_not_fit_and_creates_nothing(fakes, capsys):
    q = json.loads((fakes / "quotas.json").read_text())
    next(x for x in q["quotas"] if x["metric"] == "SSD_TOTAL_GB")["usage"] = 480.0
    (fakes / "quotas.json").write_text(json.dumps(q))
    assert gke.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"]) == 2
    err = capsys.readouterr().err
    assert f"refusing: SSD_TOTAL_GB in europe-west4: 480 of 500 GB used, 20 free; the run needs {gke.BENCH_PVC_FOOTPRINT_GB} GB" in err
    assert not any(x[:3] == ["gcloud", "container", "clusters"] for x in _calls(fakes))


def test_gke_up_that_fits_creates_the_labelled_cluster_and_touches_no_storageclass(fakes, capsys):
    assert gke.main(["gke-up", "--name", NAME, "--address-need", "1", "--yes"]) == 0
    c = _calls(fakes)
    assert _first(c, ["gcloud", "compute", "regions", "describe", "europe-west4"]) < _first(
        c, ["gcloud", "container", "clusters", "create"])
    assert not any("storageclass" in x for x in c)
    # the self-destruct only, and its proof Job (#1383 gap 3), applied and deleted
    assert [x[:3] for x in _mutating(c)] == [["kubectl", "apply", "-f"], ["kubectl", "apply", "-f"],
                                            ["kubectl", "delete", "job"]]
    assert "SSD_TOTAL_GB in europe-west4: 397 of 500 GB used, 103 free" in capsys.readouterr().out


def footprint_files(tmp, runs: int, lb_services: int = 1) -> list[str]:
    """--footprint F per run, each written by gke-footprint as run606's dry pass does (#1171)."""
    args = []
    for i in range(runs):
        f = tmp / f"footprint-{runs}-{i}.json"
        assert gke.main(["gke-footprint", "--name", NAME, "--address-need", str(lb_services), "--out", str(f)]) == 0
        args += ["--footprint", str(f)]
    return args


def test_gke_ssd_quota_for_a_pair(fakes, capsys):
    assert gke.main(["gke-quotas", *footprint_files(fakes, 2)]) == 0
    assert gke.main(["gke-quotas", *footprint_files(fakes, 4)]) == 2
    err = capsys.readouterr().err
    assert f"SSD_TOTAL_GB in europe-west4: 397 of 500 GB used, 103 free; the run needs {4 * gke.BENCH_PVC_FOOTPRINT_GB} GB" in err
    assert "refusing" not in err          # the caller says "refusing" once


def test_run606_pair_refuses_when_both_clusters_do_not_fit(pairbed):  # noqa: F811
    repo, fake, env, tmp = pairbed
    p = _launch(repo, env, FAKE_SSD_USAGE="450")
    assert p.returncode == 2 and "refusing: SSD_TOTAL_GB" in p.stderr, p.stderr[-800:]
    assert "refusing: refusing:" not in p.stderr
    assert f"needs {2 * gke.BENCH_PVC_FOOTPRINT_GB} GB" in p.stderr and "2 bench cluster(s)" in p.stderr
    assert not [c for c in _pair_calls(fake) if " dry=0 " in c]          # neither run started


def test_run606_reports_a_failed_disk_backstop(harness):  # noqa: F811
    """2: gke-down exit 4 (cluster deleted, its disks unchecked): run606 never
    claims "gke-down OK", says DISK BACKSTOP FAILED and how to list them."""
    env, state, _, tmp = harness
    env = dict(env, FAKE_DISKS_FAIL="1")
    p = subprocess.run(["bash", str(BENCH / "run606.sh")], env=env, capture_output=True, text=True, timeout=600)
    assert "deleted (gke-down OK)" not in p.stderr
    assert "deleted, but DISK BACKSTOP FAILED" in p.stderr
    assert "lists them by the cluster's id" in p.stderr and "goog-k8s-cluster-name" not in p.stderr
    assert p.returncode != 0


from tests.test_run15_customer_latency import _launch, pairbed  # noqa: E402,F401
from tests.test_run606_real_sequence import harness  # noqa: E402,F401


def _pair_calls(fake):
    p = fake / "calls"
    return p.read_text().splitlines() if p.exists() else []


@pytest.mark.parametrize("stderr, gone", [
    ("ERROR: (gcloud.container.clusters.describe) ResponseError: code=404, message=Not found: "
     "projects/p/locations/europe-west4/clusters/c.", True),
    ("ERROR: ResponseError: code=503, message=backend not found, try again", False),
    ("ERROR: (gcloud.container.clusters.describe) the server was not found (dial tcp: lookup)", False),
    ("ERROR: (gcloud.container.clusters.describe) ResponseError: code=500, message=error 404 upstream", False),
    # #917 F5/N8: the message text "Not found:" on another status is not NotFound
    ("ERROR: (gcloud.container.clusters.describe) ResponseError: code=503, message=Not found: backend", False),
    ("ERROR: (gcloud.container.clusters.describe) ResponseError: code=4040, message=x", False),
    # the API status NOT_FOUND, as gcloud prints it in a status block
    ("ERROR: (gcloud.container.clusters.describe) status: NOT_FOUND", True),
])
def test_the_gone_poll_counts_only_gclouds_notfound(monkeypatch, stderr, gone):
    """#907 N1: the same NotFound test as the cluster lookup — code=404 /
    NOT_FOUND — never "not found" or "404" anywhere in a failure, which could
    run the disk backstop while the cluster's nodes still hold its disks."""
    def fake(argv, *, stderr_out=None, **kw):
        stderr_out.append(stderr)
        return 1, ""
    monkeypatch.setattr(gke, "execute", fake)
    t = iter([0.0, 1e9])
    assert gke.wait_cluster_gone(gke.default_spec(NAME), log=lambda m: None, deadline=1.0,
                                 clock=lambda: next(t), sleep=lambda s: None) is gone


def test_the_lookup_counts_only_gclouds_notfound(monkeypatch):
    """#917 N8: the cluster lookup's NotFound is the same exact test — a 503
    whose message says "Not found:" is a failed describe, never a reason to
    look in the zone"""
    calls = []

    def fake(argv, *, stderr_out=None, **kw):
        calls.append(argv)
        stderr_out.append("ERROR: (gcloud.container.clusters.describe) ResponseError: code=503, "
                          "message=Not found: backend")
        return 1, ""
    monkeypatch.setattr(gke, "execute", fake)
    with pytest.raises(RuntimeError, match="failed"):
        gke.find_cluster(gke.default_spec(NAME), log=lambda m: None, legacy_zonal=True)
    assert len(calls) == 1 and "--zone" not in calls[0]
