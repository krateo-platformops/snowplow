"""Temporary dedicated GKE cluster lifecycle for the #606 production-scale bench.

Owner ruling (Diego, 2026-10-13): the 50K bench runs on a TEMPORARY dedicated
GKE cluster created per run and torn down afterwards. NEVER on krateo-057.

This module owns that lifecycle and nothing else:

  - `default_spec()` / `create_commands()` — the exact gcloud argv for the
    cluster and its node pools, labelled with an owner, the issue and a TTL.
    From run 17 the control plane is REGIONAL (3 replicas; run 16 attempt 2
    lost B's zonal one for 5+ minutes) while every node stays in the spec's
    zone (--node-locations); every cluster call names the region, and the
    kube context is gke_<project>_<region>_<name>;
  - `delete_command()` + `assert_deletable()` — teardown, which REFUSES any
    cluster that does not carry the bench labels and the bench name prefix,
    so a mistyped name can never delete 057 or the release cluster;
  - `expired_clusters()` — the reaper's selection: bench-labelled clusters
    whose `ttl-expires` epoch is in the past;
  - `run_with_teardown()` — try/finally + SIGTERM/SIGHUP/SIGINT handling, so
    the body's exit path ALWAYS reaches teardown;
  - `self_destruct_manifest()` — an in-cluster CronJob that deletes the
    cluster once its TTL passes, the only layer that survives the operator's
    laptop dying mid-run. It runs as the bench's own node SA
    (`node_sa_email()`, every node pool's --service-account), which may get
    and delete snowplow-bench-* clusters only (`node_sa_bindings()`); gke-up
    proves both halves on every run from the cluster (`ttl_proof_manifest()`);
  - `resolve_endpoints()` — SNOWPLOW_URL / AUTHN_URL / FRONTEND_URL read from
    the new cluster's Services (LB IPs are new every run, and the harness's
    baked defaults point at a cluster deleted 2026-06-14);
  - PVC disks (#895): gke-up refuses a run whose PVC disks do not fit the
    region's SSD_TOTAL_GB; teardown releases every PVC (the CSI driver
    deletes its disk) before the cluster, then deletes what is left of THIS
    cluster by exact name (`backstop_disks`). GKE itself labels each PVC disk
    with the cluster's resource labels, name and id.
  - LoadBalancer Services (#1026): gke-up refuses a run whose LoadBalancer
    Services (bench/lb_need.py) do not fit the region's STATIC_ADDRESSES;
    teardown deletes every LoadBalancer Service and waits for GCE to release
    its forwarding rule and address before the cluster goes, then deletes
    what is left of the address names it recorded from THIS cluster's
    Services (`address_backstop`), unused ones only.
  - Quotas (#1171, #1173): RUN_QUOTAS is every quota the run consumes
    (clusters, SSD and standard disk, vCPUs per family and in all regions,
    instances, in-use and static addresses, forwarding rules, backend
    services and NEGs from GKE 1.37, instance groups); `footprint()` derives
    the run's need of each from the spec gke-up creates and the install's
    LoadBalancer Services; IN_USE_ADDRESSES's used is counted from the
    region's VMs, forwarding rules and addresses (read-only lists); gke-up
    (and run606_pair.sh for both runs) refuses a run that does not fit,
    naming the quota and both numbers.
  - Spot node pools (owner, 2026-12-19, from run35e): every node pool is
    created --spot with the same shape (NodePool.spot); gke-up reads each
    pool's config.spot back after create and refuses one that is not as asked
    (spot_check, EXIT_NOT_SPOT); the CPU quota a Spot vCPU counts in is
    PREEMPTIBLE_CPUS where the region grants it, else its family's
    (_cpus_need); a node preempted or restarted during the run makes it
    INVALID by environment (bench/nodes.py restart_check). The coordinator VM
    (bench/vm606.py) stays standard.
  - Maintenance exclusion (#1422): gke-up adds ONE exclusion to the cluster,
    scope no_upgrades, over the cluster's TTL window (`exclusion_command`),
    reads it back (`exclusion_check`) and refuses a cluster that does not hold
    it as asked (EXIT_EXCLUSION_MISSING), so no control-plane or node upgrade
    starts during a run. It does NOT stop control-plane resizes and repairs
    (GKE starts them itself and they ignore maintenance policies): those are
    recorded per arm and marked on the phases they overlapped
    (bench/clusterops.py).
  - The end-of-run sweep (bench/sweep.py, owner 2026-12-17): after gke-down,
    on every exit path, run606.sh runs `python3 -m bench.sweep --run <name>`,
    which deletes what is left of THIS cluster and nothing else: its
    k8s-fw-* / k8s-*-node-http-hc / gke-<name>-* firewall rules (every target
    tag this cluster's exact node tag, gke-<name>-<8 hex>-node), its load balancers' forwarding rules,
    target pools, backend services, health checks and addresses (the
    load-balancer names recorded from its Services, `teardown`'s record, or
    named by its own firewall rules), its nodes and its PVC disks (GKE's
    labels naming it and passing `assert_deletable`, or its id, recorded as
    `cluster_id_b32`). Every list is project-wide and fails closed
    (COMPUTE_LIST_ENV); everything is listed again after the deletes, and
    what is still there, or could not be listed, is in the teardown record
    ("sweep") and makes the run exit non-zero. It never runs while a cluster
    of the name is listed. Then the run's kubeconfig (KUBECONFIG_DIR) is
    removed. `--expired`, at the start of run606's `up`, sweeps every bench
    run whose cluster is gone and past its TTL (the TTL CronJob deleted it
    when the operator's machine died: its PVC disks stay), and its
    kubeconfig.

Every command is built as an argv list and only EXECUTED by `execute()`,
which honours dry-run. The unit tests drive the builders and never shell out.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import time
from typing import Callable, Iterable

__all__ = [
    "BENCH_NAME_PREFIX",
    "BENCH_LABELS",
    "FORBIDDEN_CLUSTER_NAMES",
    "NodePool",
    "ClusterSpec",
    "default_spec",
    "kube_context",
    "create_commands",
    "delete_command",
    "assert_deletable",
    "expired_clusters",
    "reap_commands",
    "resolve_endpoints",
    "self_destruct_manifest",
    "run_with_teardown",
    "execute",
    "sanitize_label_value",
    "NotDeletable",
]

# ─── Identity of a bench cluster ────────────────────────────────────────────

BENCH_NAME_PREFIX = "snowplow-bench-"

# Labels every bench cluster carries. `assert_deletable` requires ALL of them,
# so teardown and the reaper can only ever select clusters this module made.
BENCH_LABELS = {
    "purpose": "snowplow-bench",
    "issue": "606",
    "created-by": "bench-gke",
}
TTL_LABEL = "ttl-expires"     # unix epoch seconds, as a decimal string
OWNER_LABEL = "owner"

# Clusters the bench must never create, touch or delete, whatever the labels
# say. krateo-057 is demo-reserved (owner ruling 2026-10-13); the installer
# clusters are the live deploy target (west4) and frozen evidence (west3).
FORBIDDEN_CLUSTER_NAMES = (
    "krateo-057",
    "krateo-installer-release",
    "krateo-installer-test",
)

DEFAULT_PROJECT = "operations-dev-krateo-io"
DEFAULT_ZONE = "europe-west4-a"
# The task pins Kubernetes 1.36 to match 057. gcloud resolves a minor-only
# version to the newest patch the zone offers; `create_commands` does not pin a
# patch because GKE retires patches on its own schedule.
DEFAULT_CLUSTER_VERSION = "1.36"
DEFAULT_TTL_HOURS = 8
# Where each run's DEDICATED kubeconfig is written (<dir>/<cluster>.kubeconfig; run606.sh's KCFG): the
# run's teardown removes it, and bench.sweep removes an expired run's
KUBECONFIG_DIR = "~/.kube/snowplow-bench"


# ─── The bench clusters' node service account (Diego, 2026-11-13) ───────────
#
# Run 26h: every arm died in gke-up, "TTL backstop NOT proven: IAM answers that the CronJob's identity (the GKE
# node SA) does NOT hold container.clusters.delete". The clusters ran as the project's default Compute Engine SA,
# which may not delete clusters, so the ttl-self-destruct CronJob never could have; earlier runs only ever went
# through teardown. Every bench cluster and node pool now runs as ONE dedicated SA, declared here with its exact
# grants, and nowhere else: gke-up creates with it (create_commands: --service-account), vm606 node-sa creates it
# and its grants and reads them back, vm606 plan-iam prints them, and vm606 up grants the orchestrator actAs on it.
#
#   - NODE_SA_ROLES, on the project, unconditional: roles/container.defaultNodeServiceAccount, the one role GKE's
#     docs name as a custom node SA's minimum ("Kubernetes Engine Default Node Service Account": metric and log
#     writes, autoscaling metrics). No Artifact Registry reader: no bench image is in the project's registries
#     (the CronJob's TTL_IMAGE is gcr.io/google.com/cloudsdktool, public; the platform's are ghcr.io, with the pull
#     secret, and public registries).
#   - REAPER_PERMISSIONS, a custom role of the project holding only the two calls the CronJob makes (its describe
#     re-checks the labels; its delete), bound under reaper_condition(): clusters whose NAME starts with
#     BENCH_NAME_PREFIX only, so the SA can never delete krateo-057 or any other cluster of the project.
#
# GKE evaluates resource.name / resource.type in IAM conditions for clusters (IAM's resource-attribute table:
# container.googleapis.com/Cluster), named projects/<p>/zones/<zone>/clusters/<c> for a zonal cluster and
# projects/<p>/locations/<location>/clusters/<c> for a regional one; bench clusters are regional, in whatever
# region the run picks (runs 24 and 25: europe-west4 and europe-west1), so the condition matches both forms in any
# location. IAM conditions have no regular expressions or wildcards: extract("<prefix>{x}<suffix>") answers the
# text between the prefix and the suffix, "" when either is missing; a cluster name or a location holds no "/", so
# "/clusters/" + BENCH_NAME_PREFIX can only be found where the cluster's name begins. The project is not in the
# expression: the binding lives on this project's policy, which only ever applies to its own clusters, and leaving
# it out does not depend on whether GKE writes the project's id or its number there. What the grant allows is PROVEN
# on every run, from the cluster, as this SA (ttl_proof_manifest), never assumed from this text.
NODE_SA_NAME = "snowplow-bench-node"
NODE_SA_DISPLAY_NAME = "snowplow bench GKE nodes"
NODE_SA_DESCRIPTION = ("Node SA of the temporary bench GKE clusters (bench/gke.py); deletes snowplow-bench-* "
                       "clusters only (its TTL CronJob)")
NODE_SA_ROLES = ("roles/container.defaultNodeServiceAccount",)
REAPER_ROLE_ID = "snowplowBenchClusterReaper"
REAPER_ROLE_TITLE = "snowplow bench cluster reaper"
REAPER_ROLE_DESCRIPTION = ("container.clusters.get and delete, for the bench TTL CronJob; bound to the bench node "
                           "SA under a condition naming snowplow-bench-* clusters only (bench/gke.py)")
REAPER_PERMISSIONS = ("container.clusters.delete", "container.clusters.get")
CLUSTER_RESOURCE_TYPE = "container.googleapis.com/Cluster"
#: (the collection, the extract identifier) of each name GKE gives a cluster in an IAM condition
CLUSTER_NAME_FORMS = (("locations", "location"), ("zones", "zone"))
REAPER_CONDITION_TITLE = "snowplow-bench-clusters-only"


def node_sa_email(project: str) -> str:
    """The node SA every bench cluster and node pool runs as (create_commands: --service-account)."""
    return f"{NODE_SA_NAME}@{project}.iam.gserviceaccount.com"


def reaper_role(project: str) -> str:
    return f"projects/{project}/roles/{REAPER_ROLE_ID}"


def reaper_condition() -> dict:
    """The condition of the reaper role's binding: a cluster, named BENCH_NAME_PREFIX..., in any location."""
    names = " || ".join(f'resource.name.extract("/{coll}/{{{ident}}}/clusters/{BENCH_NAME_PREFIX}") != ""'
                        for coll, ident in CLUSTER_NAME_FORMS)
    return {"title": REAPER_CONDITION_TITLE,
            "expression": f'resource.type == "{CLUSTER_RESOURCE_TYPE}" && ({names})',
            "description": f"bench node SA: delete only clusters named {BENCH_NAME_PREFIX}* (bench/gke.py)"}


def node_sa_bindings(project: str) -> list[tuple[str, dict | None]]:
    """(role, condition or None) of every binding the node SA holds on the project: exactly these, nothing else."""
    return [*((r, None) for r in NODE_SA_ROLES), (reaper_role(project), reaper_condition())]


class ClusterNotFound(RuntimeError):
    """The exact-name describe answered NotFound: there is no such cluster
    (#985: a create that never made one must not read as a failed teardown)."""


class NotDeletable(RuntimeError):
    """Raised when teardown is asked to delete a cluster it does not own."""


_LABEL_VALUE_RE = re.compile(r"[^a-z0-9_-]+")


def sanitize_label_value(value: str) -> str:
    """GCP label values: lowercase letters, digits, `_` and `-`, <= 63 chars."""
    v = _LABEL_VALUE_RE.sub("-", (value or "").strip().lower()).strip("-")
    return (v or "unknown")[:63]


@dataclasses.dataclass(frozen=True)
class NodePool:
    name: str
    machine_type: str
    count: int
    # (key, value, effect) — a dedicated pool keeps neighbours off the node
    # whose CPU we measure, and keeps the load generator off snowplow's node.
    taint: tuple[str, str, str] | None = None
    labels: tuple[tuple[str, str], ...] = ()
    disk_gb: int = 100
    # the boot disk: pd-standard counts against the region's DISKS_TOTAL_GB
    # (SSD_TOTAL_GB has the PVC disks to hold; #1171 RUN_QUOTAS)
    disk_type: str = "pd-standard"
    # Spot VMs (owner, 2026-12-19: every bench node pool, same shape, from run35e on), a
    # pool's --spot. GKE reports it back as nodePools[].config.spot, which gke-up reads
    # (spot_check) and refuses a pool that came up otherwise. A Spot node can be reclaimed at
    # any time (docs.cloud.google.com/compute/docs/instances/spot): the node it restarts
    # comes back cold, so a run whose node restarted is INVALID (bench/nodes.py
    # restart_check). Its vCPUs count in PREEMPTIBLE_CPUS where the region grants that
    # quota, else in the family's own (_cpus_need).
    spot: bool = True


@dataclasses.dataclass(frozen=True)
class ClusterSpec:
    name: str
    project: str = DEFAULT_PROJECT
    zone: str = DEFAULT_ZONE
    cluster_version: str = DEFAULT_CLUSTER_VERSION
    owner: str = "unknown"
    created_at: int = 0          # epoch seconds
    ttl_hours: int = DEFAULT_TTL_HOURS
    # The default pool runs the Krateo platform (portal, authn, frontend,
    # core-provider, composition controllers, observability).
    platform_pool: NodePool = NodePool(
        "default-pool", "n2-standard-8", 3,
        labels=(("bench.krateo.io/pool", "platform"),))
    extra_pools: tuple[NodePool, ...] = ()
    kubeconfig: str = ""

    @property
    def ttl_expires(self) -> int:
        return int(self.created_at) + int(self.ttl_hours) * 3600

    @property
    def region(self) -> str:
        """Where the control plane runs: a REGIONAL cluster (3 control-plane
        replicas; run 16 attempt 2 lost B's zonal one for 5+ minutes). Every
        node stays in `zone` (--node-locations)."""
        return region_of(self.zone)

    def labels(self) -> dict[str, str]:
        out = dict(BENCH_LABELS)
        out[OWNER_LABEL] = sanitize_label_value(self.owner)
        out[TTL_LABEL] = str(self.ttl_expires)
        return out


def region_of(zone: str) -> str:
    """europe-west4-a -> europe-west4 (a region is returned as is)."""
    return zone.rsplit("-", 1)[0] if _is_zone(zone) else zone


ZONE_PATTERN = r"[a-z]+-[a-z]+\d+-[a-z]"      # run606.sh checks ZONE against the same


def _is_zone(location: str) -> bool:
    return bool(re.fullmatch(ZONE_PATTERN, location or ""))


def check_zone(zone: str) -> str:
    """The node zone, e.g. europe-west4-a. A REGION here (europe-west4) would
    put every node in --node-locations europe-west4 and make the region
    europe-west4 itself: refused at once instead (#899 F2)."""
    if not _is_zone(zone):
        raise ValueError(f"zone {zone!r} is not a zone (e.g. europe-west4-a): every node goes in "
                         f"this zone and the control plane in its region")
    return zone


def _location_flag(location: str) -> list[str]:
    """`--zone` for a zonal cluster's location, `--region` for a regional
    one's (gke-reap still meets zonal bench clusters made before run 17)."""
    return ["--zone" if _is_zone(location) else "--region", location]


def _check_name(name: str) -> None:
    if name in FORBIDDEN_CLUSTER_NAMES:
        raise NotDeletable(f"cluster {name!r} is forbidden for the bench")
    if not name.startswith(BENCH_NAME_PREFIX):
        raise NotDeletable(
            f"cluster {name!r} does not start with {BENCH_NAME_PREFIX!r}; "
            f"the bench only creates/deletes its own clusters")
    # GKE: lowercase, digits, hyphens; starts with a letter; <= 40 chars. (The node tag GKE derives from it,
    # gke-<name>-<8 hex>-node, is then at most 58 characters: a network tag's 63 hold it whole, bench.sweep.)
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,38}[a-z0-9]", name):
        raise NotDeletable(f"cluster name {name!r} is not a valid GKE name")


# The load generator's node. n2-standard-8 for the Python driver of runs
# 1-10; run 11's k6 + real-Chrome plan needs ~8.35 CPU of requests, which only
# an n2-standard-16 holds with headroom (#830; bench/k6_job.loadgen_fit).
DEFAULT_LOADGEN_MACHINE = "n2-standard-8"


def default_spec(name: str | None = None, *, now: float | None = None,
                 owner: str | None = None, ttl_hours: int = DEFAULT_TTL_HOURS,
                 project: str = DEFAULT_PROJECT, zone: str = DEFAULT_ZONE,
                 cluster_version: str = DEFAULT_CLUSTER_VERSION,
                 kubeconfig_dir: str | None = None,
                 loadgen_machine_type: str = DEFAULT_LOADGEN_MACHINE) -> ClusterSpec:
    """The #606 cluster shape. See the run plan for the sizing rationale.

    - platform pool: 3 x n2-standard-8 (the reference release cluster runs the
      full platform on 3);
    - snowplow pool: 1 x n2-standard-8, tainted, so snowplow's CPU is measured
      without neighbours (057 steady state is 3.2-3.9 cores of a 4-core limit);
    - loadgen pool: 1 x `loadgen_machine_type` (n2-standard-8; n2-standard-16
      for run 11's k6 + Chrome, #830), tainted, for the in-cluster load
      driver, so 1000 virtual users never share a node with what they measure.

    Quota-shaped (read 2026-10-14, operations-dev-krateo-io / europe-west4):
    E2_CPUS limit is 24, so every pool is N2 (N2_CPUS 200); SSD_TOTAL_GB has
    ~133 GB free, so node disks are pd-standard (DISKS_TOTAL_GB 4096);
    IN_USE_ADDRESSES is 16 with 3 used, so 5 nodes + ~5 LoadBalancers fit.
    With an n2-standard-16 loadgen the cluster is 48 N2 vCPUs (40 before).
    Those readings are history: gke-up READS every quota the run consumes
    and refuses a run that does not fit (#1171, RUN_QUOTAS).
    """
    now = time.time() if now is None else now
    if name is None:
        name = BENCH_NAME_PREFIX + time.strftime("%m%d-%H%M", time.gmtime(now))
    _check_name(name)
    check_zone(zone)
    owner = owner or os.environ.get("USER", "unknown")
    kdir = kubeconfig_dir or os.path.expanduser(KUBECONFIG_DIR)
    pools = (
        NodePool("snowplow", "n2-standard-8", 1,
                 taint=("dedicated", "snowplow", "NoSchedule"),
                 labels=(("bench.krateo.io/pool", "snowplow"),)),
        NodePool("loadgen", loadgen_machine_type, 1,
                 taint=("dedicated", "loadgen", "NoSchedule"),
                 labels=(("bench.krateo.io/pool", "loadgen"),)),
    )
    return ClusterSpec(
        name=name, project=project, zone=zone,
        cluster_version=cluster_version, owner=owner,
        created_at=int(now), ttl_hours=ttl_hours,
        extra_pools=pools,
        kubeconfig=os.path.join(kdir, f"{name}.kubeconfig"),
    )


def node_locations(spec: ClusterSpec) -> list[str]:
    """The zones every node pool has nodes in (--node-locations): the spec's
    one zone. --num-nodes is per node location, so a pool makes count x this."""
    return [spec.zone]


def kube_context(spec: ClusterSpec) -> str:
    """The context name gcloud writes for the (regional) cluster."""
    return f"gke_{spec.project}_{spec.region}_{spec.name}"


DRY_SHAPE_SOURCE = "spec (dry run: nothing created, nothing observed)"


def cluster_shape(spec: ClusterSpec, source: str = DRY_SHAPE_SOURCE) -> dict:
    """The shape gke-up ASKS for (runs 14-16: zonal control plane; 17+:
    regional). What the run records is what GKE reports (`observed_shape`);
    this is only the dry run's record, and says so."""
    return {"kind": "cluster_shape", "source": source,
            "control_plane": "regional", "region": spec.region,
            "node_locations": [spec.zone], "cluster": spec.name,
            "node_pools": [{"name": p.name, "machine_type": p.machine_type, "nodes": p.count, "spot": p.spot}
                           for p in (spec.platform_pool, *spec.extra_pools)]}


def observed_shape(describe: dict) -> dict:
    """The run's record of the cluster's shape, from `gcloud container
    clusters describe` AFTER create (#899 F1): where GKE put the control plane
    (`location`: a region → regional, a zone → zonal), where it put the nodes
    (`locations`) and how many there are (`currentNodeCount`) — not what the
    spec asked for. #1383 gap 7: and the GKE versions GKE gave it (create asks
    for a minor; GKE picks the patch): the control plane's
    (`currentMasterVersion`), the nodes' (`currentNodeVersion`) and each
    pool's (`version`); the pair compares them (shape_versions)."""
    loc = describe.get("location") or describe.get("zone") or ""
    return {"kind": "cluster_shape", "source": "gcloud container clusters describe, after create",
            "control_plane": "zonal" if _is_zone(loc) else ("regional" if loc else None),
            "location": loc or None, "region": region_of(loc) if loc else None,
            "node_locations": list(describe.get("locations") or []),
            "current_node_count": describe.get("currentNodeCount"),
            "cluster": describe.get("name"),
            "master_version": describe.get("currentMasterVersion"),
            "node_version": describe.get("currentNodeVersion"),
            "node_pools": [{"name": p.get("name"),
                            "machine_type": (p.get("config") or {}).get("machineType"),
                            "spot": pool_is_spot(p),
                            "locations": list(p.get("locations") or []),
                            "nodes_per_location": p.get("initialNodeCount"),
                            "version": p.get("version")}
                           for p in describe.get("nodePools") or []]}


def pool_is_spot(pool: dict) -> bool:
    """Is a pool of `clusters describe` (a NodePool of the GKE API) made of Spot VMs: its
    `config.spot`. The API's JSON leaves a false bool out, so an absent field is False."""
    return (pool.get("config") or {}).get("spot") is True


def spot_check(describe: dict, spec: ClusterSpec) -> tuple[bool, str, list[dict]]:
    """gke-up's read-back of the provisioning model (owner, 2026-12-19: every bench node pool is
    Spot): every pool the spec asks for is in the describe, and every pool the describe lists
    is Spot exactly when its spec pool asks for it (a pool the spec does not name must not be
    there at all). (ok, the line saying so, each pool's {name, spot}). The describe is the one
    after create, read like machineType is (observed_shape)."""
    want = {p.name: p.spot for p in (spec.platform_pool, *spec.extra_pools)}
    got = [{"name": p.get("name"), "spot": pool_is_spot(p)} for p in describe.get("nodePools") or []
           if isinstance(p, dict)]
    have = {g["name"]: g["spot"] for g in got}
    bad = [f"{n}: not in the cluster" for n in want if n not in have]
    bad += [f"{n}: not a pool the run asked for" for n in have if n not in want]
    bad += [f"{n}: {'Spot' if have[n] else 'standard (config.spot is not true)'}, asked "
            f"{'Spot' if want[n] else 'standard'}" for n in want if n in have and have[n] != want[n]]
    said = ", ".join(f"{g['name']} {'Spot' if g['spot'] else 'standard'}" for g in got) or "no pool"
    if bad:
        return False, f"node pools as GKE reports them ({said}): " + "; ".join(bad), got
    return True, f"node pools as GKE reports them: {said}", got


def shape_versions(shape: dict | None) -> dict | None:
    """The GKE versions a cluster-shape record (observed_shape) holds:
    {"master": <currentMasterVersion>, "nodes": [<each distinct node version>]},
    the nodes' from every pool's own version (the cluster's currentNodeVersion
    when the record lists no pool). None when any is unrecorded: a dry run's
    spec, an unobserved shape, a record made before #1383."""
    if not isinstance(shape, dict) or not shape.get("master_version"):
        return None
    pools = shape.get("node_pools") or []
    nodes = [p.get("version") for p in pools] if pools else [shape.get("node_version")]
    if not nodes or not all(nodes):
        return None
    return {"master": shape["master_version"], "nodes": sorted(set(nodes))}


def unobserved_shape(spec: ClusterSpec, why: str) -> dict:
    """The record when the describe after create did not answer: the shape is
    UNKNOWN (control_plane null), with what was asked for beside it."""
    return {"kind": "cluster_shape", "source": f"unobserved: {why}", "control_plane": None,
            "cluster": spec.name, "requested": cluster_shape(spec, "spec: what gke-up asked for")}


def _labels_arg(labels: dict[str, str]) -> str:
    return ",".join(f"{k}={v}" for k, v in sorted(labels.items()))


def _pool_flags(pool: NodePool) -> list[str]:
    flags = [
        "--machine-type", pool.machine_type,
        "--num-nodes", str(pool.count),
        "--disk-type", pool.disk_type,
        "--disk-size", str(pool.disk_gb),
    ]
    if pool.taint:
        k, v, eff = pool.taint
        flags += ["--node-taints", f"{k}={v}:{eff}"]
    if pool.labels:
        flags += ["--node-labels", ",".join(f"{k}={v}" for k, v in pool.labels)]
    if pool.spot:
        # `clusters create --spot` makes the default pool Spot, `node-pools create --spot` its own pool
        flags.append("--spot")
    return flags


RELEASE_CHANNEL = "regular"


def server_config_command(spec: ClusterSpec) -> list[str]:
    """What GKE offers in the cluster's region (a read): each release channel's validVersions."""
    return ["gcloud", "container", "get-server-config", "--project", spec.project, "--region", spec.region,
            "--format", "json"]


def version_offered(server_config, version: str, channel: str = RELEASE_CHANNEL,
                    where: str = "") -> tuple[bool, str]:
    """#1383 gap 8: does `channel` (get-server-config's `channels`) offer `version`? A minor
    ("1.36") when one of the channel's validVersions is a patch of it (gcloud resolves a minor to
    the newest patch the channel offers), a full version when it is one of them exactly. (ok, the
    line saying so, naming the requirement). `where`: the region the config is of, for the line."""
    want = channel.upper()
    on = f"the {want} channel" + (f" in {where}" if where else "")
    row = next((c for c in (server_config or {}).get("channels") or [] if c.get("channel") == want), None) \
        if isinstance(server_config, dict) else None
    need = (f"gke-up creates --cluster-version {version} --release-channel {channel}, so {on} must offer "
            f"{'a ' + version + '.x patch' if version.count('.') == 1 else version} "
            f"(DEFAULT_CLUSTER_VERSION, bench/gke.py)")
    if row is None:
        return False, f"get-server-config lists no {want} channel: {need}"
    valid = [str(v) for v in row.get("validVersions") or []]
    match = [v for v in valid if v == version or v.startswith((version + ".", version + "-"))]
    if not match:
        offered = sorted({".".join(v.split("-")[0].split(".")[:2]) for v in valid})
        return False, f"GKE {version} is not offered on {on} (its minors: {', '.join(offered) or 'none'}): {need}"
    return True, f"GKE {version}: offered on {on} ({', '.join(sorted(match))})"


def version_check(spec: ClusterSpec, *, run=None) -> tuple[bool, str]:
    """version_offered for the spec's cluster_version in its region, from one read; a read that
    fails or answers no JSON object is "unknown", never "offered"."""
    run = run or execute
    rc, out = run(server_config_command(spec), dry_run=False, log=lambda _m: None)
    got = _json(out) if rc == 0 else None
    if not isinstance(got, dict):
        return False, (f"GKE's server config for {spec.region} could not be read (gcloud container "
                       f"get-server-config {'failed, rc=' + str(rc) if rc else 'answered no JSON object'}): whether "
                       f"the {RELEASE_CHANNEL.upper()} channel offers {spec.cluster_version} is unknown")
    return version_offered(got, spec.cluster_version, where=spec.region)


def create_commands(spec: ClusterSpec) -> list[list[str]]:
    """gcloud argv lists, in order: cluster, extra node pools, credentials.

    Credentials go to a DEDICATED kubeconfig (never merged into ~/.kube/config),
    so the run cannot flip anyone's current-context and no ambient context can
    leak into the run.
    """
    _check_name(spec.name)
    # REGIONAL control plane, every node in ONE zone: --num-nodes is per node
    # location, so with the one zone each pool keeps its count (no extra nodes)
    loc = ["--project", spec.project, "--region", spec.region]
    # every node, of every pool, runs as the bench's own node SA (NODE_SA_NAME), never the project's default
    # Compute Engine SA: the TTL CronJob deletes the cluster as it (run 26h)
    nodes = ["--node-locations", ",".join(node_locations(spec)), "--service-account", node_sa_email(spec.project)]
    cmds = [[
        "gcloud", "container", "clusters", "create", spec.name, *loc, *nodes,
        "--cluster-version", spec.cluster_version,
        # REGULAR carries 1.36.4-gke.1391002, the exact version 057 runs
        # (rapid only offers newer 1.36 patches). gke-up checks the channel
        # offers the version before anything is created (version_check).
        "--release-channel", RELEASE_CHANNEL,
        "--labels", _labels_arg(spec.labels()),
        "--scopes", "cloud-platform",
        "--enable-ip-alias",
        "--logging", "SYSTEM",
        "--monitoring", "SYSTEM",
        "--enable-autorepair",
        *_pool_flags(spec.platform_pool),
        "--quiet",
    ]]
    for pool in spec.extra_pools:
        cmds.append([
            "gcloud", "container", "node-pools", "create", pool.name,
            "--cluster", spec.name, *loc, *nodes, *_pool_flags(pool), "--quiet",
        ])
    cmds.append([
        "gcloud", "container", "clusters", "get-credentials", spec.name, *loc,
    ])
    return cmds


def delete_command(spec_or_name, *, project: str = DEFAULT_PROJECT,
                   location: str | None = None) -> list[str]:
    """`location`: the cluster's (a region, or a zone for a zonal cluster made
    before run 17); a spec's is its region."""
    if isinstance(spec_or_name, ClusterSpec):
        name, project, location = (spec_or_name.name, spec_or_name.project,
                                   spec_or_name.region)
    else:
        name = spec_or_name
    _check_name(name)
    return ["gcloud", "container", "clusters", "delete", name,
            "--project", project, *_location_flag(location or region_of(DEFAULT_ZONE)),
            "--quiet", "--async"]


def assert_deletable(describe: dict) -> None:
    """Refuse to delete unless `describe` (gcloud ... describe --format=json)
    is a cluster this module created: bench name prefix, not forbidden, and
    EVERY bench label present with its exact value.
    """
    name = describe.get("name", "")
    _check_name(name)
    labels = describe.get("resourceLabels") or {}
    missing = {k: v for k, v in BENCH_LABELS.items() if labels.get(k) != v}
    if missing:
        raise NotDeletable(
            f"cluster {name!r} lacks bench labels {missing}; refusing to delete")
    if TTL_LABEL not in labels:
        raise NotDeletable(f"cluster {name!r} lacks {TTL_LABEL}; refusing")


def expired_clusters(clusters: Iterable[dict], *, now: float) -> list[dict]:
    """Bench clusters (per `assert_deletable`) whose TTL epoch is < now."""
    out = []
    for c in clusters:
        try:
            assert_deletable(c)
        except NotDeletable:
            continue
        try:
            exp = int((c.get("resourceLabels") or {}).get(TTL_LABEL, ""))
        except ValueError:
            continue
        if exp < now:
            out.append(c)
    return out


def reap_commands(clusters: Iterable[dict], *, now: float,
                  project: str = DEFAULT_PROJECT) -> list[list[str]]:
    cmds = []
    for c in expired_clusters(clusters, now=now):
        # `location` is the cluster's own (a region now; a zone for an older one)
        loc = c.get("location") or c.get("zone") or region_of(DEFAULT_ZONE)
        cmds.append(delete_command(c["name"], project=project, location=loc))
    return cmds


def list_command(project: str = DEFAULT_PROJECT) -> list[str]:
    """The reaper's list (#1383 gap 5): every cluster of the project, unfiltered. No label
    --filter: gcloud applies one client-side and can answer [] with rc 0 (bench.gcevm's
    SELECTION); expired_clusters selects by exact label equality (assert_deletable)."""
    return all_clusters_command(project)


# gcloud container clusters list answers rc 0 when a location did not respond: the API's
# ListClustersResponse names it in `missingZones` and gcloud only warns (SDK 561,
# surface/container/clusters/list.py: "The following zones did not respond: <zones>. List
# results may be incomplete."). compute/allow_partial_error does not govern it (it is read by
# the compute lister only), so the warning is the one signal the CLI gives: a list that
# carries it is a failed read.
_MISSING_ZONES = re.compile(r"did not respond.*may be\s+incomplete", re.S)


def list_clusters(project: str, *, run=None) -> tuple[list[dict] | None, str]:
    """(every cluster of the project, "") or (None, why the list is not known whole): fails
    closed on a non-zero exit, an answer that is not a JSON list, and gcloud's missing-zones
    warning (a list GKE says is incomplete)."""
    run = run or execute
    err: list[str] = []
    argv = all_clusters_command(project)
    rc, out = run(argv, dry_run=False, log=lambda _m: None, stderr_out=err)
    got = _json(out) if rc == 0 else None
    if not isinstance(got, list):
        return None, (f"{' '.join(argv[:4])} " + (f"failed (rc={rc})" if rc else "answered no JSON list"))
    if _MISSING_ZONES.search(err[-1] if err else ""):
        return None, f"{' '.join(argv[:4])} answered with locations that did not respond: the list may be incomplete"
    return got, ""


def describe_argv(name: str, project: str, location: str) -> list[str]:
    _check_name(name)
    return ["gcloud", "container", "clusters", "describe", name,
            "--project", project, *_location_flag(location), "--format", "json"]


def describe_command(spec: ClusterSpec, location: str | None = None) -> list[str]:
    """`location`: the region (default), or the node zone for a zonal cluster
    made before run 17."""
    return describe_argv(spec.name, spec.project, location or spec.region)


# ─── Endpoint resolution ────────────────────────────────────────────────────

# (env var, Service-name predicate). The installer exposes these as
# LoadBalancer Services in krateo-system; LB IPs are new on every cluster.
_ENDPOINT_SERVICES = (
    ("SNOWPLOW_URL", lambda n: n == "snowplow"),
    ("AUTHN_URL", lambda n: n == "authn"),
    ("FRONTEND_URL", lambda n: n.startswith("frontend")),
)


def resolve_endpoints(svc_list: dict) -> dict[str, str]:
    """Map `kubectl get svc -n krateo-system -o json` to the harness env.

    Raises RuntimeError naming every endpoint that has no LoadBalancer IP yet,
    so a run never silently falls back to the harness's dead baked defaults.
    """
    found: dict[str, str] = {}
    for item in svc_list.get("items", []):
        name = item.get("metadata", {}).get("name", "")
        ingress = (item.get("status", {}).get("loadBalancer", {})
                   .get("ingress") or [])
        ports = item.get("spec", {}).get("ports") or []
        if not ingress or not ports:
            continue
        host = ingress[0].get("ip") or ingress[0].get("hostname")
        if not host:
            continue
        for env, pred in _ENDPOINT_SERVICES:
            if env not in found and pred(name):
                found[env] = f"http://{host}:{ports[0].get('port')}"
    missing = [env for env, _ in _ENDPOINT_SERVICES
               if env not in found and env in REQUIRED_ENDPOINTS]
    if missing:
        raise RuntimeError(
            f"no LoadBalancer endpoint yet for {missing}; wait for the "
            f"Services to get an external IP, then retry")
    return found


# Only these are needed by the bench (the HTTP driver and the freshness probe
# talk to authn + snowplow; FRONTEND_URL is informational).
REQUIRED_ENDPOINTS = ("SNOWPLOW_URL", "AUTHN_URL")


def _svc_for(svc_list: dict, env: str) -> dict | None:
    pred = dict(_ENDPOINT_SERVICES)[env]
    for item in svc_list.get("items", []):
        if pred(item.get("metadata", {}).get("name", "")):
            return item
    return None


def resolve_incluster(svc_list: dict, namespace: str = "krateo-system") -> dict[str, str]:
    """In-cluster Service DNS for every endpoint, ports from the Service objects.

    For anything that runs IN the cluster (the load driver and the freshness
    probe Jobs): needs no external IP at all, so LoadBalancer provisioning
    (run 5: GCE refused forwarding rules, IN_USE_ADDRESSES quota 14 global)
    cannot block the bench.
    """
    out, missing = {}, []
    for env, _ in _ENDPOINT_SERVICES:
        svc = _svc_for(svc_list, env)
        ports = ((svc or {}).get("spec") or {}).get("ports") or []
        if not svc or not ports:
            if env in REQUIRED_ENDPOINTS:
                missing.append(env)
            continue
        name = svc["metadata"]["name"]
        ns = svc["metadata"].get("namespace") or namespace
        out[env] = f"http://{name}.{ns}.svc:{ports[0].get('port')}"
    if missing:
        raise RuntimeError(f"no Service found for {missing} in {namespace}")
    return out


def lb_progress(svc_list: dict, events: list[dict] | None = None) -> tuple[dict, list[str], list[str]]:
    """External-mode readiness: (found endpoints, pending lines, fatal lines).

    fatal: a required Service that is NOT type LoadBalancer — it will never
    get an external IP, so waiting is pointless. pending: LoadBalancer with no
    ingress yet, annotated with the latest SyncLoadBalancerFailed event.
    """
    found, pending, fatal = {}, [], []
    last_err = {}
    for e in events or []:
        io = e.get("involvedObject") or {}
        if io.get("kind") == "Service" and e.get("reason") == "SyncLoadBalancerFailed":
            last_err[io.get("name")] = errtail.why(e.get("message"))
    for env, _ in _ENDPOINT_SERVICES:
        svc = _svc_for(svc_list, env)
        req = env in REQUIRED_ENDPOINTS
        if svc is None:
            (fatal if req else pending).append(f"{env}: no Service")
            continue
        name = svc["metadata"]["name"]
        typ = (svc.get("spec") or {}).get("type", "ClusterIP")
        ingress = ((svc.get("status") or {}).get("loadBalancer") or {}).get("ingress") or []
        port = ((svc.get("spec") or {}).get("ports") or [{}])[0].get("port")
        if ingress and (ingress[0].get("ip") or ingress[0].get("hostname")):
            found[env] = f"http://{ingress[0].get('ip') or ingress[0].get('hostname')}:{port}"
        elif typ != "LoadBalancer":
            if req:
                fatal.append(f"{env}: Service {name} is type {typ}; it will never get "
                             f"an external IP (use ENDPOINT_MODE=incluster)")
        else:
            msg = f"{env}: Service {name} LoadBalancer pending"
            if name in last_err:
                msg += f" (last error: {last_err[name]})"
            if req:
                pending.append(msg)
    return found, pending, fatal


# ─── In-cluster dead-man switch ─────────────────────────────────────────────


TTL_NAMESPACE = "bench-self-destruct"
TTL_IMAGE = "gcr.io/google.com/cloudsdktool/google-cloud-cli:slim"
TTL_PROOF_JOB = "ttl-delete-proof"
TTL_PROOF_MARK = "TTL_PROOF "
# the effective-permission test runs IN the cluster, as the CronJob's own identity (the node SA, NODE_SA_NAME), on
# the GKE API the CronJob's gcloud calls; vm606's plan-iam lists this host as the node SA's, not the orchestrator's
# (NODE_SA_REST)
TTL_PROOF_API = "https://container.googleapis.com/v1"
# the HTTP method of each permission the CronJob uses (REAPER_PERMISSIONS) on a cluster's own URL: its `gcloud
# container clusters describe` and `delete --region` call projects.locations.clusters get and delete
TTL_PROBE_METHODS = {"container.clusters.get": "GET", "container.clusters.delete": "DELETE"}
# the probe names' fixed part (ttl_probe_names): no bench cluster is named so, and the random rest is new each run
TTL_PROBE_WORD = "ttlprobe-"
# how long the proof Job may take: the image pull on a new node, gcloud's token, four requests
TTL_PROOF_BUDGET_S = 600.0
# gke-up's exit when the cluster exists but its TTL backstop is not applied or not proven
EXIT_TTL_BACKSTOP_MISSING = 3


def ttl_pool(spec: ClusterSpec) -> tuple[str, str]:
    """(label, value) of the one node pool whose nodes carry the cloud-platform OAuth scope: the platform
    (default) pool, which the cluster create makes with --scopes cloud-platform. The snowplow and loadgen
    pools (node-pools create, gcloud's default gke-default scopes) cannot call the GKE API: a TTL pod there
    could never delete the cluster (#1387 review, blocker)."""
    return spec.platform_pool.labels[0]


def _ttl_pod_spec(image: str, script: str, indent: int, pool: tuple[str, str]) -> str:
    """The pod spec the TTL CronJob's Job runs, and the proof Job (ttl_proof_manifest) too: the
    same image, node pool, namespace and (default) Kubernetes service account, so the proof's
    identity is the CronJob's: the GKE node SA, from the metadata server (the cluster has no
    Workload Identity), with the nodes' cloud-platform scope. Both pods are pinned to the pool that
    carries that scope (ttl_pool: nodeSelector). That pool has no taint, so neither pod tolerates any:
    a pod that tolerated every taint could land on a dedicated pool without the scope."""
    body = "\n".join("    " + ln for ln in script.splitlines())
    pod = f"""\
restartPolicy: Never
nodeSelector:
  {pool[0]}: {pool[1]}
containers:
- name: reaper
  image: {image}
  command: ["/bin/sh", "-c"]
  args:
  - |
{body}"""
    return "\n".join(" " * indent + ln for ln in pod.splitlines())


def self_destruct_manifest(spec: ClusterSpec, image: str = TTL_IMAGE) -> str:
    """A CronJob that deletes THIS cluster once its TTL has passed.

    The only teardown layer that survives the operator's machine dying. It
    runs as the node service account (NODE_SA_NAME; the platform pool has the
    cloud-platform scope), so it works only if that account may get and delete
    THIS cluster (REAPER_PERMISSIONS, granted for snowplow-bench-* clusters
    only): gke-up PROVES that on every run, right after applying it, as that
    very identity (prove_ttl_delete; #1383 gap 3), and a run whose proof fails
    does not go on. It re-checks the labels itself, so a copy applied to the
    wrong cluster deletes nothing.
    """
    _check_name(spec.name)
    exp = spec.ttl_expires
    want = " ".join(f"{k}={v}" for k, v in sorted(BENCH_LABELS.items()))
    script = (
        "set -eu\n"
        f"now=$(date +%s); [ \"$now\" -ge {exp} ] || exit 0\n"
        f"labels=$(gcloud container clusters describe {spec.name} "
        f"--project {spec.project} --region {spec.region} "
        "--format='value(resourceLabels)')\n"
        f"for kv in {want}; do k=${{kv%%=*}}; v=${{kv#*=}}; "
        "echo \"$labels\" | tr ';' '\\n' | grep -qx \"$k=$v\" "
        "|| { echo \"label $kv missing; refusing\"; exit 1; }; done\n"
        f"gcloud container clusters delete {spec.name} --project {spec.project} "
        f"--region {spec.region} --quiet --async\n"
    )
    return f"""\
apiVersion: v1
kind: Namespace
metadata:
  name: {TTL_NAMESPACE}
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: ttl-self-destruct
  namespace: {TTL_NAMESPACE}
  labels:
    purpose: snowplow-bench
spec:
  schedule: "*/10 * * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 0
      template:
        spec:
{_ttl_pod_spec(image, script, 10, ttl_pool(spec))}
"""


def new_probe_token() -> str:
    """The random part of one run's probe names (ttl_probe_names): 40 bits, new on every proof."""
    return secrets.token_hex(5)


def ttl_probe_names(token: str) -> tuple[str, str]:
    """(inside, control): two cluster names that do not exist, one starting with BENCH_NAME_PREFIX and one not,
    both valid GKE names (_check_name's rule: lowercase, digits, hyphens, at most 40) so GKE answers about the
    permission, never about the name's form."""
    return f"{BENCH_NAME_PREFIX}{TTL_PROBE_WORD}{token}", f"{TTL_PROBE_WORD}{token}"


def ttl_proof_manifest(spec: ClusterSpec, image: str = TTL_IMAGE, token: str | None = None) -> str:
    """#1383 gap 3 / run 26h: a Job of the CronJob's own pod spec (_ttl_pod_spec) that tests, as the identity
    the CronJob runs as, what the GKE API EFFECTIVELY lets it do, name-limited grant included: IAM's
    projects.testIamPermissions cannot (it answers for the project, and a grant conditioned on the cluster's
    name holds for no project). For each permission the CronJob uses (TTL_PROBE_METHODS) it calls the cluster's
    own URL, in this cluster's region, for two names that do not exist (ttl_probe_names):
      - BENCH_NAME_PREFIX + "ttlprobe-<random>": 404 NOT_FOUND says the permission is granted for bench names
        (the service looked the cluster up, so the caller was allowed to ask);
      - "ttlprobe-<random>": 403 PERMISSION_DENIED says the grant stops at the name prefix.
    Neither cluster exists, so nothing can be deleted. Each answer is one TTL_PROOF_MARK line: the permission,
    the name, the HTTP code and GKE's answer body (ttl_proof_answer reads it); the token never leaves the pod.
    UNVERIFIED until the first real run: that GKE checks the permission on the requested name before it looks
    the cluster up. Google's API guidance (AIP-211) says to check authorization before anything else, and, for a
    resource that does not exist, that a service "should" check the parent's read-children permission instead;
    GKE's own docs do not say which it does. Either way nothing reads as proven by mistake: a 403 for the bench
    name (what a parent check would answer the SA, which may not list clusters) refuses as "not granted"."""
    _check_name(spec.name)
    inside, control = ttl_probe_names(token or new_probe_token())
    base = f"{TTL_PROOF_API}/projects/{spec.project}/locations/{spec.region}/clusters"
    script = (
        "set -eu\n"
        "tok=$(gcloud auth print-access-token)\n"
        "ans=\"${TMPDIR:-/tmp}/probe.json\"\n"
        "probe() {\n"
        "  rm -f \"$ans\"\n"
        "  code=$(curl -sS -o \"$ans\" -w '%{http_code}' -X \"$2\" -H \"Authorization: Bearer $tok\" "
        "\"$3/$4\") || code=000\n"
        f"  echo \"{TTL_PROOF_MARK}$1 $4 $code $(tr -d '\\n' < \"$ans\" 2>/dev/null || true)\"\n"
        "}\n"
        + "".join(f"probe {perm} {method} '{base}' {name}\n"
                  for perm, method in TTL_PROBE_METHODS.items() for name in (inside, control))
    )
    return f"""\
apiVersion: batch/v1
kind: Job
metadata:
  name: {TTL_PROOF_JOB}
  namespace: {TTL_NAMESPACE}
  labels:
    purpose: snowplow-bench
spec:
  backoffLimit: 0
  activeDeadlineSeconds: {int(TTL_PROOF_BUDGET_S)}
  template:
    spec:
{_ttl_pod_spec(image, script, 6, ttl_pool(spec))}
"""


_ERROR_REASON = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
_ERROR_SERVICE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\.googleapis\.com")


def error_reasons(err: dict) -> str:
    """A Google API error's machine-readable reasons (run 26g): each `error.details[]` ErrorInfo's
    `reason` (SERVICE_DISABLED, IAM_PERMISSION_DENIED, ...) and, when it names one, the API it is about
    (`metadata.service`), as "reason: R (service S), ...". The 403 alone said PERMISSION_DENIED for an
    API that was not enabled. A reason is an upper-case code and a service an API host, each matched
    whole: nothing of the error's free text (its message, which can name the account) gets through.
    "" when the error carries none."""
    out = []
    details = err.get("details")
    for d in details if isinstance(details, list) else []:
        if not isinstance(d, dict) or not isinstance(d.get("reason"), str) or not _ERROR_REASON.fullmatch(d["reason"]):
            continue
        svc = (d.get("metadata") or {}).get("service") if isinstance(d.get("metadata"), dict) else None
        out.append(d["reason"] + (f" (service {svc})" if isinstance(svc, str) and _ERROR_SERVICE.fullmatch(svc)
                                  else ""))
    return f"reason: {', '.join(out)}" if out else ""


def probe_answer(code: str, body: str) -> tuple[str, str]:
    """(verdict, description) of one probe's answer. "404": GKE's NOT_FOUND, "403": its PERMISSION_DENIED, each
    only when the HTTP code AND the Google API error body both say so (a 404 page of a wrong URL is not GKE's
    lookup); "other" for anything else, a success among them. The description names the HTTP code, the error's
    code, status and machine-readable reasons (error_reasons), never its message (it can name the account)."""
    try:
        got = json.loads(body) if body.strip() else None
    except ValueError:
        got = None
    e = got.get("error") if isinstance(got, dict) else None
    if not isinstance(e, dict):
        if code == "000":
            return "other", "no HTTP answer (the request failed)"
        what = ("a success (a cluster of that name exists)" if code.startswith("2") else
                "no Google API error" if isinstance(got, dict) else
                "no answer body" if not body.strip() else "an answer that is not a JSON object")
        return "other", f"HTTP {code}, {what}"
    ecode = e.get("code") if isinstance(e.get("code"), int) else None
    status = e.get("status") if isinstance(e.get("status"), str) and _ERROR_REASON.fullmatch(e["status"]) else None
    reasons = error_reasons(e)
    desc = f"HTTP {code} ({ecode} {status}{'; ' + reasons if reasons else ''})"
    if code == "404" and ecode == 404 and status == "NOT_FOUND":
        return "404", desc
    if code == "403" and ecode == 403 and status == "PERMISSION_DENIED":
        return "403", desc
    return "other", desc


def ttl_proof_answer(logs: str) -> tuple[bool, str]:
    """(proven, why) from the proof pod's log (ttl_proof_manifest's TTL_PROOF_MARK lines). For EACH permission the
    CronJob uses (TTL_PROBE_METHODS), both of:
      - the name starting with BENCH_NAME_PREFIX answered 404 NOT_FOUND (granted for bench clusters);
      - the name that does not answered 403 PERMISSION_DENIED (the grant stops at the prefix).
    Proven only then. 403 for both: not granted. 404 for both: the name limit does not hold (the SA could act on
    any cluster of the project, krateo-057 included): refused all the same. Anything else, a missing answer
    among them, refuses, naming the HTTP code, the error's status and reasons (probe_answer)."""
    rows: dict[tuple[str, bool], tuple[str, str, str]] = {}
    bad: list[str] = []
    for ln in (logs or "").splitlines():
        if not ln.startswith(TTL_PROOF_MARK):
            continue
        parts = ln[len(TTL_PROOF_MARK):].split(" ", 3)
        perm, name, code = (parts + ["", "", ""])[:3]
        if perm not in TTL_PROBE_METHODS or TTL_PROBE_WORD not in name or not re.fullmatch(r"\d{3}", code):
            bad.append("the proof pod printed a line that is not one of its probes")
            continue
        key = (perm, name.startswith(BENCH_NAME_PREFIX))
        if key in rows:
            bad.append(f"{perm}: the proof pod answered twice for a {'bench' if key[1] else 'control'} name")
            continue
        rows[key] = (name, *probe_answer(code, parts[3] if len(parts) > 3 else ""))
    if not rows:
        return False, ("the proof pod printed no answer (its gcloud token or its requests failed before GKE "
                       "answered)")
    good = []
    for perm in TTL_PROBE_METHODS:
        verb = perm.rsplit(".", 1)[1]
        inside, control = rows.get((perm, True)), rows.get((perm, False))
        if inside is None or control is None:
            bad.append(f"{perm}: the proof pod printed no answer for its "
                       f"{BENCH_NAME_PREFIX + ' name' if inside is None else 'control name'}")
            continue
        (ni, vi, di), (nc, vc, dc) = inside, control
        if vi == "404" and vc == "403":
            good.append(f"{perm}: {ni} answered {di}, {nc} answered {dc}")
        elif vi == "403" and vc == "403":
            bad.append(f"{perm} is not granted to the node SA, not even on {BENCH_NAME_PREFIX}* clusters ({ni} "
                       f"answered {di}; {nc} answered {dc})")
        elif vi == "404" and vc == "404":
            bad.append(f"{perm}: the name limit does not hold: {nc}, which does not start with {BENCH_NAME_PREFIX}, "
                       f"answered {dc} too, so the node SA may {verb} ANY cluster of the project, krateo-057 "
                       f"included")
        else:
            bad.append(f"{perm}: {ni} answered {di} and {nc} answered {dc}, not 404 NOT_FOUND and 403 "
                       f"PERMISSION_DENIED")
    if bad:
        return False, "; ".join(bad)
    return True, (f"GKE lets the CronJob's identity (the node SA) get and delete {BENCH_NAME_PREFIX}* clusters, and "
                  f"no other ({'; '.join(good)})")


def proof_placement(spec: ClusterSpec, *, run=None) -> dict:
    """{"node", "pool"} the proof Job's pod ran on: its pod's spec.nodeName, and that node's ttl_pool label
    (None for either that could not be read)."""
    run = run or execute
    k = _kubectl(spec)
    label, _value = ttl_pool(spec)
    rc, out = run(k + ["get", "pods", "-n", TTL_NAMESPACE, "-l", f"job-name={TTL_PROOF_JOB}", "-o", "json"],
                  dry_run=False, log=lambda _m: None)
    items = ((_json(out) or {}).get("items") or []) if rc == 0 else []
    node = ((items[0].get("spec") or {}).get("nodeName") if len(items) == 1 else None)
    pool = None
    if node:
        rc, out = run(k + ["get", "node", node, "-o", "json"], dry_run=False, log=lambda _m: None)
        pool = (((_json(out) or {}).get("metadata") or {}).get("labels") or {}).get(label) if rc == 0 else None
    return {"node": node, "pool": pool}


def prove_ttl_delete(spec: ClusterSpec, *, run=None, clock: Callable[[], float] = time.monotonic,
                     sleep: Callable[[float], None] = time.sleep,
                     budget_s: float = TTL_PROOF_BUDGET_S, token: str | None = None) -> tuple[bool, str, dict]:
    """#1383 gap 3: PROVE the TTL CronJob can delete the cluster, and no cluster but a bench one, on this
    run: apply the proof Job (ttl_proof_manifest: the CronJob's pod spec, probing ttl_probe_names(token)),
    wait for it to end within `budget_s`, read where its pod ran (placement: its node and that node's pool,
    which must be ttl_pool's) and its answer (ttl_proof_answer), delete it. (proven, the line saying so, the
    placement). Anything not read is "not proven", never proven."""
    run = run or execute
    k = _kubectl(spec)
    quiet = lambda _m: None  # noqa: E731
    placement: dict = {"node": None, "pool": None}
    rc, _ = run(k + ["apply", "-f", "-"], dry_run=False, input_data=ttl_proof_manifest(spec, token=token), log=quiet)
    if rc != 0:
        return False, f"the proof Job could not be applied (rc={rc})", placement
    try:
        deadline = clock() + budget_s
        state = None
        while True:
            rc, out = run(k + ["get", "job", TTL_PROOF_JOB, "-n", TTL_NAMESPACE, "-o", "json"], dry_run=False,
                          log=quiet)
            st = ((_json(out) or {}).get("status") or {}) if rc == 0 else {}
            if st.get("succeeded"):
                state = "succeeded"
            elif st.get("failed"):
                state = "failed"
            if state or clock() >= deadline:
                break
            sleep(_POLL_S)
        if state is None:
            return False, f"the proof Job did not end within {budget_s:g} s (its pod never answered)", placement
        placement = proof_placement(spec, run=run)
        label, value = ttl_pool(spec)
        if placement["pool"] != value:
            return False, (f"the proof pod ran on node {placement['node']} of pool {placement['pool']}, not the "
                           f"{label}={value} pool the CronJob runs on (the one with the cloud-platform scope): "
                           f"what it proves is not the CronJob's"), placement
        rc, logs = run(k + ["logs", f"job/{TTL_PROOF_JOB}", "-n", TTL_NAMESPACE], dry_run=False, log=quiet)
        if rc != 0:
            return False, f"the proof Job {state}, and its log could not be read (rc={rc})", placement
        ok, why = ttl_proof_answer(logs)
        return ok, why if ok or state == "succeeded" else f"the proof Job failed: {why}", placement
    finally:
        run(k + ["delete", "job", TTL_PROOF_JOB, "-n", TTL_NAMESPACE, "--ignore-not-found", "--wait=false"],
            dry_run=False, log=quiet)


# ─── Execution ──────────────────────────────────────────────────────────────


# gcloud's error text names the operator's account ("This command is
# authenticated as <account> …", in its 404 and 503 answers), and kubectl's
# can name a user ("User \"…\" cannot …"). None of it may reach a log, a
# record or verdict.json (#900 review): only the code — bench.identity, the
# bench's one identity redaction (run606.sh's kerr_line uses it too).
from bench.identity import error_summary  # noqa: E402,F401  (imports nothing from bench)
from bench import errtail  # noqa: E402  (imports nothing from bench)


# #1172 B3 / #1383 gap 1: gcloud's `compute ... list` commands go through the SDK's
# MultiScopeLister (googlecloudsdk/api_lib/compute/lister.py), which collects each failed
# request's HttpError and, while the compute/allow_partial_error property is true (its
# default, core/properties.py), only warns (utils.WarnIfPartialRequestFail): a list whose
# requests failed (a 401, a missing compute.*.list permission, an unreachable zone) exits
# 0, prints [] (or a partial list) and writes "WARNING: Some requests did not succeed." on
# stderr. With the property false the same list exits 1 with "ERROR: ... Some requests did
# not succeed", which every caller reads as a failed read (fail closed). ONE definition,
# applied by the two executors that run gcloud (execute() below, bench.gcevm.gcloud()) to
# every compute list they run, so no call site can leave it out: the disk backstop, the LB
# release and the address backstop, the quota pre-check, vm606's and testvm's lists.
COMPUTE_LIST_ENV = {"CLOUDSDK_COMPUTE_ALLOW_PARTIAL_ERROR": "false"}


def is_compute_list(argv: list[str]) -> bool:
    """A `gcloud compute <collection ...> list` argv (with or without the leading "gcloud"):
    its command words (each word before the first flag) start with compute and hold list."""
    words: list[str] = []
    for t in argv[1:] if argv[:1] == ["gcloud"] else argv:
        if str(t).startswith("-"):
            break
        words.append(str(t))
    return words[:1] == ["compute"] and "list" in words[1:]


# #1674 (run 34, 13:38:45Z): with user credentials and no quota project, gcloud sends no X-Goog-User-Project header, so Google
# bills the call to gcloud's own shared SDK client project (32555940559, CLOUDSDK_CLIENT_ID in googlecloudsdk/core/config.py):
# `projects describe` answered 429 on ITS ReadRequestsPerMinutePerProject (2400, shared by every gcloud user on a user account)
# while our project had made 6 such reads in 24 h. The bench bills the run's OWN project for every gcloud call: the variable
# below is set by gcloud_env, the ONE environment builder every gcloud spawn site uses, from the project the argv itself names
# (never a constant, never a knob). A call that names no project is listed in NO_PROJECT_CALLS and runs as before.
QUOTA_PROJECT_ENV = "CLOUDSDK_BILLING_QUOTA_PROJECT"
#: the evidence bucket's name is the project's (bench.durable.bucket_name): its project is read back from it
EVIDENCE_BUCKET_PREFIX = "snowplow-bench-evidence-"
_PROJECT_ID = re.compile(r"^[a-z][a-z0-9-]{0,28}[a-z0-9]$|^[a-z]$")
_EVIDENCE_URL = re.compile(rf"^gs://{re.escape(EVIDENCE_BUCKET_PREFIX)}([a-z0-9-]+)(?:/|$)")
#: the gcloud calls that name no project and call no quota-limited project API: `auth print-access-token` (the OAuth token
#: endpoint) and `version`. Nothing else may run without one (tests/test_1674_quota_project.py holds the argv builders to it).
NO_PROJECT_CALLS = (("auth", "print-access-token"), ("version",))


def quota_project_of(argv: list[str]) -> str | None:
    """The project a gcloud argv names, which its calls are billed to: `--project P` / `--project=P` (the flags before a
    `--` that starts a remote command), else `projects <verb> P`, else the project's evidence bucket gs://<prefix><P>/...
    (a project id only: anything else is None). None for an argv that names none."""
    toks = [str(t) for t in (argv[1:] if argv[:1] == ["gcloud"] else argv)]
    cut = toks.index("--") if "--" in toks else len(toks)
    toks = toks[:cut]
    found: str | None = None
    for i, t in enumerate(toks):
        if t == "--project" and i + 1 < len(toks):
            found = toks[i + 1]
        elif t.startswith("--project="):
            found = t.split("=", 1)[1]
        if found:
            break
    if not found:
        words: list[str] = []
        for t in toks:
            if t.startswith("-"):
                break
            words.append(t)
        if words[:1] == ["projects"] and len(words) >= 3:
            found = words[2]
    if not found:
        for t in toks:
            m = _EVIDENCE_URL.match(t)
            if m:
                found = m.group(1)
                break
    return found if found and _PROJECT_ID.match(found) else None


class NoQuotaProject(RuntimeError):
    """A gcloud argv from which no project can be derived (#1674): billed to nobody we choose, it would go back to gcloud's
    shared SDK client project, the failure it exists to prevent. Raised, never swallowed: the call names its project."""


def _command_words(argv: list[str]) -> list[str]:
    words: list[str] = []
    for t in argv[1:] if argv[:1] == ["gcloud"] else argv:
        if str(t).startswith("-"):
            break
        words.append(str(t))
    return words


def gcloud_env(argv: list[str], env: dict | None) -> dict | None:
    """The environment `argv` runs with: `env` (None: inherited), for a compute list COMPUTE_LIST_ENV over it (it wins over a
    caller's own value), and for a gcloud argv QUOTA_PROJECT_ENV = the project it names over it (#1674: the call is billed to
    the run's own project, never to gcloud's shared SDK client project). A gcloud argv that names NO project and is not one of
    NO_PROJECT_CALLS raises NoQuotaProject naming the call: it would silently fall back to that shared project. A
    non-gcloud argv keeps `env`."""
    out = env
    if is_compute_list(argv):
        out = dict(os.environ if out is None else out, **COMPUTE_LIST_ENV)
    if argv[:1] != ["gcloud"]:
        return out
    project = quota_project_of(argv)
    if project:
        return dict(os.environ if out is None else out, **{QUOTA_PROJECT_ENV: project})
    words = tuple(_command_words(argv))
    if any(words[:len(c)] == c for c in NO_PROJECT_CALLS):
        return out
    raise NoQuotaProject(f"the gcloud call `gcloud {' '.join(words[:4])} ...` names no project (--project P, projects <verb> P, or "
                         f"the project's evidence bucket): it would bill gcloud's shared SDK client project (#1674); pass its "
                         f"project explicitly")


def execute(argv: list[str], *, dry_run: bool, env: dict | None = None,
            input_data: str | None = None, timeout: float = 3600,
            log: Callable[[str], None] = print,
            stderr_out: list[str] | None = None) -> tuple[int, str]:
    """Run one argv (or print it under dry-run). Returns (rc, stdout); the
    stderr is appended to `stderr_out` when given."""
    shown = " ".join(argv)
    if dry_run:
        log(f"DRY-RUN: {shown}")
        return 0, ""
    log(f"RUN: {shown}")
    proc = subprocess.run(argv, capture_output=True, text=True,
                          env=gcloud_env(argv, env), input=input_data, timeout=timeout)
    if proc.returncode != 0:
        # never the free stderr: gcloud's names the operator's account (error_summary)
        log(f"  rc={proc.returncode} ({error_summary(proc.stderr)})")
    if stderr_out is not None:
        stderr_out.append(proc.stderr or "")
    return proc.returncode, proc.stdout


def run_with_teardown(spec: ClusterSpec, body: Callable[[], int], *,
                      teardown: Callable[[ClusterSpec], None],
                      install_signals: bool = True) -> int:
    """Run `body`, then ALWAYS call `teardown(spec)` — on return, on an
    exception, and on SIGINT/SIGTERM/SIGHUP (converted to an exception so the
    finally runs). A teardown failure is reported loudly and turns the exit
    code non-zero; it never masks the body's own exception.
    """
    previous = {}

    def _raise(signum, _frame):
        raise KeyboardInterrupt(f"signal {signum}")

    if install_signals:
        for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            previous[s] = signal.signal(s, _raise)
    rc = 1
    teardown_failed = False
    try:
        rc = int(body())
    finally:
        try:
            teardown(spec)
        except Exception as e:  # noqa: BLE001 — must report, never mask
            teardown_failed = True
            sys.stderr.write(
                f"TEARDOWN FAILED for {spec.name}: {type(e).__name__}: {e}\n"
                f"Delete it by hand: {' '.join(delete_command(spec))}\n")
        finally:
            for s, h in previous.items():
                signal.signal(s, h)
    # Reached only when body() returned (an exception propagates above).
    return rc or (1 if teardown_failed else 0)


# GKE refuses a delete while another operation runs on the cluster (run 15
# B: a node-pool / upgrade operation in flight at teardown): "Cluster is
# running incompatible operation operation-<id>".
_INCOMPATIBLE_OP = re.compile(r"running incompatible operation (operation-[A-Za-z0-9-]+)")


def operation_wait_command(op: str, spec: ClusterSpec, location: str | None = None) -> list[str]:
    return ["gcloud", "container", "operations", "wait", op,
            "--project", spec.project, *_location_flag(location or spec.region)]


# gcloud's answer for a cluster that is not at the location asked:
# "ResponseError: code=404, message=Not found: projects/…/locations/…/clusters/…"
# — exactly HTTP 404 (code=404) or the API status NOT_FOUND; never a message
# text like "Not found:" (it rides on other status codes too) (#917 F5/N8)
_NOT_FOUND = re.compile(r"\bcode=404\b|\bNOT_FOUND\b")


def find_cluster(spec: ClusterSpec, *, log: Callable[[str], None] = print,
                 legacy_zonal: bool = False) -> tuple[str, dict]:
    """(location, describe) of the bench cluster `spec` names: in its region
    (runs 17+). Only with `legacy_zonal` (gke-down --legacy-zonal, a manual
    cleanup; run606 never passes it) and only when the region answers
    NotFound, in its node zone (a zonal cluster made before run 17, #899 F3):
    in run606's teardown a regional create that failed before the cluster
    existed must never lead to a same-named zonal cluster. Any other describe
    failure raises: an unanswered describe is not evidence the cluster is
    elsewhere."""
    for location in (spec.region, spec.zone) if legacy_zonal else (spec.region,):
        err: list[str] = []
        rc, out = execute(describe_command(spec, location), dry_run=False, log=log, stderr_out=err)
        if rc == 0:
            d = json.loads(out)
            if d.get("name") != spec.name:
                raise NotDeletable(f"describe of {spec.name} in {location} returned {d.get('name')!r}")
            return location, d
        not_found = bool(_NOT_FOUND.search(err[-1] if err else ""))
        if not not_found:
            raise RuntimeError(f"describe {spec.name} in {location} failed (rc={rc})")
        if not legacy_zonal:
            raise ClusterNotFound(f"no cluster {spec.name} in region {spec.region} (its exact-name describe "
                                  f"answered NotFound): nothing to delete (a zonal cluster made before run 17 "
                                  f"is deleted only by hand: gke-down --legacy-zonal)")
        if location == spec.zone:
            raise RuntimeError(f"describe {spec.name} failed (rc={rc}): not found in region "
                               f"{spec.region} nor in zone {spec.zone}; it may already be gone")
        log(f"{spec.name} not found in region {spec.region}; looking in zone {spec.zone} "
            f"(a zonal cluster made before run 17)")
    raise AssertionError("unreachable")


# gke-down's budget when none is given (run606.sh passes DOWN_BUDGET_S, whose
# default is this same 900 s: a test pins the two). Bounds every wait of a
# teardown — the PV release, an in-flight operation, the NotFound poll —
# including gke-up's own teardown after a failed create.
DEFAULT_DOWN_BUDGET_S = 900.0
# #1383 gap 2: what a delete GKE accepted is, until a describe answers NotFound
NOT_CONFIRMED_GONE = "delete requested, NOT confirmed gone"
BACKSTOP_FAILED = "DISK BACKSTOP FAILED"
ADDRESS_BACKSTOP_FAILED = "ADDRESS BACKSTOP FAILED"


def teardown(spec: ClusterSpec, *, dry_run: bool,
             log: Callable[[str], None] = print,
             budget_s: float | None = None,
             clock: Callable[[], float] = time.monotonic,
             sleep: Callable[[float], None] = time.sleep,
             legacy_zonal: bool = False,
             record: dict | None = None,
             lb_need: int | None = None) -> list[str]:
    """Describe → assert_deletable → release the LoadBalancer Services →
    release the PVC disks → delete → wait for the cluster to be gone → delete
    this cluster's leftover disks and addresses by exact name. Raises when
    not deletable or the delete call fails, so run_with_teardown reports it.
    Returns the backstops' problems (each also written to stderr as DISK
    BACKSTOP FAILED / ADDRESS BACKSTOP FAILED): disks or addresses of the
    cluster may be left. `record["confirmed_gone"]` says whether the cluster
    IS deleted: True only once its describe answered NotFound; False when
    the budget ran out first (NOT_CONFIRMED_GONE, said on stderr: the delete
    was requested, never "deleted"; #1383 gap 2).

    #1026: the LoadBalancer Services go first (release_lb_services, within a
    quarter of the budget), their address names recorded; after the delete
    address_backstop deletes what is left of THOSE names, unused. `record`
    (a dict) receives the teardown record: lb_services, lb_release,
    deleted_disks, disk_problems, leaked_addresses, address_problems, and with
    `lb_need` (what the preflight derived) lb_need_check.

    #895: PVC disks survive `clusters delete`. First every PVC goes and the CSI
    driver deletes its disk (release_pvc_disks, within half of the budget);
    then, the cluster gone, disk_backstop deletes whatever of THIS cluster is
    left (its own PVs' disks, and disks GKE labelled with this cluster's name
    and id) — never another cluster's. `budget_s` None = DEFAULT_DOWN_BUDGET_S.

    A delete refused because another operation is in flight on the cluster
    waits for THAT operation (`gcloud container operations wait`, bounded by
    what is left of the budget), then retries the delete — as often as the
    cluster names a new in-flight operation, until the budget is spent.
    Any other delete failure raises at once.

    The cluster is looked up in its region. With `legacy_zonal` only (a
    manual cleanup: gke-down --legacy-zonal; run606 never passes it), on
    NotFound there it is looked up in its node zone (a zonal cluster made
    before run 17) and deleted where it was found (#899 F3)."""
    rec = record if record is not None else {}
    rec.update({"cluster": spec.name, "region": spec.region, "lb_need": lb_need})
    if dry_run:
        execute(describe_command(spec), dry_run=True, log=log)
        execute(_kubectl(spec) + ["apply", "--server-side", "--field-manager=bench-teardown", "-f", "-"],
                dry_run=True, log=log)
        log(f"DRY-RUN: (stdin: ValidatingAdmissionPolicy {NO_NEW_LBS}, then a server-side dry-run LoadBalancer "
            f"Service that must be denied)")
        execute(_kubectl(spec) + ["get", "svc", "--all-namespaces", "-o", "json"], dry_run=True, log=log)
        execute(_kubectl(spec) + ["delete", "svc", "-n", "<ns>", "<each LoadBalancer Service>", "--wait=false"],
                dry_run=True, log=log)
        execute(_gce_list_command("forwarding-rules", spec, ["<each recorded address name>"]), dry_run=True,
                log=log)
        execute(_kubectl(spec) + ["apply", "--server-side", "--field-manager=bench-teardown", "-f", "-"],
                dry_run=True, log=log)
        log(f"DRY-RUN: (stdin: ValidatingAdmissionPolicy {NO_NEW_CLAIMS}, then a server-side dry-run claim "
            f"that must be denied)")
        execute(_kubectl(spec) + ["delete", "pvc", "--all", "--all-namespaces", "--wait=false"],
                dry_run=True, log=log)
        execute(delete_command(spec), dry_run=True, log=log)
        execute(disks_list_command(spec, cluster_id="<the cluster's id, base32>",
                                   names=["<each recorded PV's disk>"]), dry_run=True, log=log)
        execute(_gce_list_command("addresses", spec, ["<each recorded address name>"]), dry_run=True, log=log)
        return []
    location, describe = find_cluster(spec, log=log, legacy_zonal=legacy_zonal)
    assert_deletable(describe)
    # the end-of-run sweep (bench.sweep) reads it here: a PVC disk late enough to carry only GKE's id label
    rec["cluster_id_b32"] = cluster_id_b32(describe)
    delete_argv = delete_command(spec.name, project=spec.project, location=location)
    budget = DEFAULT_DOWN_BUDGET_S if budget_s is None else budget_s
    start = clock()
    deadline = start + budget
    # #1026: a quarter of the budget releases the LoadBalancer Services, up to half the PVs;
    # the rest deletes the cluster and runs the backstops
    lb = release_lb_services(spec, describe, log=log, clock=clock, sleep=sleep, deadline=start + budget / 4)
    rec.update({"lb_services": lb["services"], "lb_release": lb["state"]})
    if lb_need is not None and lb["services"] is not None:
        n = len(lb["services"])
        rec["lb_need_check"] = (f"OK: {n} LoadBalancer Service(s), the preflight derived {lb_need}" if n <= lb_need
                                else f"UNDER-COUNTED: {n} LoadBalancer Service(s), the preflight derived only "
                                     f"{lb_need} (bench/lb_need.py does not see what made the others)")
        if n > lb_need:
            log(rec["lb_need_check"])
            sys.stderr.write(f"{rec['lb_need_check']}\n")
    recorded = release_pvc_disks(spec, describe, log=log, clock=clock, sleep=sleep,
                                 deadline=start + budget / 2)
    while True:
        err: list[str] = []
        rc, _ = execute(delete_argv, dry_run=False, log=log, stderr_out=err)
        if rc == 0:
            problems = []
            disk_problems: list[str] = []
            address_problems: list[str] = []
            rec.update({"deleted_disks": None, "leaked_addresses": None})
            cid = cluster_id_b32(describe)
            gone = wait_cluster_gone(spec, log=log, deadline=deadline, clock=clock, sleep=sleep, location=location)
            # #1383 gap 2: "deleted" only from the describe that answered NotFound; a delete GKE
            # accepted (--async) whose cluster still answered at the budget's end is NOT deleted
            rec["confirmed_gone"] = gone
            if not gone:
                msg = (f"{spec.name}: {NOT_CONFIRMED_GONE}: its describe still answered when the {budget:g} s "
                       f"budget ran out; check it with {' '.join(describe_command(spec, location))}")
                log(msg)
                sys.stderr.write(msg + "\n")
            try:
                if gone:
                    rec["deleted_disks"] = disk_backstop(spec, cluster_id=cid, recorded=recorded, log=log,
                                                         deadline=deadline, clock=clock, sleep=sleep)
                else:
                    raise RuntimeError(
                        f"skipped: {spec.name} still being deleted when the {budget:g} s budget ran out, so "
                        f"its disks were never checked; once it is gone list them with "
                        f"{' '.join(disks_list_command(spec, cluster_id=cid, names=[d['disk'] for d in recorded]))}")
            except RuntimeError as e:
                # the cluster IS deleted; a disk possibly left over is said loudly, not as a failed delete
                disk_problems.append(str(e))
            if gone:
                rec["leaked_addresses"], address_problems = address_backstop(
                    spec, services=lb["services"], log=log, deadline=deadline, clock=clock)
            elif lb["services"] != []:          # no LoadBalancer Service at all: nothing to check
                names = [s["address"] for s in lb["services"] or [] if s["address"]]
                address_problems.append(
                    f"skipped: {spec.name} still being deleted when the {budget:g} s budget ran out, so its "
                    f"addresses were never checked"
                    + (f"; once it is gone list them with {' '.join(_gce_list_command('addresses', spec, names))}"
                       if names else ""))
            else:
                rec["leaked_addresses"] = []
            for tag, ps in ((BACKSTOP_FAILED, disk_problems), (ADDRESS_BACKSTOP_FAILED, address_problems)):
                for p in ps:
                    problems.append(p)
                    log(f"{tag}: {p}")
                    sys.stderr.write(f"{tag} for {spec.name}: {p}\n")
            rec.update({"disk_problems": disk_problems, "address_problems": address_problems})
            return problems
        m = _INCOMPATIBLE_OP.search(err[-1] if err else "")
        left = deadline - clock()
        if m is None or left <= 0:
            raise RuntimeError(f"delete {spec.name} failed (rc={rc})"
                               + (f"; still blocked by {m.group(1)} when the budget ran out" if m else ""))
        log(f"delete {spec.name} blocked by in-flight {m.group(1)}: waiting for it, then retrying")
        try:
            wrc, _ = execute(operation_wait_command(m.group(1), spec, location), dry_run=False, log=log,
                             timeout=left)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"delete {spec.name}: {m.group(1)} still running when the "
                               f"budget ran out") from None
        if wrc != 0:
            log(f"  waiting for {m.group(1)} failed (rc={wrc}); retrying the delete anyway")


# ─── PVC disks: quota, release at teardown, exact backstop (#895) ───────────
#
# Run 16 attempt 1 never measured: the CSI-provisioned PVC disks (pd-balanced,
# counted against the region's SSD_TOTAL_GB) survive `clusters delete`; ~32 GB
# per bench cluster piled up until ClickStack's MongoDB PVC could not be
# provisioned (QUOTA_EXCEEDED, limit 500 in europe-west4).
#
# The disks are attributable without anything of ours: GKE puts the cluster's
# own resource labels (created-by=bench-gke, purpose, issue, owner — see
# create_commands) and its name and id on every PD CSI disk it provisions —
# but not all at once (#954). The id label (cluster-id-gke-io) comes with the
# disk; goog-k8s-cluster-name and the rest come by later setLabels calls, so a
# disk provisioned seconds before its cluster went (run 17: the StatefulSets
# re-created their claims during the PVC release) carries the id and NOT the
# name. A disk is this cluster's by its id; the name label, when present, must
# not name another cluster.

PD_CSI = "pd.csi.storage.gke.io"
SSD_QUOTA_METRIC = "SSD_TOTAL_GB"
# The disk labels GKE's PD CSI driver puts on every PVC disk (read 2026-10-25
# from the project's disks: krateo-057's carry both id keys, the release
# cluster's the base32 one): the value is base32 of the cluster's `id`.
GKE_DISK_CLUSTER_NAME = "goog-k8s-cluster-name"
GKE_DISK_CLUSTER_ID_KEYS = ("goog-gke-cluster-id-base32", "cluster-id-gke-io")
PROVISIONED_BY = "pv.kubernetes.io/provisioned-by"
# One bench cluster's PVCs: run 14's diagnostics/pvcs.json — ClickStack
# ClickHouse 15Gi + Keeper 5Gi + MongoDB data 10G + logs 2G — and, since the
# install runs krateo-057's installer features (bench/installer_features.py:
# coreAgents on), kagent's bundled PostgreSQL 500Mi (the kagent chart the
# installer pins, rendered with the installer's values), each rounded up to
# whole GB as GCE provisions a disk (pvc_footprint_gb; a test pins the two).
BENCH_PVC_FOOTPRINT_GB = 33
_POLL_S = 15.0

_QTY = re.compile(r"^([0-9.]+)\s*([KMGTPE]i?|[kmgtpe])?$")
_QTY_MULT = {None: 1, "k": 1e3, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18,
             "Ki": 2 ** 10, "Mi": 2 ** 20, "Gi": 2 ** 30, "Ti": 2 ** 40, "Pi": 2 ** 50, "Ei": 2 ** 60}


def disk_gb(quantity: str) -> int:
    """A Kubernetes storage quantity as the whole-GB disk GCE provisions for it
    (GCE "GB" are GiB; a request is rounded up)."""
    m = _QTY.match(str(quantity).strip())
    if not m:
        raise ValueError(f"not a storage quantity: {quantity!r}")
    return max(1, -(-int(float(m.group(1)) * _QTY_MULT[m.group(2)]) // 2 ** 30))


def pvc_footprint_gb(pvcs: Iterable[dict]) -> int:
    """Sum of the disks a set of PVC records (diag606 pvcs.json rows, or
    `kubectl get pvc -o json` items) provisions."""
    tot = 0
    for p in pvcs:
        req = p.get("request") or ((((p.get("spec") or {}).get("resources") or {}).get("requests") or {})
                                   .get("storage"))
        if req:
            tot += disk_gb(req)
    return tot




def region_quotas_command(project: str, zone: str) -> list[str]:
    """Every quota of the region, its limit and usage (#1171: RUN_QUOTAS reads them)."""
    return ["gcloud", "compute", "regions", "describe", region_of(zone), "--project", project,
            "--format", "json"]


# ─── GKE's per-location cluster limit (#985) ────────────────────────────────
#
# Run 18 lost both arms ~19 s into gke-up: "Your project already has the
# maximum number of clusters (3) in location europe-west4" — krateo-installer-
# release and run 17's two clusters held the three. GKE's limit is a Cloud
# Quotas quota: `ClustersPerRegion` (metric container.googleapis.com/
# clusters_per_region, dimension region) for a regional cluster — every bench
# cluster since run 17 — and `ClustersPerZone` for a zonal one; read
# 2026-10-29 from the project (value 3 in every region). The limit is READ,
# never a constant. gcloud has the Cloud Quotas API only as an `alpha`
# component, so it is read over REST with gcloud's own access token (kept in
# memory), at gcloud's endpoint-override name
# (CLOUDSDK_API_ENDPOINT_OVERRIDES_CLOUDQUOTAS, the root URL) when one is set.
# Every cluster in the location counts, whatever its status or owner.

CLOUD_QUOTAS_API = "https://cloudquotas.googleapis.com/"
CLUSTER_QUOTA_ID = "ClustersPerRegion"


def all_clusters_command(project: str) -> list[str]:
    """Every cluster of the project, any location, owner or status."""
    return ["gcloud", "container", "clusters", "list", "--project", project, "--format", "json"]


def cluster_quota_url(project: str) -> str:
    root = os.environ.get("CLOUDSDK_API_ENDPOINT_OVERRIDES_CLOUDQUOTAS") or CLOUD_QUOTAS_API
    return (f"{root.rstrip('/')}/v1/projects/{project}/locations/global/services/container.googleapis.com/"
            f"quotaInfos/{CLUSTER_QUOTA_ID}")


def read_cluster_quota(project: str, *, run=execute, fetch=None) -> tuple[dict | None, str]:
    """(the ClustersPerRegion quotaInfo, "") or (None, why it was not read)."""
    import urllib.error
    import urllib.request
    rc, tok = run(["gcloud", "auth", "print-access-token"], dry_run=False, log=lambda _m: None)
    tok = (tok or "").strip()
    if rc != 0 or not tok:
        return None, f"no gcloud access token (rc={rc})"
    url = cluster_quota_url(project)
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {tok}", "x-goog-user-project": project})
    try:
        if fetch is not None:
            return fetch(req), ""
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.load(r), ""
    except urllib.error.HTTPError as e:
        return None, f"the Cloud Quotas API answered HTTP {e.code} for {CLUSTER_QUOTA_ID}"
    except (urllib.error.URLError, OSError, ValueError) as e:
        return None, f"the Cloud Quotas API did not answer ({type(e).__name__})"


def cluster_limit(info: dict | None, region: str) -> int | None:
    """The ClustersPerRegion value that applies to `region`: the dimensions
    entry naming the region itself, else the one whose applicableLocations
    holds it. None when neither (the limit is not known)."""
    rows = (info or {}).get("dimensionsInfos") or []
    exact = [d for d in rows if ((d.get("dimensions") or {}).get("region")) == region]
    cover = [d for d in rows if region in (d.get("applicableLocations") or [])]
    for d in exact or cover:
        v = ((d.get("details") or {}).get("value"))
        try:
            return int(v)
        except (TypeError, ValueError):
            return None
    return None


def cluster_count_fit(limit: int | None, clusters: list[dict] | None, region: str,
                      need: int) -> tuple[bool, str]:
    """Do `need` more regional clusters fit GKE's per-location limit in
    `region`, beside every cluster already there (any status, any owner)?
    -1 is GKE's "unlimited"; an unread limit or listing is "unknown": no fit."""
    if limit is None:
        return False, f"GKE's {CLUSTER_QUOTA_ID} limit for {region} could not be read: whether the run fits is unknown"
    if clusters is None:
        return False, f"the project's clusters could not be listed: whether the run fits in {region} is unknown"
    there = sorted(f"{c.get('name')} ({c.get('status')})" for c in clusters if c.get("location") == region)
    if limit < 0:
        return True, f"GKE clusters in {region}: {len(there)} present, no limit; the run needs {need}"
    free = limit - len(there)
    return free >= need, (f"GKE clusters in {region}: {len(there)} of {limit} ({CLUSTER_QUOTA_ID}): "
                          f"{', '.join(there) or 'none'}; {max(free, 0)} free, the run needs {need}")


def cluster_quota_check(project: str, zone: str, need: int, *, run=execute, fetch=None) -> tuple[bool, str]:
    """Read the limit and the clusters, then cluster_count_fit (a read: nothing is created)."""
    region = region_of(zone)
    info, why = read_cluster_quota(project, run=run, fetch=fetch)
    if info is None:
        return False, f"GKE's {CLUSTER_QUOTA_ID} limit could not be read ({why}): whether the run fits is unknown"
    clusters, _why = list_clusters(project, run=run)          # fails closed (#1383: missing zones too)
    return cluster_count_fit(cluster_limit(info, region), clusters, region, need)


def _kubectl(spec: ClusterSpec) -> list[str]:
    return ["kubectl", f"--kubeconfig={spec.kubeconfig}", f"--context={kube_context(spec)}",
            "--request-timeout=30s"]


_HANDLE = re.compile(r"^projects/([^/]+)/(zones|regions)/([^/]+)/disks/([^/]+)$")


def pv_disks(pv_list: dict) -> list[dict]:
    """The GCE disks behind the cluster's PD CSI PersistentVolumes, with
    whether the PD CSI driver provisioned each (its provisioned-by
    annotation) — a statically bound PV may point at any disk."""
    out = []
    for pv in pv_list.get("items") or []:
        csi = ((pv.get("spec") or {}).get("csi") or {})
        m = _HANDLE.match(csi.get("volumeHandle") or "")
        if csi.get("driver") != PD_CSI or not m:
            continue
        md = pv.get("metadata") or {}
        out.append({"pv": md.get("name"), "project": m.group(1), "location": m.group(3), "disk": m.group(4),
                    "dynamic": (md.get("annotations") or {}).get(PROVISIONED_BY) == PD_CSI,
                    "reclaim": (pv.get("spec") or {}).get("persistentVolumeReclaimPolicy"),
                    "gb": disk_gb(((pv.get("spec") or {}).get("capacity") or {}).get("storage") or "1Gi")})
    return out


def _ours(d: dict, spec: ClusterSpec) -> bool:
    """A PV's disk this cluster provisioned: by the PD CSI driver, in this
    project and this zone."""
    return d["dynamic"] and d["project"] == spec.project and d["location"] == spec.zone


def cluster_id_b32(describe: dict) -> str | None:
    """The value GKE's PD CSI driver writes as goog-gke-cluster-id-base32 (and
    cluster-id-gke-io): base32 of the cluster's `id`, lowercase, no padding."""
    import base64
    cid = describe.get("id")
    try:
        return base64.b32encode(bytes.fromhex(cid)).decode().lower().rstrip("=") if cid else None
    except ValueError:
        return None


def cluster_disks(disks: Iterable[dict], *, name: str, cluster_id: str | None, zone: str,
                  recorded: Iterable[str] = ()) -> list[dict]:
    """THIS cluster's disks among `disks`, attached or not: in the cluster's
    zone and either carrying this cluster's id in one of GKE's id labels
    (cluster-id-gke-io, goog-gke-cluster-id-base32) with no name label naming
    another cluster, or recorded from this cluster's own PersistentVolumes
    before it went (and labelled for no other cluster). The id is enough: GKE
    writes it with the disk, the name label only later (#954: run 17's
    leftovers carried the id alone). Never a pattern: another cluster's disk
    differs in id, or names its own cluster."""
    _check_name(name)
    rec = set(recorded)
    out = []
    for d in disks:
        lab = d.get("labels") or {}
        dz = str(d.get("zone") or "").rsplit("/", 1)[-1]
        if dz != zone:
            continue
        named = lab.get(GKE_DISK_CLUSTER_NAME) in (None, name)
        by_id = (named and cluster_id is not None
                 and any(lab.get(k) == cluster_id for k in GKE_DISK_CLUSTER_ID_KEYS))
        by_record = (d.get("name") in rec and named
                     and all(lab.get(k) in (None, cluster_id) for k in GKE_DISK_CLUSTER_ID_KEYS))
        if by_id or by_record:
            out.append(d)
    return sorted({d["name"]: d for d in out}.values(), key=lambda d: d["name"])


def backstop_disks(disks: Iterable[dict], *, name: str, cluster_id: str | None, zone: str,
                   recorded: Iterable[str] = ()) -> list[str]:
    """The exact names of THIS cluster's leftover disks that are safe to delete
    now: its disks (cluster_disks) attached to nothing."""
    return [d["name"] for d in cluster_disks(disks, name=name, cluster_id=cluster_id, zone=zone,
                                             recorded=recorded) if not d.get("users")]


def disk_pvc(d: dict) -> str | None:
    """The claim a PD CSI disk was provisioned for, from the JSON description
    the driver writes (kubernetes.io/created-for/pvc/{namespace,name})."""
    try:
        desc = json.loads(d.get("description") or "")
    except ValueError:
        return None
    if not isinstance(desc, dict) or "kubernetes.io/created-for/pvc/name" not in desc:
        return None
    return f"{desc.get('kubernetes.io/created-for/pvc/namespace')}/{desc['kubernetes.io/created-for/pvc/name']}"


def _disk_line(d: dict) -> str:
    pvc = disk_pvc(d)
    return (f"{d.get('name')} ({d.get('sizeGb')} GB, {'attached' if d.get('users') else 'unattached'}"
            + (f", for PVC {pvc}" if pvc else "") + ")")


def _json(out: str):
    try:
        return json.loads(out or "null")
    except ValueError:
        return None


def _host(url: str | None) -> str | None:
    m = re.match(r"^(?:https?://)?\[?([^\]/:]+)\]?(?::\d+)?(?:/.*)?$", (url or "").strip())
    return m.group(1) if m else None


# #954: the PVC release must not make anything re-create a claim. The claims'
# StatefulSets belong to operators (on 057, 2026-10-28: ClickHouseCluster,
# KeeperCluster, MongoDBCommunity, controller=true), whose CRs belong to the
# platform's helm release: a StatefulSet scaled to 0 or deleted is re-created
# by its operator, a CR by its composition. So the API server itself refuses
# every new PersistentVolumeClaim for the rest of the cluster's life — no
# workload, owner or operator named — before any claim is deleted.
NO_NEW_CLAIMS = "bench-teardown-no-new-claims"
NO_NEW_CLAIMS_MANIFEST = f"""\
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: {NO_NEW_CLAIMS}
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups: [""]
      apiVersions: ["v1"]
      operations: ["CREATE"]
      resources: ["persistentvolumeclaims"]
  validations:
  - expression: "false"
    message: "bench teardown (#954): no new PersistentVolumeClaim while the cluster's disks are released"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {NO_NEW_CLAIMS}
spec:
  policyName: {NO_NEW_CLAIMS}
  validationActions: [Deny]
"""
# the probe of the real condition: a claim the API server must refuse (server-side dry run:
# admission runs, nothing is stored)
NO_NEW_CLAIMS_PROBE = """\
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: bench-teardown-probe
  namespace: default
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
"""


def _kubeconfig_server(k: list[str], describe: dict, *, log: Callable[[str], None]) -> tuple[str | None,
                                                                                               str | None]:
    """(the bench kubeconfig's server host, the cluster's endpoint): nothing
    in the cluster is read for the record or changed unless they are equal."""
    rc, out = execute(k + ["config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}"],
                      dry_run=False, log=log)
    return (_host(out) if rc == 0 else None), describe.get("endpoint")


def _block_new(k: list[str], *, manifest: str, probe: str, policy: str, log: Callable[[str], None],
               deadline: float, clock: Callable[[], float], sleep: Callable[[float], None]) -> bool:
    """Apply `manifest` (a ValidatingAdmissionPolicy named `policy` and its
    binding) and wait — on the real condition, bounded by `deadline` — until
    the API server refuses `probe` (a server-side dry-run create) BY THAT
    POLICY. True once it is in force."""
    rc, _ = execute(k + ["apply", "--server-side", "--field-manager=bench-teardown", "-f", "-"], dry_run=False,
                    log=log, input_data=manifest)
    if rc != 0:
        return False
    while True:
        err: list[str] = []
        rc, _ = execute(k + ["create", "--dry-run=server", "-f", "-"], dry_run=False, log=lambda _: None,
                        input_data=probe, stderr_out=err)
        if rc != 0 and policy in (err[-1] if err else ""):
            return True
        if clock() >= deadline:
            return False
        sleep(_POLL_S)


def block_new_claims(k: list[str], *, log: Callable[[str], None], deadline: float,
                     clock: Callable[[], float], sleep: Callable[[float], None]) -> bool:
    """Apply NO_NEW_CLAIMS and wait — on the real condition, bounded by
    `deadline` — until the API server refuses a new claim (a server-side
    dry-run create is denied by this policy). True once it is in force."""
    return _block_new(k, manifest=NO_NEW_CLAIMS_MANIFEST, probe=NO_NEW_CLAIMS_PROBE, policy=NO_NEW_CLAIMS,
                      log=log, deadline=deadline, clock=clock, sleep=sleep)


def release_pvc_disks(spec: ClusterSpec, describe: dict, *, log: Callable[[str], None],
                      deadline: float, clock: Callable[[], float],
                      sleep: Callable[[float], None]) -> list[dict]:
    """Before the cluster goes: every PVC deleted and the pods holding them
    deleted (their controllers' new pods cannot be scheduled on a terminating
    PVC, so the PVC is released), then wait — bounded by `deadline` — until
    the CSI driver deleted the PVs' disks. Best effort: an unreachable
    cluster or a slow driver leaves the rest to the backstop.

    Nothing is changed unless the bench kubeconfig's server IS this cluster's
    endpoint (describe.endpoint). Only a PV the PD CSI driver provisioned in
    this project and zone is set to reclaim by Delete; any other PD CSI PV
    reclaimed by Delete is set to Retain first, so no PVC deletion here can
    delete a disk this cluster did not create. Returns this cluster's own
    PV disks (for the backstop)."""
    k = _kubectl(spec)
    rc, out = execute(k + ["get", "pv", "-o", "json"], dry_run=False, log=log)
    pvs = _json(out) if rc == 0 else None
    if not isinstance(pvs, dict):
        log(f"PVC release: could not list {spec.name}'s PVs (rc={rc}); the disk backstop runs after the delete")
        return []
    server, endpoint = _kubeconfig_server(k, describe, log=log)
    if not server or not endpoint or server != endpoint:
        log(f"PVC release: refusing — the bench kubeconfig's server ({server}) is not {spec.name}'s endpoint "
            f"({endpoint}); nothing changed, the disk backstop runs after the delete")
        return []
    disks = pv_disks(pvs)
    mine = [d for d in disks if _ours(d, spec)]
    log(f"PVC release: {len(disks)} PD CSI volume(s), {len(mine)} provisioned here "
        f"({sum(d['gb'] for d in mine)} GB): " + ", ".join(f"{d['pv']}={d['disk']}" for d in mine))
    if not disks:
        return []
    for d in disks:
        want = "Delete" if _ours(d, spec) else "Retain"
        if d["reclaim"] != want and (want == "Delete" or d["reclaim"] == "Delete"):
            rc, _ = execute(k + ["patch", "pv", d["pv"], "--type=merge", "-p",
                                 json.dumps({"spec": {"persistentVolumeReclaimPolicy": want}})],
                            dry_run=False, log=log)
            if rc != 0 and want == "Retain":
                # a disk this cluster did not provision is still reclaimed by
                # Delete: deleting the PVCs now could delete it (#896 reviewer)
                msg = (f"PVC release REFUSED: {d['pv']} (a disk this cluster did not provision, reclaimed by "
                       f"Delete) could not be set to Retain (rc={rc}); no PVC deleted, so it cannot take that "
                       f"disk; the disk backstop runs after the delete")
                log(msg)
                sys.stderr.write(msg + "\n")
                return mine
    # #954: first nothing may re-create a claim (run 17: the StatefulSets re-created theirs, and
    # each new claim provisioned a disk the release never saw)
    if not block_new_claims(k, log=log, deadline=deadline, clock=clock, sleep=sleep):
        msg = (f"PVC release REFUSED: the API server of {spec.name} does not yet refuse new claims "
               f"({NO_NEW_CLAIMS}); deleting the PVCs now would let their StatefulSets re-create them, each "
               f"with a NEW disk. No PVC deleted; the disk backstop deletes the cluster's disks after the delete")
        log(msg)
        sys.stderr.write(msg + "\n")
        return mine
    log(f"PVC release: new claims refused ({NO_NEW_CLAIMS} in force); deleting the PVCs and their pods")
    execute(k + ["delete", "pvc", "--all", "--all-namespaces", "--wait=false"], dry_run=False, log=log)
    rc, out = execute(k + ["get", "pods", "--all-namespaces", "-o", "json"], dry_run=False, log=log)
    for p in ((_json(out) or {}).get("items") or []) if rc == 0 else []:
        if any((v or {}).get("persistentVolumeClaim") for v in (p.get("spec") or {}).get("volumes") or []):
            md = p.get("metadata") or {}
            execute(k + ["delete", "pod", "-n", md.get("namespace", "default"), md.get("name", ""),
                         "--wait=false"], dry_run=False, log=log)
    want = {d["pv"] for d in mine}
    last = None
    while want:
        rc, out = execute(k + ["get", "pv", "-o", "json"], dry_run=False, log=lambda _: None)
        last = _json(out) if rc == 0 else None
        left = {p.get("metadata", {}).get("name") for p in ((last or {}).get("items") or [])} & want \
            if isinstance(last, dict) else want
        if not left:
            # the PVs, not the disks: whether each disk is gone is verified after the cluster delete (#954)
            log(f"PVC release: the {len(want)} recorded PV(s) are gone; their disks are checked after the "
                f"cluster delete")
            break
        if clock() >= deadline:
            log(f"PVC release: {len(left)} PV(s) still there at the budget's end ({', '.join(sorted(left))}); "
                f"the disk backstop runs after the delete")
            break
        sleep(_POLL_S)
    # #954: with new claims refused, no PV may appear meanwhile; one that does (a claim created
    # before the policy took hold) is said loudly and recorded for the backstop
    new = [d for d in pv_disks(last) if _ours(d, spec) and d["pv"] not in want] if isinstance(last, dict) else []
    if new:
        msg = (f"PVC release: {len(new)} PV(s) provisioned DURING the release: "
               + ", ".join(f"{d['pv']}={d['disk']}" for d in new)
               + "; the disk backstop deletes their disks after the cluster delete")
        log(msg)
        sys.stderr.write(msg + "\n")
    return mine + new


def disks_list_command(spec: ClusterSpec, *, cluster_id: str | None, names: Iterable[str]) -> list[str]:
    """ONE list of every disk that can be this cluster's, in its zone: by the
    recorded names (exact: `name=(…)`) OR by the cluster's id in either of
    GKE's id labels. A list, not one describe per name: "none" is rc 0 and
    [], never a non-zero exit read as "gone" (#954: run 17's describes all
    exited 1, NotFound, and said nothing). cluster_disks then decides."""
    terms = [f"labels.{k}={cluster_id}" for k in GKE_DISK_CLUSTER_ID_KEYS] if cluster_id else []
    names = sorted(set(names))
    if names:
        terms.append(f"name=({' '.join(names)})")
    if not terms:
        raise RuntimeError(f"{spec.name}: neither its cluster id nor any of its disks' names is known, "
                           f"so its disks cannot be listed")
    return ["gcloud", "compute", "disks", "list", "--project", spec.project,
            "--filter", f"zone:({spec.zone}) AND ({' OR '.join(terms)})", "--format", "json"]


def disk_backstop(spec: ClusterSpec, *, cluster_id: str | None, recorded: list[dict],
                  log: Callable[[str], None], deadline: float, clock: Callable[[], float],
                  sleep: Callable[[float], None]) -> list[str]:
    """After the cluster is gone, until NONE of its disks is listed: list
    every disk that can be this cluster's (by its recorded PV disks' names
    and by its id label, disks_list_command), delete those attached to
    nothing (cluster_disks), and wait — on that condition, bounded by
    `deadline` — for the others to detach. Returns what it deleted. "No
    disk left" is said only from a list that returned none. Raises when the
    disks cannot be listed or deleted, when the cluster's id is unknown, or
    when a disk is still there at the deadline (a leak never reads as
    success, #954).

    Zonal disks only: the list is filtered by the cluster's zone, so a
    REGIONAL persistent disk (a StorageClass with replication-type
    regional-pd; it has no zone) is never listed. Every bench claim today is
    a zonal standard-rwo disk; a regional StorageClass would need its own
    region-filtered list."""
    if cluster_id is None:
        raise RuntimeError(f"{spec.name}'s cluster id is unknown (describe had none): its disks cannot be "
                           f"found by GKE's id label, so whether any is left is unknown")
    names = [d["disk"] for d in recorded if d["location"] == spec.zone and d["project"] == spec.project]
    argv = disks_list_command(spec, cluster_id=cluster_id, names=names)
    deleted: list[str] = []
    while True:
        rc, out = execute(argv, dry_run=False, log=log)
        found = _json(out) if rc == 0 else None
        if not isinstance(found, list):
            raise RuntimeError(f"listing {spec.name}'s disks failed (rc={rc}): whether any is left is unknown; "
                               f"run {' '.join(argv)}")
        mine = cluster_disks(found, name=spec.name, cluster_id=cluster_id, zone=spec.zone, recorded=names)
        if not mine:
            log(f"disk backstop: verified, no disk of {spec.name} left (listed by its {len(names)} recorded "
                f"disk name(s) and by its cluster id)"
                + (f"; deleted {len(deleted)}: {', '.join(deleted)}" if deleted else ""))
            return deleted
        free = [d for d in mine if not d.get("users")]
        late = clock() >= deadline
        # past the deadline each unattached disk is still tried once; a delete is verified by the next
        # list, never assumed (one that "succeeds" and leaves the disk ends at the deadline, loudly)
        todo = [d for d in free if not (late and d["name"] in deleted)]
        if todo:
            log(f"disk backstop: deleting {len(todo)} leftover disk(s) of {spec.name}: "
                + ", ".join(_disk_line(d) for d in todo))
            rc, _ = execute(["gcloud", "compute", "disks", "delete", *[d["name"] for d in todo], "--zone",
                             spec.zone, "--project", spec.project, "--quiet"], dry_run=False, log=log)
            if rc != 0:
                raise RuntimeError(f"deleting {', '.join(d['name'] for d in todo)} failed (rc={rc}); they are "
                                   f"still there: delete them by hand (gcloud compute disks delete ... --zone "
                                   f"{spec.zone})")
            deleted += [d["name"] for d in todo if d["name"] not in deleted]
            continue                    # re-list: the delete is verified, not assumed
        if late:
            raise RuntimeError(f"{len(mine)} disk(s) of {spec.name} still there when the budget ran out: "
                               + ", ".join(_disk_line(d) for d in mine) + f"; list them with {' '.join(argv)}")
        sleep(_POLL_S)


# ─── LoadBalancer Services: release before the delete, exact address backstop (#1026) ─
#
# Run 19 attempt 3 waited 45 min at the portal origin gate: the gateway's
# LoadBalancer Service never got an address, "Quota 'STATIC_ADDRESSES'
# exceeded. Limit: 8.0 in region europe-west4". All 8 were RESERVED, with no
# users, by LoadBalancer Services of bench clusters deleted before their
# Services. GKE's service controller (cloud-provider-gcp, the target-pool
# NetLB; gce_loadbalancer_external.go) reserves a regional static address for
# a LoadBalancer Service while it builds the load balancer, named like the
# forwarding rule: cloudprovider.DefaultLoadBalancerName = "a" + the Service
# UID without dashes, cut to 32 characters (k8s.io/cloud-provider cloud.go;
# run 19 attempt 2's SyncLoadBalancerFailed event names
# a7497f861f97649d0b468ac1a4bc6f2d for krateo-system/krateo-agent-gateway-
# platform; the region's live forwarding rules carry the same shape). A
# cluster deleted under the Service leaves it RESERVED for good.
#
# So, as GKE documents: every LoadBalancer Service is deleted while the
# cluster lives — nothing may create a new one meanwhile (the agentgateway
# controller re-creates its Gateway's Service) — and the teardown waits,
# bounded, until the Services are gone (their load-balancer-cleanup finalizer
# goes only once the controller released the GCE side) AND GCE lists neither
# a forwarding rule nor an address of theirs. The address names are recorded
# from the Services themselves first; once the cluster is gone, an address on
# that list with no users is deleted by its exact name. Never by description
# or pattern: another cluster's address is never named on this cluster's list.

STATIC_QUOTA_METRIC = "STATIC_ADDRESSES"
# a Service another controller balances names its GCE objects otherwise (RBS NetLB: k8s2-...)
_LB_RBS_ANNOTATION = "cloud.google.com/l4-rbs"
NO_NEW_LBS = "bench-teardown-no-new-loadbalancers"
NO_NEW_LBS_MANIFEST = f"""\
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: {NO_NEW_LBS}
spec:
  failurePolicy: Fail
  matchConstraints:
    resourceRules:
    - apiGroups: [""]
      apiVersions: ["v1"]
      operations: ["CREATE", "UPDATE"]
      resources: ["services"]
  validations:
  - expression: "!has(object.spec.type) || object.spec.type != 'LoadBalancer' || (request.operation == 'UPDATE' && has(oldObject.spec.type) && oldObject.spec.type == 'LoadBalancer')"
    message: "bench teardown (#1026): no new LoadBalancer Service while the cluster's load balancers are released"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: {NO_NEW_LBS}
spec:
  policyName: {NO_NEW_LBS}
  validationActions: [Deny]
"""
# an existing LoadBalancer Service stays updatable (its controller removes the cleanup
# finalizer by an UPDATE); a new one, or one turned into a LoadBalancer, is refused
NO_NEW_LBS_PROBE = """\
apiVersion: v1
kind: Service
metadata:
  name: bench-teardown-probe
  namespace: default
spec:
  type: LoadBalancer
  ports:
  - port: 80
"""


def lb_address_name(uid: str) -> str:
    """GKE's name for a LoadBalancer Service's forwarding rule and the static
    address it reserves: "a" + the Service UID without dashes, at most 32
    characters (cloudprovider.DefaultLoadBalancerName)."""
    return ("a" + uid).replace("-", "")[:32]


def lb_services(svc_list: dict) -> list[dict]:
    """Every LoadBalancer Service in a `kubectl get svc -A -o json`, with the
    address name GKE gives it (None when its name is not GKE's
    DefaultLoadBalancerName: another loadBalancerClass, or the RBS NetLB)."""
    out = []
    for s in svc_list.get("items") or []:
        sp, md = s.get("spec") or {}, s.get("metadata") or {}
        if sp.get("type") != "LoadBalancer":
            continue
        uid = str(md.get("uid") or "")
        other = sp.get("loadBalancerClass") or (md.get("annotations") or {}).get(_LB_RBS_ANNOTATION) == "enabled"
        out.append({"service": f"{md.get('namespace')}/{md.get('name')}", "uid": uid,
                    "address": lb_address_name(uid) if uid and not other else None})
    return sorted(out, key=lambda s: s["service"])


def _gce_list_command(kind: str, spec: ClusterSpec, names: Iterable[str]) -> list[str]:
    """ONE list of `kind` (forwarding-rules | addresses) in the cluster's
    region by the exact recorded names; the caller keeps exact matches only."""
    return ["gcloud", "compute", kind, "list", "--project", spec.project, "--regions", spec.region,
            "--filter", f"name=({' '.join(sorted(set(names)))})", "--format", "json"]


def _region_of_url(url) -> str:
    return str(url or "").rstrip("/").rsplit("/", 1)[-1]


def own_addresses(found: Iterable[dict], *, names: Iterable[str], region: str) -> list[dict]:
    """The listed addresses that ARE on this cluster's recorded list: exact
    name, this region. Nothing else (no description, no pattern)."""
    want = set(names)
    return sorted((a for a in found if a.get("name") in want and _region_of_url(a.get("region")) == region),
                  key=lambda a: a["name"])


# A gcloud call of the release or the address backstop is bounded per call too (gcloud has no
# --request-timeout): by what is left until its deadline, never less than this, so one hung
# call overruns its deadline by at most GCLOUD_CALL_MIN_S (#1037 review N1)
GCLOUD_CALL_MIN_S = 60.0
GCLOUD_TIMED_OUT = 124          # the rc a timed-out call reads as (timeout(1)'s)


def _gcloud_bounded(argv: list[str], *, deadline: float, clock: Callable[[], float],
                    log: Callable[[str], None]) -> tuple[int, str]:
    """execute() with timeout = max(GCLOUD_CALL_MIN_S, deadline - now); a
    call that times out answers GCLOUD_TIMED_OUT (a failed call, never an
    empty answer)."""
    limit = max(GCLOUD_CALL_MIN_S, deadline - clock())
    try:
        return execute(argv, dry_run=False, log=log, timeout=limit)
    except subprocess.TimeoutExpired:
        log(f"  timed out after {limit:g} s: {' '.join(argv[:4])}")
        return GCLOUD_TIMED_OUT, ""


def _gce_lb_left(spec: ClusterSpec, names: list[str], *, log: Callable[[str], None], deadline: float,
                 clock: Callable[[], float]) -> list[str] | None:
    """The forwarding rules and addresses GCE still lists under `names`, or
    None when a list did not answer (unknown is never "released")."""
    left = []
    for kind in ("forwarding-rules", "addresses"):
        rc, out = _gcloud_bounded(_gce_list_command(kind, spec, names), deadline=deadline, clock=clock,
                                  log=lambda _: None)
        found = _json(out) if rc == 0 else None
        if not isinstance(found, list):
            log(f"LB release: listing {kind} by name failed (rc={rc})")
            return None
        left += [f"{kind[:-1]} {a['name']}" for a in own_addresses(found, names=names, region=spec.region)]
    return left


def release_lb_services(spec: ClusterSpec, describe: dict, *, log: Callable[[str], None],
                        deadline: float, clock: Callable[[], float],
                        sleep: Callable[[float], None]) -> dict:
    """Before the cluster goes: refuse every new LoadBalancer Service
    (NO_NEW_LBS, verified by a denied dry-run), record every LoadBalancer
    Service with its address name, delete them, and wait — bounded by
    `deadline` — until they are gone and GCE lists none of their forwarding
    rules or addresses. Nothing is read or changed unless the bench
    kubeconfig's server IS this cluster's endpoint.

    Returns {"services": [...] | None (unknown: the address backstop cannot
    run), "state": what happened}. Best effort, like the PVC release: what is
    left is the address backstop's, after the delete."""
    k = _kubectl(spec)
    if not describe.get("endpoint"):
        # run 25: clusters stopped while GKE was still creating them, before any kubeconfig was written,
        # read as "an address may be left RESERVED". A cluster GKE gives no endpoint has no API server
        # anyone could have reached: no Service, so no LoadBalancer address, of it can exist. Known,
        # not unread: the address backstop has nothing of it to look for.
        why = (f"GKE gives {spec.name} no API endpoint (its describe has none): no client ever reached its "
               f"API server, so it has no LoadBalancer Service")
        log(f"LB release: none: {why}")
        return {"services": [], "state": f"none: {why}"}
    server, endpoint = _kubeconfig_server(k, describe, log=log)
    if not server or not endpoint or server != endpoint:
        why = (f"the bench kubeconfig's server ({server}) is not {spec.name}'s endpoint ({endpoint}): "
               f"its LoadBalancer Services were not read")
        log(f"LB release: refusing — {why}")
        return {"services": None, "state": f"not read: {why}"}
    # first nothing may create one (a controller re-creating a deleted Service makes a new
    # address under a new name), then the record: it holds every Service there can be
    guard = _block_new(k, manifest=NO_NEW_LBS_MANIFEST, probe=NO_NEW_LBS_PROBE, policy=NO_NEW_LBS,
                       log=log, deadline=deadline, clock=clock, sleep=sleep)
    rc, out = execute(k + ["get", "svc", "--all-namespaces", "-o", "json"], dry_run=False, log=log)
    lst = _json(out) if rc == 0 else None
    if not isinstance(lst, dict):
        why = f"could not list {spec.name}'s Services (rc={rc})"
        log(f"LB release: {why}")
        return {"services": None, "state": f"not read: {why}"}
    svcs = lb_services(lst)
    log(f"LB release: {len(svcs)} LoadBalancer Service(s): "
        + (", ".join(f"{s['service']}={s['address'] or '<not a GKE DefaultLoadBalancerName>'}" for s in svcs)
           or "none"))
    if not svcs:
        return {"services": [], "state": "none"}
    if not guard:
        msg = (f"LB release REFUSED: the API server of {spec.name} does not yet refuse new LoadBalancer "
               f"Services ({NO_NEW_LBS}); deleting them now would let their controllers re-create them, each "
               f"with a NEW address. None deleted; the address backstop runs after the delete")
        log(msg)
        sys.stderr.write(msg + "\n")
        return {"services": svcs, "state": "refused: new LoadBalancer Services not refused"}
    for s in svcs:
        ns, name = s["service"].split("/", 1)
        execute(k + ["delete", "svc", "-n", ns, name, "--wait=false"], dry_run=False, log=log)
    uids = {s["uid"] for s in svcs}
    names = [s["address"] for s in svcs if s["address"]]
    while True:
        rc, out = execute(k + ["get", "svc", "--all-namespaces", "-o", "json"], dry_run=False,
                          log=lambda _: None)
        cur = _json(out) if rc == 0 else None
        left = sorted(f"{(x.get('metadata') or {}).get('namespace')}/{(x.get('metadata') or {}).get('name')}"
                      for x in (cur.get("items") or []) if (x.get("metadata") or {}).get("uid") in uids) \
            if isinstance(cur, dict) else ["<unlisted>"]
        gce = (_gce_lb_left(spec, names, log=log, deadline=deadline, clock=clock) if names else []) \
            if not left else None
        if gce == []:
            log(f"LB release: the {len(svcs)} LoadBalancer Service(s) are gone and GCE lists none of their "
                f"forwarding rules or addresses")
            return {"services": svcs, "state": "released"}
        if clock() >= deadline:
            what = ", ".join(left) if left else ("GCE " + ", ".join(gce) if gce else "GCE unlisted")
            log(f"LB release: still there at the budget's end ({what}); the address backstop runs after the delete")
            return {"services": svcs, "state": f"not released: {what}"}
        sleep(_POLL_S)


def address_backstop(spec: ClusterSpec, *, services: list[dict] | None, log: Callable[[str], None],
                     deadline: float = 0.0, clock: Callable[[], float] = time.monotonic
                     ) -> tuple[list[dict], list[str]]:
    """After the cluster is gone: list the region's addresses by the names
    recorded from this cluster's LoadBalancer Services, delete those with no
    users by exact name, and list again. Returns (leaked, problems): every
    recorded address that was still there, each with `deleted`; problems is
    empty only when none is left (a leak never reads as success). An address
    with users is never deleted. Each gcloud call is bounded (_gcloud_bounded:
    what is left until `deadline`, at least GCLOUD_CALL_MIN_S)."""
    if services is None:
        return [], [f"{spec.name}'s LoadBalancer Services were never read, so their address names are unknown: "
                    f"whether one is left RESERVED is unknown (list the region's addresses with no users)"]
    problems = [f"{s['service']}: its address is not named by GKE's DefaultLoadBalancerName, so it was not "
                f"swept" for s in services if not s["address"]]
    by_name = {s["address"]: s["service"] for s in services if s["address"]}
    if not by_name:
        log(f"address backstop: no recorded LoadBalancer address of {spec.name} to look for")
        return [], problems
    argv = _gce_list_command("addresses", spec, by_name)
    rc, out = _gcloud_bounded(argv, deadline=deadline, clock=clock, log=log)
    found = _json(out) if rc == 0 else None
    if not isinstance(found, list):
        return [], problems + [f"listing {spec.name}'s addresses failed (rc={rc}): whether any is left is "
                               f"unknown; run {' '.join(argv)}"]
    mine = own_addresses(found, names=by_name, region=spec.region)
    leaked = [{"name": a["name"], "service": by_name[a["name"]], "status": a.get("status"),
               "users": list(a.get("users") or []), "deleted": False} for a in mine]
    free = [x["name"] for x in leaked if not x["users"]]
    if free:
        log(f"address backstop: deleting {len(free)} leftover address(es) of {spec.name}, by name: "
            + ", ".join(f"{n} ({by_name[n]})" for n in free))
        drc, _ = _gcloud_bounded(["gcloud", "compute", "addresses", "delete", *free, "--region", spec.region,
                                  "--project", spec.project, "--quiet"], deadline=deadline, clock=clock, log=log)
        rc, out = _gcloud_bounded(argv, deadline=deadline, clock=clock, log=log)   # verified, never assumed
        again = _json(out) if rc == 0 else None
        still = ({a["name"] for a in own_addresses(again, names=by_name, region=spec.region)}
                 if isinstance(again, list) else None)
        for x in leaked:
            x["deleted"] = still is not None and x["name"] in free and x["name"] not in still
        if still is None:
            problems.append(f"the list after deleting {', '.join(free)} failed (rc={rc}): whether they are gone "
                            f"is unknown; run {' '.join(argv)}")
        elif still & set(free):
            problems.append(f"deleting {', '.join(sorted(still & set(free)))} (rc={drc}) left them there: "
                            f"delete them by hand (gcloud compute addresses delete ... --region {spec.region})")
    for x in leaked:
        if x["users"]:
            problems.append(f"{x['name']} ({x['service']}) is still used by {', '.join(x['users'])}: not deleted")
    if not leaked:
        log(f"address backstop: verified, none of the {len(by_name)} recorded address(es) of {spec.name} is left")
    return leaked, problems


ADDRESS_REFUSAL_HINT = ("Free STATIC_ADDRESSES first (leaked addresses are RESERVED with no users: gcloud compute "
                        "addresses list --filter='status=RESERVED'; delete only those whose Service is gone)")


# ─── Every quota the run consumes (#1171, #1173) ────────────────────────────
#
# Run 21 attempt 2 failed 30 min in: cluster A's gateway LoadBalancer stayed
# pending, "Quota 'IN_USE_ADDRESSES' exceeded" (limit 16 in europe-west4),
# while the pre-check had read STATIC_ADDRESSES only. Every node of a bench
# cluster holds an external IP (create_commands makes public nodes) and every
# LoadBalancer Service holds one more (its forwarding rule's).
#
# So the run's footprint, what it makes, is derived from the spec gke-up
# creates (its node pools, their machine types, boot disks and node
# locations, its GKE version) and from the LoadBalancer Services its install
# creates (bench/lb_need.py), and RUN_QUOTAS says which quota each part counts
# against. gke-up refuses a run whose footprint does not fit, before anything
# is created, naming the quota and both numbers; run606_pair.sh does the same
# for both runs' footprints together (each dry pass writes its own,
# $OUT/footprint.json). tests/test_1171_run_quotas.py checks the table
# against the argv create_commands builds, so a newly consumed resource
# cannot be left out.
#
# IN_USE_ADDRESSES: what is USED is counted from the resources that hold an
# address, not taken from the usage `regions describe` reports (#1173). GCE's
# words (docs.cloud.google.com/compute/resource-usage, "External IP
# addresses", read 2026-11-05): in-use IP addresses are "the number of static
# and ephemeral regional external IP addresses that you can use in your
# project simultaneously"; "Regional IP quota is for assigning IPv4 or IPv6
# addresses to VMs in that region"; "If the same IP address is assigned to
# more than one forwarding rule, Google Cloud counts and adds each usage of the
# address towards the IN_USE_ADDRESSES quota". The reported usage leaves the
# forwarding rules' out: three readings of europe-west4 (2026-10-25: 13 used
# beside 13 instances and 13 external forwarding rules; 2026-11-04 22:20Z: 13
# used beside 13 node IPs and 9; 2026-11-05 01:0xZ: 0 used beside 5 leaked
# forwarding rules and no nodes), while GCE refused run 21's forwarding rule on
# this quota. That was the PROJECT-WIDE meter (#1641, 2026-11-30: a regional LB forwarding rule is in the project's
# IN_USE_ADDRESSES and NOT in the region's: europe-west3's regional meter read 9 = its 9 VMs with an external IP,
# beside 6 regional LB forwarding rules). So the REGIONAL listed count is the set the regional meter counts: every VM
# external IP + every regional external address held by neither a VM nor a forwarding rule (reserved and unattached,
# or held by another resource such as a NAT router: the docs say static regional addresses count and do not say
# whether an unattached reservation does; no reading settles it, so it does). Forwarding rules are listed
# project-wide only (address_holders, attribution). Both numbers go in every line, the listed one and the one GCE
# reports, and used is the larger: each counts addresses GCE enforces, neither is known to be complete.


@dataclasses.dataclass
class Footprint:
    """What a run makes (a pair: the sum of both runs')."""
    clusters: int = 0
    nodes: int = 0
    node_external_ips: int = 0                   # public nodes: one ephemeral external IP each
    vcpus: dict[str, int] = dataclasses.field(default_factory=dict)          # machine family -> vCPUs
    # machine family -> the vCPUs of `vcpus` that are Spot VMs (owner, 2026-12-19): _cpus_need says which quota
    spot_vcpus: dict[str, int] = dataclasses.field(default_factory=dict)
    boot_disk_gb: dict[str, int] = dataclasses.field(default_factory=dict)   # disk type -> GB
    node_groups: int = 0                         # node pools x node locations: one MIG, group, template each
    lb_services: int = 0                         # bench/lb_need.py: a forwarding rule + its IP each
    lb_backend_services: int = 0                 # GKE >= 1.37: a regional backend service per LB Service
    lb_negs: int = 0                             # GKE >= 1.37: a GCE_VM_IP NEG per LB Service per zone
    pvc_gb: int = 0                              # the install's PVC disks (BENCH_PVC_FOOTPRINT_GB a cluster)

    def __add__(self, other: "Footprint") -> "Footprint":
        out = {}
        for f in dataclasses.fields(self):
            a, b = getattr(self, f.name), getattr(other, f.name)
            out[f.name] = ({k: a.get(k, 0) + b.get(k, 0) for k in sorted({*a, *b})} if isinstance(a, dict)
                           else a + b)
        return Footprint(**out)

    def to_json(self) -> dict:
        """The fields, and the IN_USE_ADDRESSES need at both scopes it is checked at (derived: from_json verifies it)."""
        return {"kind": "run_footprint", **dataclasses.asdict(self), "in_use_addresses_need": self.in_use_need()}

    def in_use_need(self) -> dict:
        return {"region": _in_use_need(self)[0][1], "project": _in_use_project_need(self)[0][1]}

    @classmethod
    def from_json(cls, d) -> "Footprint":
        if not isinstance(d, dict) or d.get("kind") != "run_footprint":
            raise ValueError("not a run footprint")
        names = {f.name for f in dataclasses.fields(cls)}
        if set(d) - {"kind", "in_use_addresses_need"} != names:
            raise ValueError(f"a run footprint has exactly the fields {sorted(names)}")
        fp = cls(**{k: d[k] for k in names})
        if "in_use_addresses_need" in d and d["in_use_addresses_need"] != fp.in_use_need():
            raise ValueError("in_use_addresses_need is not what the fields give")
        for f in dataclasses.fields(cls):
            v = getattr(fp, f.name)
            vals = list(v.values()) if isinstance(v, dict) else [v]
            if not all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in vals):
                raise ValueError(f"{f.name}: not a count")
        return fp


# GCE's machine type names: <family>-<class>-<vCPUs>[-<memory MB>, custom types]
_MACHINE = re.compile(r"([a-z][a-z0-9]*)-(?:standard|highmem|highcpu|custom)-(\d+)(?:-\d+)?")
# the regional quota each boot disk type counts against (SSD_TOTAL_GB: pd-ssd and pd-balanced)
DISK_QUOTA = {"pd-standard": "DISKS_TOTAL_GB", "pd-balanced": SSD_QUOTA_METRIC, "pd-ssd": SSD_QUOTA_METRIC}
# GKE's load balancer for a plain LoadBalancer Service (no loadBalancerClass, no l4-rbs
# annotation; docs.cloud.google.com/kubernetes-engine/docs/concepts/service-load-balancer,
# read 2026-11-05): before 1.37 a target pool-based regional external passthrough NLB
# (target pools are a project-wide quota); from 1.37 "a backend service-based regional
# external passthrough Network Load Balancer with GCE_VM_IP NEG backends", and "GKE creates
# a unique GCE_VM_IP NEG in each zone for each LoadBalancer Service". Either way one
# forwarding rule per single-stack Service.
BACKEND_SERVICE_LB_SINCE = (1, 37)


def gke_minor(version: str) -> tuple[int, int]:
    """(major, minor) of a GKE version: 1.36, 1.37.2-gke.1000 -> (1, 36), (1, 37)."""
    m = re.match(r"(\d+)\.(\d+)(?:\.|-|$)", version or "")
    if not m:
        raise ValueError(f"cluster version {version!r}: its GKE minor cannot be read, so neither can the kind "
                         f"of load balancer its LoadBalancer Services get")
    return int(m.group(1)), int(m.group(2))


def machine_vcpus(machine_type: str) -> tuple[str, int]:
    """(machine family, vCPUs) of a machine type: n2-standard-16 -> (n2, 16)."""
    m = _MACHINE.fullmatch(machine_type or "")
    if not m:
        raise ValueError(f"machine type {machine_type!r}: its vCPUs cannot be read from its name")
    return m.group(1), int(m.group(2))


def footprint(spec: ClusterSpec, *, lb_services: int, pvc_gb: int = BENCH_PVC_FOOTPRINT_GB) -> Footprint:
    """The run's footprint: the cluster create_commands(spec) makes, and the
    install's LoadBalancer Services and PVC disks. ValueError when a part of
    it cannot be read (a machine type, disk type or GKE version RUN_QUOTAS
    does not know)."""
    fp = Footprint(clusters=1, lb_services=int(lb_services), pvc_gb=int(pvc_gb))
    locs = node_locations(spec)
    if gke_minor(spec.cluster_version) >= BACKEND_SERVICE_LB_SINCE:
        fp.lb_backend_services = fp.lb_services
        fp.lb_negs = fp.lb_services * len(locs)
    for pool in (spec.platform_pool, *spec.extra_pools):
        if pool.disk_type not in DISK_QUOTA:
            raise ValueError(f"node pool {pool.name}: disk type {pool.disk_type!r} counts against no quota "
                             f"RUN_QUOTAS knows")
        family, vcpus = machine_vcpus(pool.machine_type)
        n = pool.count * len(locs)
        fp.nodes += n
        fp.node_external_ips += n
        fp.vcpus[family] = fp.vcpus.get(family, 0) + n * vcpus
        if pool.spot:
            fp.spot_vcpus[family] = fp.spot_vcpus.get(family, 0) + n * vcpus
        fp.boot_disk_gb[pool.disk_type] = fp.boot_disk_gb.get(pool.disk_type, 0) + n * pool.disk_gb
        fp.node_groups += len(locs)
    return fp


def _boot_gb(fp: Footprint, metric: str) -> int:
    return sum(gb for t, gb in fp.boot_disk_gb.items() if DISK_QUOTA[t] == metric)


def _ssd_need(fp: Footprint) -> list[tuple[str, int, str]]:
    boot = _boot_gb(fp, SSD_QUOTA_METRIC)
    parts = [f"{fp.pvc_gb} GB of PVC disk ({fp.clusters} bench cluster(s))"] + (
        [f"{boot} GB of node boot disk"] if boot else [])
    n = fp.pvc_gb + boot
    return [(SSD_QUOTA_METRIC, n, f"the run needs {n} GB: " + " + ".join(parts))]


def _disks_need(fp: Footprint) -> list[tuple[str, int, str]]:
    n = _boot_gb(fp, "DISKS_TOTAL_GB")
    return [("DISKS_TOTAL_GB", n, f"the run needs {n} GB of node boot disk ({fp.nodes} nodes)")]


# Spot VMs' vCPUs (owner, 2026-12-19: every bench node pool is Spot). GCE's words, read 2026-12-19:
#   docs.cloud.google.com/compute/docs/instances/spot, "Quotas": "If you use Spot VMs with these resources and have
#   not requested preemptible quota, Spot VMs consume your standard quota for these resources." "After Compute Engine
#   grants you preemptible quota in a region, all Spot VMs (and any preemptible VMs) in that region count against
#   that quota." "In regions where you don't have preemptible quota, you can use standard quota to launch Spot VMs."
#   "Once you request preemptible quota in a region, you are limited to using that quota for Spot VMs in that region"
#   (it can't consume standard quota in its place);
#   docs.cloud.google.com/compute/resource-usage, "Preemptible quotas": "You can request preemptible quotas for
#   Preemptible CPUs, Preemptible GPUs, and Preemptible Local SSDs (GB)", which "apply to the CPUs, GPUs, and Local
#   SSDs of ... Spot VMs"; PREEMPTIBLE_CPUS is one "shared pool", not a quota per machine family.
# So a Spot node's vCPUs count in PREEMPTIBLE_CPUS when the region GRANTS it, and in its family's own quota
# (N2_CPUS) when it does not, never in both. Granted = `regions describe` lists PREEMPTIBLE_CPUS with a limit above
# 0: the bench region's reading (2026-10-25, tests/fixtures/region_europe_west4_quotas_20261025.json) lists it at
# limit 0, usage 0, beside COMMITTED_CPUS at 0, i.e. never granted. A Spot boot disk is a persistent disk, not a
# Local SSD: it stays in DISKS_TOTAL_GB / SSD_TOTAL_GB (the preemptible quotas cover CPUs, GPUs and Local SSDs only).
PREEMPTIBLE_CPUS = "PREEMPTIBLE_CPUS"


def preemptible_cpus_granted(quotas: dict | None) -> bool:
    """Does the region's quota listing (regions describe) grant PREEMPTIBLE_CPUS: listed, limit > 0."""
    q = next((x for x in (quotas or {}).get("quotas") or [] if x.get("metric") == PREEMPTIBLE_CPUS), None)
    return q is not None and float(q.get("limit") or 0) > 0


def _cpus_need(fp: Footprint, quotas: dict | None = None) -> list[tuple[str, int, str]]:
    """The vCPUs per quota: each family's in <FAMILY>_CPUS, except its Spot nodes' when the region `quotas` grant
    PREEMPTIBLE_CPUS (module comment above): those count there, all families together. `quotas` None (the
    footprint alone, gke-footprint's lines): as a region that does not grant it."""
    granted = preemptible_cpus_granted(quotas)
    out = []
    for fam, v in sorted(fp.vcpus.items()):
        spot = fp.spot_vcpus.get(fam, 0)
        if granted:
            std = v - spot
            out.append((f"{fam.upper()}_CPUS", std, f"the run needs {std} vCPUs ({fam} standard nodes; its {spot} "
                                                    f"Spot vCPUs count in {PREEMPTIBLE_CPUS}, which the region grants)"))
        else:
            out.append((f"{fam.upper()}_CPUS", v, f"the run needs {v} vCPUs ({fam} nodes"
                                                  + (f", {spot} of them Spot: the region grants no {PREEMPTIBLE_CPUS}, "
                                                     f"so Spot VMs count in the standard quota)" if spot else ")")))
    if granted:
        n = sum(fp.spot_vcpus.values())
        fams = ", ".join(f"{v} {f}" for f, v in sorted(fp.spot_vcpus.items()) if v) or "none"
        out.append((PREEMPTIBLE_CPUS, n, f"the run needs {n} vCPUs of Spot nodes ({fams})"))
    return out


def _all_regions_cpus_need(fp: Footprint) -> list[tuple[str, int, str]]:
    n = sum(fp.vcpus.values())
    return [("CPUS_ALL_REGIONS", n, f"the run needs {n} vCPUs (every node, any family)")]


# IN_USE_ADDRESSES counts differently at its two scopes, so the run's need is stated per scope (#1641 made the
# check read GCE's usage at each scope; this makes the NEED per scope too). Read 2026-11-30, GCE's own numbers for
# operations-dev-krateo-io:
#   - `gcloud compute project-info describe`: IN_USE_ADDRESSES usage 6 of 14;
#   - what is there: 11 GKE node VMs and 1 VM (osh-harness) with EXTERNAL EPHEMERAL IPs; 3 external forwarding rules
#     (1 global ingress, 2 regional LBs); 1 Cloud NAT auto IP; 3 RESERVED regional static addresses.
#     6 = 3 forwarding rules + 3 reserved: the 12 ephemeral VM IPs are NOT in the project-wide meter;
#   - run 33 (2026-11-29): creating a regional LoadBalancer forwarding rule failed with "QUOTA_EXCEEDED - Quota
#     'IN_USE_ADDRESSES' exceeded. Limit: 14.0 globally" while 13 leaked LB forwarding rules existed, and the node
#     IPs in europe-west4 counted in the REGIONAL quota ("1 of 24 used", GCE reports 1);
#   - the same day, later (project-info and the regional meters re-read): the global rule and the reserved
#     addresses were gone; project-wide 6 = the 6 regional LB forwarding rules, and europe-west3's REGIONAL meter
#     read 9 = exactly the 9 VMs there with an external IP, the 6 regional LB forwarding rules NOT in it.
# So: project-wide = external forwarding rules + static (reserved or assigned) addresses; regional = the VMs'
# external IPs in that region (node ephemeral IPs, an orchestrator VM's): a LoadBalancer's forwarding rule is
# project-wide only. What decides a fit is still GCE's REPORTED usage at that scope, never this reading; only the
# need differs. Before this, the pre-check applied an arm's regional need (5 nodes + 1 LoadBalancer = 6)
# project-wide, so two arms needed 14 and were refused in a project at 6 of 14, which GCE would let through (they
# need 2 there). Issue #1641: https://github.com/krateo-platformops/snowplow/issues/1641
# An orchestrator VM's own ephemeral IP: bench.gcevm.quota_check needs 1 regionally and 0 project-wide. When a run
# starts on that VM (it exists), its IP is already in the region's usage, so the run's own regional need is its nodes'.
BENCH_RESERVED_STATIC_ADDRESSES = 0      # the bench reserves no static address: its LB IPs are held by the rule


def _in_use_need(fp: Footprint) -> list[tuple[str, int, str]]:
    """REGIONAL: the external IPs the run's VMs hold in the region: a node's ephemeral IP. A LoadBalancer's
    forwarding rule is not in this meter (comment above)."""
    n = fp.node_external_ips
    return [("IN_USE_ADDRESSES", n, f"the run needs {n} (regional: VM external IPs): {n} node external IP(s); a "
                                    f"LoadBalancer's forwarding rule is not in the regional meter")]


def _in_use_project_need(fp: Footprint) -> list[tuple[str, int, str]]:
    """PROJECT-WIDE: external forwarding rules (one per LoadBalancer Service) and static addresses; a node's
    ephemeral IP is not counted there (comment above)."""
    n = fp.lb_services + BENCH_RESERVED_STATIC_ADDRESSES
    return [("IN_USE_ADDRESSES", n, f"the run needs {n} (project-wide: forwarding rules + static addresses; node "
                                    f"ephemeral IPs are not counted): {fp.lb_services} LoadBalancer forwarding "
                                    f"rule(s) + {BENCH_RESERVED_STATIC_ADDRESSES} static address(es) the bench "
                                    f"reserves")]


def _per_node_group(metric: str, what: str) -> Callable[[Footprint], list[tuple[str, int, str]]]:
    return lambda fp: [(metric, fp.node_groups,
                        f"the run needs {fp.node_groups}: one {what} per node pool per node location")]


EXTERNAL_LB_SCHEMES = ("EXTERNAL", "EXTERNAL_MANAGED")


def _in_region(url, region: str) -> bool:
    """A zone or region URL (or name) is in `region`."""
    return region_of(_region_of_url(url)) == region


def in_use_addresses(listed: dict[str, list[dict]], region: str) -> tuple[int, str]:
    """The region's external IP addresses in use as the REGIONAL meter counts them (module comment above: VM
    external IPs and addresses held by neither; never a forwarding rule), counted from what holds them:
    (count, what they are)."""
    vm = 0
    for i in listed["instances"]:
        if not _in_region(i.get("zone"), region):
            continue
        for nic in i.get("networkInterfaces") or []:
            vm += sum(1 for ac in nic.get("accessConfigs") or [] if ac.get("natIP"))
            vm += sum(1 for ac in nic.get("ipv6AccessConfigs") or [] if ac.get("externalIpv6"))
    held = sum(1 for a in listed["addresses"]
               if _in_region(a.get("region"), region) and (a.get("addressType") or "EXTERNAL") == "EXTERNAL"
               and not any("/instances/" in u or "/forwardingRules/" in u for u in a.get("users") or []))
    return vm + held, f"{vm} VM external IP(s) + {held} address(es) held by neither"


def address_holders(listed: dict[str, list[dict]]) -> dict[str, set[str]]:
    """The project's external IP addresses by what holds them: {scope: {ip}}, the scope a region or "global". UNIQUE
    addresses: two forwarding rules on one IP, or a rule on a reserved address, are one address. For ATTRIBUTION
    only (what holds the project-wide IN_USE_ADDRESSES); GCE's own usage, never this count, decides a fit."""
    out: dict[str, set[str]] = {}

    def add(scope_url, ip) -> None:
        if ip:
            out.setdefault(region_of(_region_of_url(scope_url)) if scope_url else "global", set()).add(ip)

    for i in listed.get("instances") or []:
        for nic in i.get("networkInterfaces") or []:
            for ac in nic.get("accessConfigs") or []:
                add(i.get("zone"), ac.get("natIP"))
            for ac in nic.get("ipv6AccessConfigs") or []:
                add(i.get("zone"), ac.get("externalIpv6"))
    for r in listed.get("forwarding-rules") or []:           # a global rule has no region
        if r.get("loadBalancingScheme") in EXTERNAL_LB_SCHEMES:
            add(r.get("region"), r.get("IPAddress"))
    for a in listed.get("addresses") or []:
        if (a.get("addressType") or "EXTERNAL") == "EXTERNAL":
            add(a.get("region"), a.get("address"))
    return out


def held_by_scope(listed: dict[str, list[dict]], reported: float) -> str:
    """What holds the project-wide use, scope by scope, beside what GCE reports: both are printed, and when they
    differ it is said, and that GCE's number is the one the fit uses."""
    holders = address_holders(listed)
    total = len(set().union(*holders.values())) if holders else 0
    parts = ", ".join(f"{k}: {len(v)}" for k, v in sorted(holders.items())) or "nothing listed"
    text = f"{parts} = {total} unique external IP(s) listed; GCE reports {reported:g}"
    if total != reported:
        text += (f"; they differ (attribution only, the fit uses GCE's {reported:g}: the listing counts addresses "
                 f"GCE may not charge to this quota, or misses some it does)")
    return text


# #1361: the FIREWALLS quota is the PROJECT's (project-info describe; 100 in operations-dev-krateo-io), and every
# cluster takes rules of it that GKE makes. Read live in that project on 2026-11-12 (gcloud compute firewall-rules
# list, tests/fixtures/firewalls_bench_20261112.json: the rules targeting each of the nine bench clusters' nodes, GKE
# 1.36, and the three orchestrators'), every bench cluster held exactly these, by name:
#   - gke-<cluster>-<hash>-all (its pod range) and gke-<cluster>-<hash>-vms (its nodes' range): every cluster;
#   - k8s-<cluster-id>-node-http-hc (the load balancers' health checks to the nodes): one per cluster that has a
#     LoadBalancer Service;
#   - k8s-fw-<lb-id> (ALLOW to the Service's IP) and k8s-fw-<lb-id>-deny (DENY the rest to that IP): two per
#     LoadBalancer Service.
# Those are target pool-based external load balancers (GKE < 1.37, BACKEND_SERVICE_LB_SINCE), every Service with the
# default externalTrafficPolicy. NOT COUNTED, none of them made by a bench install so far and none read here:
#   - a Service with externalTrafficPolicy: Local gets its own health-check rule (k8s-<id>-http-hc), one more each;
#   - an internal load balancer (networking.gke.io/load-balancer-type: Internal) gets k8s2-* rules of its own;
#   - other k8s2-* rules (GKE's L4 controller: a backend service-based LB's rules and its shared health-check rule);
#   - a GKE 1.37 cluster's backend service-based external LBs, counted as the target pool-based ones until read.
# The LoadBalancer Services are the install's own (Footprint.lb_services, bench/lb_need.py from the pulled chart and
# the run's values). In a footprint of several clusters, those with a LoadBalancer Service are at most
# min(clusters, lb_services): that bound is counted. A testvm / vm606 VM takes its two SSH rules (gcevm.ssh_rules,
# counted by its own preflight: an orchestrator exists, and is in the usage, before its run's pre-check reads it).
GKE_FIREWALLS = (("gke-<cluster>-<hash>-all", "cluster"), ("gke-<cluster>-<hash>-vms", "cluster"),
                 ("k8s-<cluster-id>-node-http-hc", "cluster with a LoadBalancer Service"),
                 ("k8s-fw-<lb-id>", "LoadBalancer Service"), ("k8s-fw-<lb-id>-deny", "LoadBalancer Service"))


def _firewalls_need(fp: Footprint) -> list[tuple[str, int, str]]:
    per = {k: sum(1 for _, w in GKE_FIREWALLS if w == k) for k in {w for _, w in GKE_FIREWALLS}}
    lb_clusters = min(fp.clusters, fp.lb_services)
    n = (per["cluster"] * fp.clusters + per["cluster with a LoadBalancer Service"] * lb_clusters
         + per["LoadBalancer Service"] * fp.lb_services)
    return [("FIREWALLS", n, f"the run needs {n}: {per['cluster']} GKE rules x {fp.clusters} cluster(s) + "
                             f"{per['cluster with a LoadBalancer Service']} health-check rule x {lb_clusters} cluster(s) "
                             f"with a LoadBalancer Service + {per['LoadBalancer Service']} (allow, deny) x "
                             f"{fp.lb_services} LoadBalancer Service(s)")]


FIREWALLS_HINT = ("Every firewall rule of the project counts, any cluster's or VM's (gcloud compute firewall-rules "
                  "list); a k8s-fw-* / k8s-*-node-http-hc rule whose cluster is gone is a leftover of that cluster's "
                  "load balancers, its owner's to delete")


@dataclasses.dataclass(frozen=True)
class RunQuota:
    """A quota the run consumes. `needs(footprint)` -> [(metric, need, what
    of the run counts against it)]; the CPU row has one metric per machine
    family the run's nodes are of. `used(listed, region)`, when a row has it,
    counts what is used from the resources `reads` lists, beside the usage GCE
    reports."""
    quota: str
    source: str        # "region": regions describe; "project": project-info describe; "cloudquotas": #985
    unit: str
    needs: Callable[[Footprint], list[tuple[str, int, str]]]
    hint: str = ""
    reads: tuple[str, ...] = ()
    used: Callable[[dict[str, list[dict]], str], tuple[int, str]] | None = None
    # the need at the PROJECT's scope when it differs from `needs` (the regional one): IN_USE_ADDRESSES
    project_needs: Callable[[Footprint], list[tuple[str, int, str]]] | None = None
    # what holds the project-wide use, scope by scope, for a refusal at project scope to name (None: no breakdown)
    held_by: Callable[[dict[str, list[dict]], float], str] | None = None
    # the docs give the quota to some projects only: a project that does not list it has no such limit
    some_projects_only: bool = False
    # `needs` takes the source's quota listing too (needs(fp, quotas)): which quota a need counts in depends on
    # what the region grants (the CPU row: Spot vCPUs and PREEMPTIBLE_CPUS)
    reads_quotas: bool = False


def row_needs(row: RunQuota, fp: Footprint, quotas: dict | None = None) -> list[tuple[str, int, str]]:
    """A row's [(metric, need, what)] for `fp`, against the source's quota listing `quotas` when the row reads one
    (None: the footprint alone)."""
    return row.needs(fp, quotas) if row.reads_quotas else row.needs(fp)


RUN_QUOTAS: tuple[RunQuota, ...] = (
    RunQuota(CLUSTER_QUOTA_ID, "cloudquotas", "",
             lambda fp: [(CLUSTER_QUOTA_ID, fp.clusters, f"the run needs {fp.clusters}")]),
    RunQuota(SSD_QUOTA_METRIC, "region", " GB", _ssd_need,
             hint="Free SSD_TOTAL_GB first (leaked PVC disks: gcloud compute disks list "
                  "--filter='labels.created-by=bench-gke')"),
    RunQuota("DISKS_TOTAL_GB", "region", " GB", _disks_need),
    # a family with its own regional quota counts there, not in CPUS (2026-10-25: CPUS 24
    # used while N2_CPUS 96); a family whose quota the region does not list is unknown
    # Spot vCPUs: PREEMPTIBLE_CPUS where the region grants it (_cpus_need)
    RunQuota("<FAMILY>_CPUS", "region", "", _cpus_need, reads_quotas=True),
    # "some new accounts and projects also have a global CPUs (All Regions) quota ... measured
    # as a sum of all your vCPUs in all regions" (compute/resource-usage, read 2026-11-05)
    RunQuota("CPUS_ALL_REGIONS", "project", "", _all_regions_cpus_need, some_projects_only=True),
    RunQuota("FIREWALLS", "project", "", _firewalls_need, hint=FIREWALLS_HINT),
    # run 33 (2026-11-29, project-info read): TARGET_POOLS 41 of 50 and HEALTH_CHECKS 39 of 75 used, both project-wide
    # (no regional counterpart in `regions describe`): GKE < 1.37's external load balancers are target pool-based,
    # a target pool per LoadBalancer Service and a legacy HTTP health check per cluster that has one
    RunQuota("TARGET_POOLS", "project", "",
             lambda fp: [("TARGET_POOLS", fp.lb_services - fp.lb_backend_services,
                          f"the run needs {fp.lb_services - fp.lb_backend_services}: one per LoadBalancer Service "
                          f"before GKE 1.37")]),
    RunQuota("HEALTH_CHECKS", "project", "",
             lambda fp: [("HEALTH_CHECKS", min(fp.clusters, fp.lb_services),
                          f"the run needs {min(fp.clusters, fp.lb_services)}: one per cluster with a LoadBalancer "
                          f"Service")]),
    RunQuota("INSTANCES", "region", "", lambda fp: [("INSTANCES", fp.nodes, f"the run needs {fp.nodes} (its nodes)")]),
    RunQuota("IN_USE_ADDRESSES", "region", "", _in_use_need, project_needs=_in_use_project_need,
             hint="Every VM external IP, every external forwarding rule and every unattached reserved address in "
                  "the region counts, any cluster's (gcloud compute instances list; gcloud compute "
                  "forwarding-rules list; gcloud compute addresses list)",
             reads=("instances", "forwarding-rules", "addresses"), used=in_use_addresses, held_by=held_by_scope),
    RunQuota(STATIC_QUOTA_METRIC, "region", "",
             lambda fp: [(STATIC_QUOTA_METRIC, fp.lb_services,
                          f"the run creates {fp.lb_services} LoadBalancer Service(s), each needs one while GKE "
                          f"builds its load balancer")],
             hint=ADDRESS_REFUSAL_HINT),
    RunQuota("EXTERNAL_NETWORK_LB_FORWARDING_RULES", "region", "",
             lambda fp: [("EXTERNAL_NETWORK_LB_FORWARDING_RULES", fp.lb_services,
                          f"the run needs {fp.lb_services}: one per LoadBalancer Service")]),
    RunQuota("REGIONAL_EXTERNAL_NETWORK_LB_BACKEND_SERVICES", "region", "",
             lambda fp: [("REGIONAL_EXTERNAL_NETWORK_LB_BACKEND_SERVICES", fp.lb_backend_services,
                          f"the run needs {fp.lb_backend_services}: one per LoadBalancer Service from GKE 1.37")]),
    RunQuota("NETWORK_ENDPOINT_GROUPS", "region", "",
             lambda fp: [("NETWORK_ENDPOINT_GROUPS", fp.lb_negs,
                          f"the run needs {fp.lb_negs}: one GCE_VM_IP NEG per LoadBalancer Service per zone from "
                          f"GKE 1.37")]),
    RunQuota("INSTANCE_GROUP_MANAGERS", "region", "", _per_node_group("INSTANCE_GROUP_MANAGERS", "group manager")),
    RunQuota("INSTANCE_GROUPS", "region", "", _per_node_group("INSTANCE_GROUPS", "instance group")),
    RunQuota("INSTANCE_TEMPLATES", "region", "", _per_node_group("INSTANCE_TEMPLATES", "instance template")),
)


# the quotas counted project-wide (project-info describe), not per region: bench.gcevm reads a VM's from there too
PROJECT_QUOTAS = frozenset(row.quota for row in RUN_QUOTAS if row.source == "project")


def quota_fit(quotas: dict, metric: str, need: float, what: str, unit: str = "",
              listed: tuple[int, str] | None = None) -> tuple[bool, str]:
    """Does `need` fit `metric` of a region's (or the project's) quotas,
    limit - used? A quota they do not list is unknown: no fit. `listed`:
    (count, what) of what is used, counted from the resources; then used is
    the larger of it and the reported usage, and the line names both."""
    q = next((x for x in quotas.get("quotas") or [] if x.get("metric") == metric), None)
    if q is None or q.get("limit") is None or q.get("usage") is None:
        return False, f"{metric} not in the quotas of {quotas.get('name')}: whether the run fits is unknown"
    reported = float(q["usage"])
    used, how = reported, ""
    if listed is not None:
        used = max(reported, float(listed[0]))
        how = f" (listed: {listed[1]} = {listed[0]}; GCE reports {reported:g}"
        if reported > listed[0]:
            # the model misses a holder GCE counts: said on the line, never folded away
            how += (f"; GCE reports {reported - listed[0]:g} more than the resources counted: something holds an "
                    f"address this check does not list")
        how += ")"
    free = float(q["limit"]) - used
    return free >= need, (f"{metric} in {quotas.get('name')}: {used:g} of {q['limit']:g}{unit} used{how}, "
                          f"{free:g} free; {what}")


def region_fit(quotas: dict[str, dict], fp: Footprint, listed: dict[str, list[dict] | None] | None = None,
               unread: dict[str, str] | None = None) -> tuple[list[str], list[str]]:
    """(the fits, the refusals) of every "region" and "project" row of
    RUN_QUOTAS. `quotas`: {"region": regions describe, "project": project-info
    describe}; `listed`: the resources the rows' `reads` name, None for a read
    that failed (`unread`: why). A row whose read failed is unknown: refused,
    never counted as an empty region (#1172 B2). A refusal carries its row's
    hint."""
    listed, unread = listed or {}, unread or {}
    fits, refusals = [], []
    for row in RUN_QUOTAS:
        if row.source not in ("region", "project"):
            continue
        src = quotas[row.source]
        for metric, need, what in row_needs(row, fp, src):
            if row.some_projects_only and not any(q.get("metric") == metric for q in src.get("quotas") or []):
                fits.append(f"{metric}: {src.get('name')} has no such quota (GCE gives it to some projects only); "
                            f"{what}")
                continue
            counted = None
            if row.used is not None:
                failed = [k for k in row.reads if listed.get(k) is None]
                if failed:
                    refusals.append(f"{metric}: " + "; ".join(unread.get(k) or f"the region's {k} were not listed"
                                                             for k in failed)
                                    + ": what is used cannot be counted, whether the run fits is unknown")
                    continue
                counted = row.used(listed, src.get("name"))
            ok, msg = quota_fit(src, metric, need, what, row.unit, counted)
            if ok:
                fits.append(msg)
            else:
                refusals.append(f"{msg}. {row.hint}" if row.hint else msg)
            if row.source == "region":
                pneed, pwhat = need, what
                if row.project_needs is not None:
                    pneed, pwhat = next((n, w) for m, n, w in row.project_needs(fp) if m == metric)
                _project_scope(quotas["project"], row, metric, pneed, pwhat, msg, listed, fits, refusals,
                               region_what=what)
    return fits, refusals


def _project_scope(project: dict, row: RunQuota, metric: str, need: float, what: str, region_msg: str,
                   listed: dict[str, list[dict] | None], fits: list[str], refusals: list[str],
                   region_what: str = "") -> None:
    """A regional quota GCE also enforces PROJECT-WIDE (run 33, 2026-11-29: IN_USE_ADDRESSES was 1 of 24 in
    europe-west4 and 14 of 14 in the project, the other regions' clusters holding the rest; GCE refused the
    forwarding rule 46 min in): `project-info describe` lists the metric, so the run's need is checked there too.
    The fit is GCE's reported usage and limit of that scope, the authoritative number; never the listed count and
    never the larger of the two. The need is the row's project-wide one when it has one (`project_needs`). The
    listings only say what holds it. A metric project-info does not list has no
    project-wide limit. The refusal names both readings, and for a row that can attribute its use, what holds it."""
    q = next((x for x in project.get("quotas") or [] if x.get("metric") == metric), None)
    if q is None:
        return
    ok, msg = quota_fit(project, metric, need, what, row.unit)
    msg = msg.replace(f"{metric} in {project.get('name')}", f"{metric} PROJECT-WIDE in {project.get('name')}", 1)
    if ok:
        fits.append(msg)
        return
    parts = [msg, f"the regional reading is {region_msg.split('; ')[0]}"]
    if region_what and region_what != what:
        parts.append(f"the regional need is a different one: {region_what}")
    if row.held_by is not None and q.get("usage") is not None and all(v is not None for v in listed.values()):
        parts.append(f"held by (unique IPs): {row.held_by(listed, float(q['usage']))}")
    refusals.append("; ".join(parts) + (f". {row.hint}" if row.hint else ""))


def region_list_command(kind: str, project: str, region: str | None = None) -> list[str]:
    """Every <kind> of the project (instances: all zones; the bench keeps the
    region's own), the region's for the regional kinds, or every region's when
    `region` is None (the project-wide quotas count them all); a read."""
    where = [] if kind == "instances" or region is None else ["--regions", region]
    return ["gcloud", "compute", kind, "list", "--project", project, *where, "--format", "json"]


# The pre-check's lists fail closed like every compute list: execute() runs them with
# COMPUTE_LIST_ENV (#1172 B3, #1383 gap 1), never a call site.


def project_quotas_command(project: str) -> list[str]:
    """The project's global quotas (CPUS_ALL_REGIONS among them, where it has one)."""
    return ["gcloud", "compute", "project-info", "describe", "--project", project, "--format", "json"]


def quota_check(project: str, zone: str, fp: Footprint, *, run=execute, fetch=None) -> tuple[list[str], list[str]]:
    """Every row of RUN_QUOTAS for `fp`, reads only (nothing is created): the
    region's and the project's quotas, the resources the rows count from,
    then GKE's cluster limit (#985) once they fit. (the fits, the refusals);
    no refusal = the run fits."""
    quiet = lambda _m: None  # noqa: E731
    # every read fails closed (#1172 B2): a gcloud that exits non-zero, or answers
    # something else than the JSON it lists, is a read that did not happen, never an
    # empty region or a project without quotas
    quotas = {}
    for src, argv in (("region", region_quotas_command(project, zone)), ("project", project_quotas_command(project))):
        rc, out = run(argv, dry_run=False, log=quiet)
        got = _json(out) if rc == 0 else None
        if not isinstance(got, dict):
            return [], [f"could not read the {src}'s quotas ({' '.join(argv[:4])} "
                        f"{'failed, rc=' + str(rc) if rc else 'answered no JSON object'}): whether the run fits is "
                        f"unknown"]
        quotas[src] = got
    listed: dict[str, list[dict] | None] = {}
    unread: dict[str, str] = {}
    for kind in sorted({k for row in RUN_QUOTAS for k in row.reads}):
        argv = region_list_command(kind, project)     # every region: the project-wide quotas count them all
        rc, out = run(argv, dry_run=False, log=quiet)      # execute() runs it with COMPUTE_LIST_ENV
        got = _json(out) if rc == 0 else None
        listed[kind] = got if isinstance(got, list) else None
        if listed[kind] is None:
            unread[kind] = (f"{' '.join(argv[:4])} " +
                            (f"failed (rc={rc})" if rc else "answered no JSON list"))
    fits, refusals = region_fit(quotas, fp, listed, unread)
    if refusals:
        return fits, refusals
    ok, msg = cluster_quota_check(project, zone, fp.clusters, run=run, fetch=fetch)
    return (fits + [msg], []) if ok else (fits, [msg])


def wait_cluster_gone(spec: ClusterSpec, *, log: Callable[[str], None], deadline: float,
                      clock: Callable[[], float], sleep: Callable[[float], None],
                      location: str | None = None) -> bool:
    """Poll describe until GKE reports the cluster NotFound (an --async delete
    returns at once; its nodes, and the disks attached to them, go when the
    operation ends). False when the budget ends first. `location`: where the
    cluster was found and deleted (its region; its zone for a zonal cluster
    made before run 17) — polled THERE, or the region's describe 404s at once
    and the backstop runs while the nodes still hold the PVC disks (#896
    reviewer: a false "no disk left")."""
    return _wait_gone(describe_command(spec, location), deadline=deadline, clock=clock, sleep=sleep)


def _wait_gone(describe: list[str], *, deadline: float, clock: Callable[[], float],
               sleep: Callable[[float], None]) -> bool:
    """Poll one exact-name describe until GKE answers NotFound for it (True), or `deadline` (False)."""
    while True:
        err: list[str] = []
        rc, _ = execute(describe, dry_run=False, log=lambda _: None, stderr_out=err)
        # the same NotFound test as the lookup (find_cluster): code=404 / NOT_FOUND only — a
        # looser match ("not found" anywhere, any 404) could run the disk backstop early (#907 N1)
        if rc != 0 and _NOT_FOUND.search(err[-1] if err else ""):
            return True
        if clock() >= deadline:
            return False
        sleep(_POLL_S)


# ─── Maintenance exclusion: no upgrade starts during a run (#1422) ──────────
#
# Every bench node pool has auto-upgrade and auto-repair on (the release channel sets them), and the
# control plane upgrades itself: either could start mid-run, on one arm and not the other. gke-up adds
# ONE maintenance exclusion to each cluster, over the cluster's own TTL window (ClusterSpec.created_at
# to ttl_expires, the epoch its ttl-expires label carries), reads it back from the cluster, and refuses
# the run when it is not there as asked.
#
# What was chosen, and where it is documented (read 2026-11-14):
#   - the command: `gcloud container clusters update NAME --add-maintenance-exclusion-name / -start /
#     -end / -scope`, AFTER the create. `clusters create` has no exclusion flag (SDK 561: `gcloud
#     container clusters create --help` lists none; the how-to says of a new cluster "This task cannot be
#     performed in the gcloud CLI"):
#     https://cloud.google.com/kubernetes-engine/docs/how-to/maintenance-windows-and-exclusions
#   - the scope: no_upgrades, the one scope that blocks minor AND patch upgrades of the control plane AND
#     of the nodes (no_minor_upgrades lets patches through; no_minor_or_node_upgrades lets control-plane
#     patches through). Its length "cannot exceed 90 days" (the page recommends under 30); a bench TTL is
#     hours, and GKE itself refuses a longer one (the update fails, and so does gke-up):
#     https://cloud.google.com/kubernetes-engine/docs/concepts/maintenance-windows-and-exclusions
#   - the read-back shape: Cluster.maintenancePolicy.window.maintenanceExclusions, a map of the
#     exclusion's name to a TimeWindow {startTime, endTime, maintenanceExclusionOptions: {scope}}, the
#     scope one of NO_UPGRADES / NO_MINOR_UPGRADES / NO_MINOR_OR_NODE_UPGRADES, NO_UPGRADES being "the
#     default exclusion behavior" (so a TimeWindow that carries no scope is a NO_UPGRADES one):
#     https://cloud.google.com/kubernetes-engine/docs/reference/rest/v1/projects.locations.clusters
#     A cluster with no policy answers {"resourceVersion": "e3b0c442"} (run 26i's clusters, 2026-11-14).
#
# What it does NOT cover (the same concepts page): control-plane REPAIRS and RESIZES ("upscaling the
# control plane to an appropriate size"; "Most repairs ignore maintenance windows and exclusions", and
# they cannot be disabled), node auto-repair, the critical security patches and emergency upgrades GKE
# reserves the right to roll out, and Compute Engine host maintenance. Run 26i's RESIZE_CLUSTER
# operations are of that kind: this exclusion would not have stopped them. They are recorded and marked
# on the phases they overlapped instead (bench/clusterops.py).
EXCLUSION_NAME = "bench-run-ttl"
EXCLUSION_SCOPE = "no_upgrades"
EXCLUSION_SCOPE_API = "NO_UPGRADES"
EXCLUSION_NOT_COVERED = ("control-plane resizes and repairs (GKE starts them itself and they ignore maintenance "
                         "policies), node auto-repair, emergency or critical-security upgrades, Compute Engine host "
                         "maintenance")
# the update is a metadata-only cluster operation (seconds), with one wait for an operation in flight
EXCLUSION_BUDGET_S = 900.0
# gke-up's exit when the cluster does not hold the exclusion as asked (run606's teardown deletes it)
EXIT_EXCLUSION_MISSING = 7

# gke-up's own bound, the sum of its parts (review of #1425: the exclusion's 900 s were added inside
# run606's fixed UP_BUDGET_S of 1800 s, beside the proof's 600 s and a create that took about 9.5
# minutes on run 26i: the worst case no longer fit, and the outer bound would have killed gke-up and
# torn the arm down). run606's UP_BUDGET_S is up_budget_s(), so a part added here is counted there.
#   - create: the pre-checks, the cluster, its node pools, the credentials and the CronJob's apply,
#     together (about 9.5 minutes on run 26i; twice that). Enforced in cmd_gke_up: each call gets what
#     is left of it, and one that outlasts it is a failed create.
#   - the TTL proof: its Job's deadline and the poll that sees it end.
#   - the maintenance exclusion: the update, one wait for an operation in flight, the update again,
#     the read-back, each call given what is left of it.
UP_CREATE_BUDGET_S = 1200.0
UP_BUDGET_PARTS = (("create (pre-checks, cluster, node pools, credentials, TTL CronJob)", "UP_CREATE_BUDGET_S"),
                   ("TTL backstop proof", "TTL_PROOF_BUDGET_S"), ("the proof's last poll", "_POLL_S"),
                   ("maintenance exclusion and its read-back", "EXCLUSION_BUDGET_S"))


def up_budget_s() -> int:
    """What gke-up may take at most, in whole seconds: the sum of its parts' own budgets."""
    return int(-(-sum(float(globals()[name]) for _, name in UP_BUDGET_PARTS) // 1))


_RFC3339 = re.compile(r"(\d{4})-(\d\d)-(\d\d)[Tt](\d\d):(\d\d):(\d\d)(\.\d+)?([Zz]|[+-]\d\d:\d\d)")


def rfc3339(epoch_s: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(epoch_s)))


def rfc3339_epoch(ts) -> float | None:
    """An RFC 3339 time as unix seconds (a Z or an offset: GKE answers either); None for anything else."""
    import calendar
    m = _RFC3339.fullmatch(ts.strip()) if isinstance(ts, str) else None
    if m is None:
        return None
    y, mo, d, h, mi, s, frac, tz = m.groups()
    t = calendar.timegm((int(y), int(mo), int(d), int(h), int(mi), int(s))) + (float(frac) if frac else 0.0)
    if tz not in ("Z", "z"):
        off = int(tz[1:3]) * 3600 + int(tz[4:6]) * 60
        t -= off if tz[0] == "+" else -off
    return t


def exclusion_window(spec: ClusterSpec) -> tuple[int, int]:
    """The exclusion's (start, end), unix seconds: exactly the cluster's TTL window, from its creation
    to the epoch its ttl-expires label carries."""
    return int(spec.created_at), int(spec.ttl_expires)


def exclusion_command(spec: ClusterSpec) -> list[str]:
    start, end = exclusion_window(spec)
    return ["gcloud", "container", "clusters", "update", spec.name,
            "--project", spec.project, "--region", spec.region,
            "--add-maintenance-exclusion-name", EXCLUSION_NAME,
            "--add-maintenance-exclusion-start", rfc3339(start),
            "--add-maintenance-exclusion-end", rfc3339(end),
            "--add-maintenance-exclusion-scope", EXCLUSION_SCOPE,
            "--quiet"]


def exclusion_check(describe, spec: ClusterSpec) -> tuple[bool, str, dict | None]:
    """Is the exclusion gke-up asked for on the cluster, as `gcloud container clusters describe`
    answers it? (ok, why, the exclusion as the cluster holds it). It is there only under its name,
    with the start and the end asked for (compared as instants) and the NO_UPGRADES scope (a TimeWindow
    with no scope is one: the API's default); anything else, an unreadable describe included, is not."""
    start, end = exclusion_window(spec)
    asked = f"{EXCLUSION_NAME} ({EXCLUSION_SCOPE}, {rfc3339(start)} to {rfc3339(end)})"
    if not isinstance(describe, dict):
        return False, f"the cluster could not be read back: whether it holds {asked} is unknown", None
    policy = describe.get("maintenancePolicy")
    window = policy.get("window") if isinstance(policy, dict) else None
    held = window.get("maintenanceExclusions") if isinstance(window, dict) else None
    held = held if isinstance(held, dict) else {}
    got = held.get(EXCLUSION_NAME)
    if not isinstance(got, dict):
        return False, (f"the cluster holds no maintenance exclusion named {EXCLUSION_NAME} (its exclusions: "
                       f"{', '.join(sorted(held)) or 'none'})"), None
    wrong = []
    for what, want, key in (("start", start, "startTime"), ("end", end, "endTime")):
        if rfc3339_epoch(got.get(key)) != want:
            wrong.append(f"its {what} is {got.get(key)!r}, not {rfc3339(want)}")
    opts = got.get("maintenanceExclusionOptions")
    opts = opts if isinstance(opts, dict) else {}
    if opts.get("scope") not in (None, EXCLUSION_SCOPE_API):
        wrong.append(f"its scope is {opts.get('scope')!r}, not {EXCLUSION_SCOPE_API}")
    if opts.get("endTimeBehavior") not in (None, "END_TIME_BEHAVIOR_UNSPECIFIED"):
        wrong.append(f"its end is {opts.get('endTimeBehavior')!r}, not the fixed time asked for")
    if wrong:
        return False, f"the cluster's {EXCLUSION_NAME} is not the one asked for ({asked}): {'; '.join(wrong)}", got
    return True, f"{asked}, read back from the cluster", got


def apply_exclusion(spec: ClusterSpec, *, run=None, log: Callable[[str], None] = print,
                    budget_s: float = EXCLUSION_BUDGET_S, clock: Callable[[], float] = time.monotonic) -> dict:
    """Add the run's maintenance exclusion to the cluster, then READ IT BACK (a describe) and compare:
    the record gke-up writes, `verified` True only from the cluster's own answer. An update refused
    because another operation runs on the cluster waits for THAT operation, once, and retries (as the
    teardown's delete does); every gcloud call is bounded by what is left of `budget_s`."""
    run = run or execute
    start, end = exclusion_window(spec)
    rec = {"kind": "maintenance_exclusion", "cluster": spec.name, "name": EXCLUSION_NAME,
           "requested": {"scope": EXCLUSION_SCOPE, "start": rfc3339(start), "end": rfc3339(end),
                         "start_t": start, "end_t": end, "ttl_expires": int(spec.ttl_expires)},
           "blocks": "minor and patch upgrades of the control plane and of the nodes that GKE starts in the window",
           "does_not_cover": EXCLUSION_NOT_COVERED, "read_back": None, "cluster_created": None,
           "verified": False, "why": ""}
    t_start = clock()
    deadline = t_start + budget_s

    def bounded(argv: list[str]) -> tuple[int, str, str]:
        err: list[str] = []
        limit = deadline - clock()           # what is left of the step's budget, never more (up_budget_s)
        if limit <= 0:
            return GCLOUD_TIMED_OUT, "", f"not called: the step's {budget_s:g} s were spent"
        try:
            rc, out = run(argv, dry_run=False, log=log, stderr_out=err, timeout=limit)
        except subprocess.TimeoutExpired:
            return GCLOUD_TIMED_OUT, "", f"no answer within {limit:g} s"
        return rc, out, (err[-1] if err else "")

    def done() -> dict:
        rec["seconds"] = round(clock() - t_start, 1)       # what the step added to gke-up
        return rec

    rc, _, err = bounded(exclusion_command(spec))
    m = _INCOMPATIBLE_OP.search(err) if rc != 0 else None
    if m:
        # GKE's own words for the refusal, kept: whether an operation in flight refuses this update, and
        # how it says so, was not known before the first cluster that showed it
        rec["refused_once"] = {"operation": m.group(1), "said": gcloud_error_lines(err)}
        log(f"{spec.name} is running {m.group(1)}: waiting for it, then adding the exclusion again "
            f"(the update was refused: {rec['refused_once']['said']})")
        t_wait = clock()
        bounded(operation_wait_command(m.group(1), spec))
        rec["refused_once"]["waited_s"] = round(clock() - t_wait, 1)
        rc, _, err = bounded(exclusion_command(spec))
    if rc != 0:
        # a call the step's own bound ended says so in the bench's words; gcloud's are redacted
        rec["why"] = (f"the update that adds it failed (rc={rc}): "
                      f"{err if rc == GCLOUD_TIMED_OUT else gcloud_error_lines(err)}")
        return done()
    rc, out, err = bounded(describe_command(spec))
    describe = _json(out) if rc == 0 else None
    if not isinstance(describe, dict):
        rec["why"] = ("the cluster could not be read back (describe "
                      + (f"failed, rc={rc}, {err if rc == GCLOUD_TIMED_OUT else error_summary(err)}" if rc
                         else "answered no JSON object")
                      + "): whether it holds the exclusion is unknown")
        return done()
    # #1422: when GKE says this cluster was created, from the same read: what the run's operations record is
    # proven against (bench/clusterops.py: the listing must hold the CREATE_CLUSTER that started then)
    rec["cluster_created"] = describe.get("createTime")
    rec["verified"], rec["why"], rec["read_back"] = exclusion_check(describe, spec)
    return done()


# ─── CLI (registered from cli._build_parser) ────────────────────────────────


def _spec_from_args(a) -> ClusterSpec:
    return default_spec(a.name, owner=getattr(a, "owner", None),
                        ttl_hours=getattr(a, "ttl_hours", DEFAULT_TTL_HOURS),
                        project=a.project, zone=a.zone,
                        cluster_version=getattr(a, "cluster_version",
                                                DEFAULT_CLUSTER_VERSION),
                        loadgen_machine_type=getattr(a, "loadgen_machine_type",
                                                     DEFAULT_LOADGEN_MACHINE))


# gke-up's exit when a node pool did not come up with the provisioning model it asked for (spot_check)
EXIT_NOT_SPOT = 8


def verify_spot(spec: ClusterSpec, *, dry: bool, timeout: float, run=None) -> tuple[bool, str]:
    """spot_check on the describe after create. A describe that fails or answers no JSON object
    is a read that did not happen: refused, never "Spot"."""
    if dry:
        execute(describe_command(spec), dry_run=True)
        return True, ("DRY-RUN: (every node pool must answer config.spot = " + ", ".join(
            f"{p.name} {str(p.spot).lower()}" for p in (spec.platform_pool, *spec.extra_pools)) + ")")
    run = run or execute
    err: list[str] = []
    try:
        rc, out = run(describe_command(spec), dry_run=False, log=lambda _m: None, stderr_out=err, timeout=timeout)
    except subprocess.TimeoutExpired:
        return False, f"the describe after create did not answer within {timeout:g} s: whether the pools are Spot is unknown"
    got = _json(out) if rc == 0 else None
    if not isinstance(got, dict):
        return False, ("the describe after create " + (f"failed (rc={rc}, {error_summary(err[-1] if err else '')})"
                                                      if rc else "answered no JSON object")
                       + ": whether the pools are Spot is unknown")
    ok, why, _ = spot_check(got, spec)
    return ok, why


def cmd_gke_up(a) -> int:
    """Create the cluster + pools, write the dedicated kubeconfig, apply the
    self-destruct CronJob. Without --yes it is a dry run (prints argv only)."""
    spec = _spec_from_args(a)
    dry = not a.yes
    env = dict(os.environ, KUBECONFIG=spec.kubeconfig)
    create_deadline = time.monotonic() + UP_CREATE_BUDGET_S      # up_budget_s()'s first part
    print(f"control plane: regional ({spec.region}); every node in {spec.zone}")
    print(f"cluster={spec.name} context={kube_context(spec)} "
          f"kubeconfig={spec.kubeconfig} ttl-expires={spec.ttl_expires} "
          f"({time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(spec.ttl_expires))})")
    # #1171: every regional quota the run consumes (RUN_QUOTAS: the PVC disks #895, the
    # LoadBalancer Services' static addresses #1026, the cluster limit #985, the nodes'
    # external IPs, vCPUs, boot disks...), checked against the footprint of THIS spec,
    # before anything is created (run 16, run 19 attempt 3 and run 21 attempt 2 each
    # found out 30-45 minutes in)
    if dry:
        execute(server_config_command(spec), dry_run=True)
        execute(region_quotas_command(spec.project, spec.zone), dry_run=True)
    else:
        # #1383 gap 8: the version gke-up asks for is one the release channel offers in the region
        ok, msg = version_check(spec)
        if not ok:
            sys.stderr.write(f"refusing: {msg}; nothing was created\n")
            return 2
        print(msg)
        fp, why = _run_footprint(spec, getattr(a, "address_need", None))
        if fp is None:
            sys.stderr.write(f"refusing: {why}; nothing was created\n")
            return 2
        fits, refusals = quota_check(spec.project, spec.zone, fp)
        if getattr(a, "quota_log", None):
            # #1173: every line, fits and refusals, in the run's record: IN_USE_ADDRESSES's carries
            # the listed and the reported number side by side, so each launch is the falsifier
            with open(a.quota_log, "w") as fh:
                fh.writelines(f"{'refused' if msg in refusals else 'fits'}: {msg}\n" for msg in fits + refusals)
        for msg in refusals:
            sys.stderr.write(f"refusing: {msg}; nothing was created\n")
        if refusals:
            return 2
        for msg in fits:
            print(msg)
    if not dry:
        os.makedirs(os.path.dirname(spec.kubeconfig), exist_ok=True)
    for argv in create_commands(spec):
        err: list[str] = []
        left = create_deadline - time.monotonic()
        try:
            if left <= 0 and not dry:
                raise subprocess.TimeoutExpired(argv, 0)
            rc, _ = execute(argv, dry_run=dry, env=env, stderr_out=err, timeout=max(left, 1))
        except subprocess.TimeoutExpired:
            rc = GCLOUD_TIMED_OUT
            err.append(f"ERROR: the create's {UP_CREATE_BUDGET_S:g} s (UP_CREATE_BUDGET_S, bench/gke.py) ran out at "
                       f"{' '.join(argv[:4])}")
        if rc != 0:
            # #985: the reason, redacted (gcloud's text can name the operator's account)
            sys.stderr.write(f"create step failed (rc={rc}): {gcloud_error_lines(err[-1] if err else '')}; "
                             f"tearing down what exists\n")
            if not dry:
                try:
                    teardown(spec, dry_run=False)
                except Exception as e:  # noqa: BLE001
                    sys.stderr.write(f"teardown after failed create: {e}\n")
            return rc
    # owner, 2026-12-19: every pool is Spot, READ BACK from GKE (config.spot) before the run goes on
    ok, why = verify_spot(spec, dry=dry, timeout=max(create_deadline - time.monotonic(), 1))
    if not ok:
        sys.stderr.write(f"node pools NOT as asked: {why}; the run does not go on (a standard pool bills the full "
                         f"price, a Spot pool asked standard can be reclaimed); the run's teardown deletes "
                         f"{spec.name} (by hand: python3 -m bench.gke gke-down --name {spec.name} --yes)\n")
        return EXIT_NOT_SPOT
    print(why)
    rc, _ = execute(["kubectl", f"--kubeconfig={spec.kubeconfig}",
                     f"--context={kube_context(spec)}", "apply", "-f", "-"],
                    dry_run=dry, input_data=self_destruct_manifest(spec))
    # #1383 gap 4: a run without its TTL backstop does not go on: gke-up fails, and the caller's
    # teardown (run606's EXIT trap: CLUSTER_CREATED is set before the create) deletes the cluster
    if rc != 0:
        sys.stderr.write(f"self-destruct CronJob NOT applied (rc={rc}): a run without its TTL backstop does not "
                         f"go on; the run's teardown deletes {spec.name} (by hand: python3 -m bench.gke gke-down "
                         f"--name {spec.name} --yes)\n")
        return EXIT_TTL_BACKSTOP_MISSING
    # #1383 gap 3: and the backstop is PROVEN able to delete the cluster, on this run, as its own identity
    if dry:
        execute(_kubectl(spec) + ["apply", "-f", "-"], dry_run=True)
        inside, control = ttl_probe_names("<random>")
        print(f"DRY-RUN: (stdin: Job {TTL_NAMESPACE}/{TTL_PROOF_JOB}, the CronJob's pod spec, calling the GKE API "
              f"as the node SA: {' and '.join(TTL_PROBE_METHODS)} on {inside} (must answer 404 NOT_FOUND) and on "
              f"{control} (must answer 403 PERMISSION_DENIED), neither of which exists; then its log is read and "
              f"it is deleted)")
        # #1422: the run's maintenance exclusion, then the describe that reads it back
        execute(exclusion_command(spec), dry_run=True)
        execute(describe_command(spec), dry_run=True)
        print(f"DRY-RUN: (the cluster must answer its maintenance exclusion {EXCLUSION_NAME}, scope "
              f"{EXCLUSION_SCOPE_API}, {rfc3339(spec.created_at)} to {rfc3339(spec.ttl_expires)}, its TTL window; "
              f"it does not cover {EXCLUSION_NOT_COVERED})")
        return 0
    token = new_probe_token()
    ok, why, placement = prove_ttl_delete(spec, token=token)
    proof = {"kind": "ttl_backstop_proof", "cluster": spec.name, "project": spec.project,
             "node_sa": node_sa_email(spec.project), "permissions": list(TTL_PROBE_METHODS),
             "probe_names": list(ttl_probe_names(token)), "proven": ok, "why": why,
             "node": placement["node"], "pool": placement["pool"],
             "pool_required": "=".join(ttl_pool(spec)),
             "method": ("GKE API get and delete of a non-existent snowplow-bench- name (404 NOT_FOUND: granted) "
                        "and of a non-existent name outside it (403 PERMISSION_DENIED: the name limit holds), from "
                        "a Job of the ttl-self-destruct CronJob's pod spec")}
    if getattr(a, "ttl_proof_out", None):
        with open(a.ttl_proof_out, "w") as fh:
            json.dump(proof, fh)
            fh.write("\n")
    if not ok:
        sys.stderr.write(f"TTL backstop NOT proven: {why}: the ttl-self-destruct CronJob could not delete "
                         f"{spec.name} at its TTL, so the run does not go on; the run's teardown deletes it (by "
                         f"hand: python3 -m bench.gke gke-down --name {spec.name} --yes)\n")
        return EXIT_TTL_BACKSTOP_MISSING
    print(f"TTL backstop proven: {why} in {spec.project} (GKE API calls on two non-existent cluster names from a "
          f"Job of the ttl-self-destruct CronJob's own pod spec)")
    # #1422: no upgrade may start during the run: the exclusion over the cluster's TTL window, added once the
    # TTL backstop stands (a cluster this step refuses is one its CronJob can already delete), then READ BACK
    excl = apply_exclusion(spec)
    if getattr(a, "maintenance_out", None):
        with open(a.maintenance_out, "w") as fh:
            json.dump(excl, fh, indent=1)
            fh.write("\n")
    if not excl["verified"]:
        sys.stderr.write(f"maintenance exclusion NOT in place: {excl['why']}: GKE could start a control-plane or "
                         f"node upgrade on {spec.name} during the run, so the run does not go on; the run's "
                         f"teardown deletes it (by hand: python3 -m bench.gke gke-down --name {spec.name} --yes)\n")
        return EXIT_EXCLUSION_MISSING
    print(f"maintenance exclusion in place: {excl['why']} (the step took {excl['seconds']:g} s"
          + (f"; the update was refused once while {excl['refused_once']['operation']} ran, "
             f"{excl['refused_once']['waited_s']:g} s: {excl['refused_once']['said']}" if excl.get("refused_once")
             else "") + f"); it does not cover {EXCLUSION_NOT_COVERED}")
    return 0


def cmd_gke_shape(a) -> int:
    """The cluster-shape record run606 keeps with the run, read back from GKE
    after create (a read-only describe). A dry run (no --yes) records the
    spec, marked as such. A describe that fails records the shape as
    UNKNOWN — never the spec in its place — and exits 0: the record is
    evidence for the verdict, not a reason to end the run."""
    spec = _spec_from_args(a)
    say = lambda m: sys.stderr.write(m + "\n")  # noqa: E731
    if not a.yes:
        rec = cluster_shape(spec)
    else:
        err: list[str] = []
        rc, out = execute(describe_command(spec), dry_run=False, log=lambda _m: None, stderr_out=err)
        try:
            rec = observed_shape(json.loads(out)) if rc == 0 else None
            # the code only: gcloud's text names the operator's account (#900 review)
            why = f"describe failed (rc={rc}, {error_summary(err[-1] if err else '')})"
        except ValueError as e:
            rec, why = None, f"describe answered with no JSON ({e})"
        if rec is None:
            rec = unobserved_shape(spec, why)
    if rec["control_plane"] is None:
        say(f"cluster shape UNKNOWN: {rec['source']}")
    else:
        v = shape_versions(rec)
        say(f"cluster shape ({rec['source']}): control plane {rec['control_plane']} "
            f"({rec.get('location') or rec.get('region')}); nodes in {','.join(rec['node_locations']) or '?'}"
            + (f"; {rec['current_node_count']} nodes" if rec.get("current_node_count") is not None else "")
            + (f"; GKE {v['master']} (control plane), {', '.join(v['nodes'])} (nodes)" if v
               else "; GKE versions unrecorded"))
    print(json.dumps(rec))
    return 0


# gke-down's exit when the cluster IS deleted but the disk backstop failed or
# was skipped (run606 reports it: disks of the run may be left)
EXIT_BACKSTOP_FAILED = 4
# gke-down's exit when no such cluster exists (exact-name describe: NotFound):
# nothing to delete (#985; run606 says so, never "TEARDOWN FAILED")
EXIT_NOTHING_TO_DELETE = 5
# gke-down's exit when GKE accepted the delete but no describe answered NotFound within
# the budget: NOT_CONFIRMED_GONE, never "deleted" (#1383 gap 2; run606 says so)
EXIT_NOT_CONFIRMED_GONE = 6


def _write_record(path: str | None, rec: dict) -> None:
    if not path:
        return
    try:
        with open(path, "w") as fh:
            json.dump(rec, fh, indent=1)
    except OSError as e:
        sys.stderr.write(f"gke-down: the teardown record could not be written to {path} ({e.strerror})\n")


def cmd_gke_down(a) -> int:
    spec = default_spec(a.name, project=a.project, zone=a.zone)
    rec: dict = {"dry_run": not a.yes}
    try:
        problems = teardown(spec, dry_run=not a.yes, budget_s=a.budget_s, legacy_zonal=a.legacy_zonal,
                            record=rec, lb_need=getattr(a, "lb_need", None))
    except ClusterNotFound as e:
        sys.stderr.write(f"gke-down: {e}\n")
        _write_record(getattr(a, "record", None), dict(rec, outcome="nothing to delete"))
        return EXIT_NOTHING_TO_DELETE
    except Exception as e:  # noqa: BLE001
        sys.stderr.write(f"gke-down: {type(e).__name__}: {e}\n")
        _write_record(getattr(a, "record", None), dict(rec, outcome=f"failed: {type(e).__name__}"))
        return 1
    if a.yes and rec.get("confirmed_gone") is not True:
        # #1383 gap 2: GKE accepted the delete, and no describe answered NotFound within the budget
        _write_record(getattr(a, "record", None), dict(rec, outcome=NOT_CONFIRMED_GONE))
        return EXIT_NOT_CONFIRMED_GONE
    _write_record(getattr(a, "record", None),
                  dict(rec, outcome="dry run" if not a.yes else ("deleted, backstop failed" if problems
                                                                 else "deleted")))
    return EXIT_BACKSTOP_FAILED if problems else 0


def gcloud_error_lines(stderr: str) -> str:
    """gcloud's ERROR lines, each redacted (bench/identity.py), joined; the
    code-only summary when it printed none."""
    from bench.identity import redact_identity
    lines = [redact_identity(ln.strip()) for ln in (stderr or "").splitlines() if ln.strip().startswith("ERROR")]
    return " | ".join(lines) if lines else error_summary(stderr)


def _run_footprint(spec: ClusterSpec, lb_services: int | None) -> tuple[Footprint | None, str]:
    """(the run's footprint, "") or (None, why it is unknown)."""
    if lb_services is None:
        # #1026: the number is derived from the install (bench/lb_need.py), never assumed
        return None, ("the number of LoadBalancer Services this run creates was not given (--address-need, from "
                      "bench.lb_need): whether the run fits its regional quotas is unknown")
    try:
        return footprint(spec, lb_services=lb_services), ""
    except ValueError as e:
        return None, f"the run's footprint could not be derived ({e}): whether the run fits is unknown"


def cmd_gke_footprint(a) -> int:
    """#1171: the footprint of the run gke-up would create with the same
    flags, offline (run606's dry pass too): written to --out for the pair, and
    each quota's need on stderr."""
    fp, why = _run_footprint(_spec_from_args(a), a.address_need)
    if fp is None:
        print(why, file=sys.stderr)
        return 2
    for row in RUN_QUOTAS:
        for metric, _need, what in row_needs(row, fp):
            print(f"footprint: {metric}: {what}", file=sys.stderr)
    with open(a.out, "w") as fh:
        json.dump(fp.to_json(), fh, indent=1)
    return 0


def cmd_gke_quotas(a) -> int:
    """#1171: run606_pair.sh, before two clusters start at once (each gke-up
    alone would see room for itself): every row of RUN_QUOTAS for the sum of
    the runs' footprints (each run's dry pass wrote its own). The fits on
    stdout when all fit; else only the refusals, on stderr."""
    total = Footprint()
    for path in a.footprint:
        try:
            with open(path) as fh:
                total = total + Footprint.from_json(json.load(fh))
        except (OSError, ValueError, TypeError) as e:
            print(f"the run footprint {path} could not be read ({type(e).__name__}: {e}): whether the runs fit "
                  f"is unknown", file=sys.stderr)
            return 2
    fits, refusals = quota_check(a.project, a.zone, total)
    # no "refusing:" prefix: the caller (run606_pair.sh) says it once a line
    print("\n".join(refusals or fits), file=sys.stderr if refusals else sys.stdout)
    return 2 if refusals else 0


def reap_expired(project: str, *, yes: bool, now: float, budget_s: float = DEFAULT_DOWN_BUDGET_S,
         log: Callable[[str], None] = print, clock: Callable[[], float] = time.monotonic,
         sleep: Callable[[float], None] = time.sleep) -> tuple[list[str], list[str]]:
    """#1383 gap 5: delete every bench cluster past its TTL, each verified. One unfiltered,
    fail-closed list (list_clusters); expired_clusters selects by exact labels; each delete's
    exit code is read; then each cluster whose delete GKE accepted is polled by its exact-name
    describe until NotFound, all within one `budget_s`. (reaped, problems): problems is empty
    only when every expired cluster answered NotFound (a list that is not known whole, a
    failed delete or a cluster still there at the deadline is one)."""
    clusters, why = list_clusters(project)
    if clusters is None:
        return [], [f"the project's clusters could not be listed ({why}): whether any bench cluster is past its "
                    f"TTL is unknown"]
    expired = expired_clusters(clusters, now=now)
    if not expired:
        log("no expired bench clusters")
        return [], []
    problems: list[str] = []
    asked: list[tuple[str, list[str]]] = []
    for c in expired:
        # `location` is the cluster's own (a region now; a zone for an older one)
        loc = c.get("location") or c.get("zone") or region_of(DEFAULT_ZONE)
        argv = delete_command(c["name"], project=project, location=loc)
        err: list[str] = []
        rc, _ = execute(argv, dry_run=not yes, log=log, stderr_out=err)
        if not yes:
            continue
        busy = _INCOMPATIBLE_OP.search(err[-1] if err else "") if rc != 0 else None
        if busy:
            # #1387 review: GKE refuses a delete while another operation runs on the cluster: its own
            # ttl-self-destruct CronJob's delete, or a partner launch's reap, got there first. That is a
            # delete in progress, not a failed one: the NotFound poll below says whether it ends (an
            # operation that is not a delete leaves the cluster there, and the poll says so)
            log(f"{c['name']}: {busy.group(1)} is already running on it (a delete in progress, its own CronJob's "
                f"or another reap's): waiting for its describe to answer NotFound")
        elif rc != 0:
            problems.append(f"{c['name']}: its delete failed (rc={rc}): it is still there, past its TTL")
            continue
        asked.append((c["name"], describe_argv(c["name"], project, loc)))
    deadline = clock() + budget_s
    reaped = []
    for name, describe in asked:
        if _wait_gone(describe, deadline=deadline, clock=clock, sleep=sleep):
            log(f"reaped: {name} (past its TTL): deleted, its describe answers NotFound")
            reaped.append(name)
        else:
            problems.append(f"{name}: {NOT_CONFIRMED_GONE}: its describe still answered when the {budget_s:g} s "
                            f"budget ran out; check it with {' '.join(describe)}")
    return reaped, problems


def cmd_gke_reap(a) -> int:
    _reaped, problems = reap_expired(a.project, yes=a.yes, now=time.time(), budget_s=a.budget_s)
    for p in problems:
        sys.stderr.write(f"gke-reap: {p}\n")
    return 1 if problems else 0


def cmd_gke_env(a) -> int:
    """Print the endpoint exports. Mode (stated on stderr AND exported):

    incluster (default)  Service DNS (<svc>.<ns>.svc:<port>) for the in-cluster
                         Jobs (load driver + freshness probe). No external IP
                         needed; immediate.
    external             LoadBalancer IPs, for anything run on the operator's
                         machine. Bounded wait (--wait-s), progress every
                         --interval-s with the latest SyncLoadBalancerFailed
                         reason; a required Service that is not type
                         LoadBalancer fails at once with a clear message.
    """
    spec = default_spec(a.name, project=a.project, zone=a.zone)
    err = lambda m: sys.stderr.write(m + "\n")  # noqa: E731
    base = ["kubectl", f"--kubeconfig={spec.kubeconfig}",
            f"--context={kube_context(spec)}"]

    def get(*args):
        rc, out = execute(base + list(args), dry_run=False, log=lambda m: None)
        if rc != 0:
            raise RuntimeError(f"kubectl {' '.join(args)} failed (rc={rc})")
        return json.loads(out or "{}")

    mode = a.mode
    err(f"[env] endpoint mode: {mode}")
    try:
        if mode == "incluster":
            eps = resolve_incluster(get("get", "svc", "-n", "krateo-system", "-o", "json"))
        else:
            deadline = time.monotonic() + a.wait_s
            while True:
                svcs = get("get", "svc", "-n", "krateo-system", "-o", "json")
                try:
                    events = get("get", "events", "-n", "krateo-system",
                                 "-o", "json").get("items", [])
                except RuntimeError:
                    events = []
                eps, pending, fatal = lb_progress(svcs, events)
                if fatal:
                    raise RuntimeError("; ".join(fatal))
                if not pending:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"no LoadBalancer IP after {a.wait_s:.0f}s: " + "; ".join(pending))
                err("[env] waiting for LoadBalancer IPs: " + "; ".join(pending))
                time.sleep(a.interval_s)
    except RuntimeError as e:
        err(f"[env] FAILED ({mode}): {e}")
        return 3
    for k, v in eps.items():
        err(f"[env] {k}={v}")
        print(f"export {k}={v}")
    print(f"export BENCH_ENDPOINT_MODE={mode}")
    print(f"export KUBECONFIG={spec.kubeconfig}")
    print(f"export BENCH_GKE_CONTEXT={kube_context(spec)}")
    return 0


def _zone_arg(v: str) -> str:
    import argparse
    try:
        return check_zone(v)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def footprint_args(p) -> None:
    """The flags the footprint follows, the same on gke-up and gke-footprint
    (with common(): the name, project and zone)."""
    p.add_argument("--loadgen-machine-type", default=DEFAULT_LOADGEN_MACHINE,
                   help="#830: n2-standard-16 for run 11's k6 + Chrome load")
    p.add_argument("--cluster-version", default=DEFAULT_CLUSTER_VERSION,
                   help="#1171: also the kind of load balancer each LoadBalancer Service gets (GKE 1.37: a "
                        "backend service and a GCE_VM_IP NEG per zone)")
    p.add_argument("--address-need", type=int, default=None,
                   help="#1026: the LoadBalancer Services the run's install creates (bench.lb_need), each holds "
                        "a regional static and in-use address and a forwarding rule; required with --yes")


def add_parsers(sub) -> None:
    def common(p, *, name_required=True):
        p.add_argument("--name", required=name_required, default=None,
                       help=f"cluster name; must start with {BENCH_NAME_PREFIX}")
        p.add_argument("--project", default=DEFAULT_PROJECT)
        p.add_argument("--zone", default=DEFAULT_ZONE, type=_zone_arg,
                       help="the zone every node is in; the control plane is regional (its region)")
        p.add_argument("--yes", action="store_true",
                       help="actually run gcloud (default: dry run)")

    up = sub.add_parser("gke-up", help="#606: create a TEMPORARY bench cluster "
                                       "(dry run unless --yes)")
    common(up, name_required=False)
    up.add_argument("--owner", default=None)
    up.add_argument("--ttl-hours", type=int, default=DEFAULT_TTL_HOURS)
    up.add_argument("--quota-log", default=None,
                    help="#1173: write every pre-check line here (run606: $OUT/quota-check.log)")
    up.add_argument("--ttl-proof-out", default=None,
                    help="#1383: write the TTL backstop's proof record (JSON) here (run606: $OUT/ttl-proof.json)")
    up.add_argument("--maintenance-out", default=None,
                    help="#1422: write the maintenance exclusion's record (JSON: what was asked, what the cluster "
                         "answered) here (run606: $OUT/maintenance-exclusion.json)")
    footprint_args(up)
    up.set_defaults(func=cmd_gke_up)

    shape = sub.add_parser("gke-shape", help="the cluster-shape record of a run: read back from GKE "
                                             "with --yes (read-only describe); the spec without")
    common(shape)
    shape.add_argument("--loadgen-machine-type", default=DEFAULT_LOADGEN_MACHINE)
    shape.set_defaults(func=cmd_gke_shape)

    fp = sub.add_parser("gke-footprint", help="#1171: write the footprint of the run gke-up would create with "
                                               "the same flags (offline; nothing is read or created)")
    common(fp)
    footprint_args(fp)
    fp.add_argument("--out", required=True, help="the footprint JSON (run606: $OUT/footprint.json)")
    fp.set_defaults(func=cmd_gke_footprint)

    q = sub.add_parser("gke-quotas", help="#1171: exit 2 unless the runs' footprints, together, fit every "
                                           "regional quota they consume (RUN_QUOTAS; reads only, nothing is "
                                           "created)")
    q.add_argument("--project", default=DEFAULT_PROJECT)
    q.add_argument("--zone", default=DEFAULT_ZONE, type=_zone_arg)
    q.add_argument("--footprint", action="append", required=True,
                   help="a run's footprint (gke-footprint --out); once per run")
    q.set_defaults(func=cmd_gke_quotas)

    down = sub.add_parser("gke-down", help="#606: delete a bench cluster "
                                           "(label-checked; dry run unless --yes)")
    common(down)
    down.add_argument("--budget-s", type=float, default=DEFAULT_DOWN_BUDGET_S,
                      help="bound of every teardown wait: the PV release (half of it), an in-flight "
                           "cluster operation, the gone-poll before the disk backstop (run606: "
                           f"DOWN_BUDGET_S; default {DEFAULT_DOWN_BUDGET_S:g} s)")
    down.add_argument("--legacy-zonal", action="store_true",
                      help="manual cleanup only (run606 never passes it): when the region answers NotFound, "
                           "look for a zonal bench cluster made before run 17 in --zone and delete it there")
    down.add_argument("--record", default=None,
                      help="#1026: write the teardown record (JSON) here: the LoadBalancer Services and their "
                           "release, deleted_disks, leaked_addresses, the backstops' problems")
    down.add_argument("--lb-need", type=int, default=None,
                      help="#1026: the LoadBalancer Services the preflight derived (bench.lb_need); the record "
                           "says UNDER-COUNTED when the cluster had more")
    down.set_defaults(func=cmd_gke_down)

    reap = sub.add_parser("gke-reap", help="#606: delete bench clusters past "
                                           "their TTL (dry run unless --yes)")
    reap.add_argument("--project", default=DEFAULT_PROJECT)
    reap.add_argument("--yes", action="store_true")
    reap.add_argument("--budget-s", type=float, default=DEFAULT_DOWN_BUDGET_S,
                      help="#1383: how long the reaped clusters may take to answer NotFound (default "
                           f"{DEFAULT_DOWN_BUDGET_S:g} s)")
    reap.set_defaults(func=cmd_gke_reap)

    env = sub.add_parser("gke-env", help="#606: print SNOWPLOW_URL/AUTHN_URL/"
                                         "FRONTEND_URL exports for a bench cluster")
    common(env)
    env.add_argument("--mode", choices=["incluster", "external"], default="incluster")
    env.add_argument("--wait-s", type=float, default=600)
    env.add_argument("--interval-s", type=float, default=15)
    env.set_defaults(func=cmd_gke_env)


def main(argv: list[str] | None = None) -> int:
    """`python -m bench.gke gke-up|gke-down|gke-reap|gke-env ...`

    Deliberately NOT a `python -m bench` subcommand: that entrypoint imports
    bench.cluster, whose import-time kube-context guard compares the AMBIENT
    current-context to a pinned context. These commands act on GKE by
    project + cluster name (never through a kube context) and carry their own
    guards (bench name prefix, forbidden names, label check), so the ambient
    context must neither block them nor be consulted by them. The first
    shakedown attempt (2026-10-14) died at gke-reap on exactly that guard.
    This module imports nothing from bench but bench.identity, which imports
    nothing at all (and bench/__init__ imports nothing).
    """
    import argparse
    p = argparse.ArgumentParser(prog="python -m bench.gke")
    sub = p.add_subparsers(dest="cmd", required=True)
    add_parsers(sub)
    a = p.parse_args(argv)
    return int(a.func(a))


if __name__ == "__main__":
    sys.exit(main())
