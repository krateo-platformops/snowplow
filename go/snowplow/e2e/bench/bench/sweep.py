"""The end-of-run sweep: what a bench cluster leaves behind in GCE once it is gone (owner, 2026-12-17).

Every GKE cluster a bench run creates must be gone at the end of the run, pass or fail, and with it
its PVC disks, its load balancers' leftovers, its VMs and its kubeconfig. gke-down (bench/gke.py)
deletes the cluster, releases its PVCs and LoadBalancer Services first and backstops the disks and
addresses it recorded; this module is the step AFTER it, and the one that works when gke-down never
ran (the in-cluster TTL CronJob deleted the cluster because the operator's machine died):

    python3 -m bench.sweep --run <cluster name> [--record teardown.json] [--yes | --print-only]
    python3 -m bench.sweep --expired [--yes | --print-only]

Without --yes it lists and prints what it would delete, and deletes nothing; --print-only makes no
cloud call at all (run606's dry pass). run606.sh runs `--run` after gke-down on every exit path and
`--expired` at the start of its `up` step.

WHAT IS THIS RUN'S (nothing else is ever deleted). One unfiltered, project-wide list of each kind in
KINDS; each item is selected by an identifier GKE itself wrote for THIS cluster, never by a prefix
another cluster's name could share (snowplow-bench-run24n1-c2967676 vs snowplow-bench-run24n1b-c2967676 and
the sha-less snowplow-bench-run24n1, the project's own firewall rules of 2026-11-12,
tests/fixtures/firewalls_bench_20261112.json). Nothing is swept while a listed bench cluster's name starts
with the run's, or begins it (related(); a cluster not named snowplow-bench-* never counts):

  - firewall-rules: every target tag is this cluster's node tag, exactly
    gke-<name>-<8 hex>-node (node_tag_pattern), and the rule's name is one GKE gives
    (k8s-fw-<lb>, k8s-fw-<lb>-deny, k8s-<lb>-http-hc, k8s-<cluster uid>-node-http-hc, k8s2-..., or
    gke-<name>-<hashes>-<suffix> under that same tag); or k8s-fw-<lb>[-deny] / k8s-<lb>-http-hc for a
    load-balancer name recorded from this cluster's Services;
  - forwarding-rules, target-pools, backend-services, addresses: the load-balancer name GKE gives a
    LoadBalancer Service, "a" + its UID without dashes (gke.lb_address_name), when it is recorded from
    this cluster's Services by gke-down (the teardown record's lb_services) or named by one of this
    cluster's own firewall rules above (k8s-fw-<that name>); an address with users is never deleted;
  - health-checks, http-health-checks: such a load-balancer name (externalTrafficPolicy Local), or the
    nodes' shared check k8s-<cluster uid>-node, the uid read from this cluster's own health-check
    firewall rule (its name k8s-<uid>-node-http-hc and its description's kubernetes.io/cluster-id);
  - instances: GKE's goog-k8s-cluster-name label names this cluster AND the labels pass
    gke.assert_deletable (every bench label and the TTL: GKE copies the cluster's resource labels
    onto its nodes and disks);
  - disks: as gke.cluster_disks decides for gke-down's backstop: this cluster's id in one of GKE's id
    labels with no name label naming another cluster; or GKE's name label naming this cluster with
    labels that pass gke.assert_deletable and no id label of another cluster. The id comes from the
    teardown record, or is learned from a disk GKE labelled with both this cluster's name and that id
    (#954: a late disk carries the id alone). A disk attached to anything is never deleted.

Nothing is deleted while a cluster of that name is listed (gke.list_clusters, which fails closed), nor
for a name gke._check_name refuses (BENCH_NAME_PREFIX, FORBIDDEN_CLUSTER_NAMES).

FAIL CLOSED. Every list goes through gke.execute, which runs a compute list with
gke.COMPUTE_LIST_ENV, the partial-error property false (without it gcloud answers rc 0 and []
when some of its requests failed). A list that fails, times out or answers no JSON list makes its kind
UNKNOWN, never "nothing left". After deleting, everything is listed again; what is still selected is
REMAINING. The outcome is "clean" only from lists that all answered and selected nothing; otherwise it
is said on stderr (SWEEP FAILED) and the exit is non-zero.

--expired: the runs whose leftovers are swept are the snowplow-bench-* names found on the leftovers
(a firewall rule's node tag; a disk's or a node's GKE name label that passes assert_deletable)
  - whose cluster is NOT in the cluster list read AFTER those lists (a cluster made in between was
    already listed, so its new resources are never taken for a dead run's), nor any cluster whose name
    is a prefix of it or starts with it (related(): never a name only a hash apart from a live one's);
  - whose TTL is PROVEN past: at least one of its leftovers carries GKE's copy of the cluster's
    ttl-expires, and every one that does is past (a run of the same pair whose teardown is still
    running, or one known only from a firewall rule, is left; `--run` sweeps it by name).
A kubeconfig in ~/.kube/snowplow-bench is removed when its every context names the swept project and
that name, and no cluster of the name (or prefix-related to it) is listed there, unless the name has
leftovers whose TTL is not proven past. Two sweeps at once (the two arms of a pair, each at `up`) never
fail each other: a delete or a kubeconfig the other got to first is gone, which is what was asked.

Exit codes: 0 clean (or a dry listing whose lists all answered), 2 refused (the name), 3 a cluster of
that name still exists (nothing swept), 4 something of the run is left or could not be listed.
"""

from __future__ import annotations

import dataclasses
import json
import os
import re
import sys
import time
from typing import Callable, Iterable

from bench import gke

#: every kind the sweep lists, in the order it deletes them (a forwarding rule before the target pool
#: or backend service it points at, those before their health checks, instances before their disks)
KINDS = ("forwarding-rules", "target-pools", "backend-services", "health-checks", "http-health-checks",
         "firewall-rules", "addresses", "instances", "disks")
#: the kinds whose `delete` takes --global for an item with no region
GLOBAL_FLAG_KINDS = frozenset({"forwarding-rules", "backend-services", "health-checks", "addresses"})
#: the kinds whose items are deleted only when nothing uses them
IN_USE_KINDS = frozenset({"addresses", "disks"})

#: GKE's name for a LoadBalancer Service's GCE objects (gke.lb_address_name: "a" + UID without dashes, 32)
LB_NAME = re.compile(r"a[0-9a-f]{31}")
_FW_LB = re.compile(r"k8s-fw-(a[0-9a-f]{31})(?:-deny)?")
_HC_FW_LB = re.compile(r"k8s-(a[0-9a-f]{31})-http-hc")
_HC_FW_NODES = re.compile(r"k8s-([0-9a-f]{16})-node-http-hc")
_ANY_NODE_TAG = re.compile(r"gke-(.+)-[0-9a-f]{8}-node")
CLUSTER_UID_KEY = "kubernetes.io/cluster-id"

#: every gcloud call of one sweep together, a HARD bound: a call is never started past it, and each runs at most
#: what is left of it (run606.sh's SWEEP_BUDGET_S defaults to it; bench.vm606 counts it in the VM's lifetime)
DEFAULT_BUDGET_S = 600.0
#: delete rounds after the first listing: a disk attached to a node frees once the node is deleted, and a
#: delete GCE is still carrying out (another sweep's, or this one's) shows as the item still listed
MAX_ROUNDS = 4
#: the wait before listing again after a round of deletes (bounded by what is left of the budget)
ROUND_WAIT_S = 15.0
#: the sweeps one run makes, each bounded by its budget: --expired at the start of up, --run after gke-down
SWEEPS_PER_RUN = 2

EXIT_CLEAN = 0
EXIT_REFUSED = 2
EXIT_CLUSTER_PRESENT = 3
EXIT_LEFT = 4

SWEEP_FAILED = "SWEEP FAILED"


def node_tag_pattern(name: str) -> re.Pattern:
    """The network tag GKE gives this cluster's nodes, exactly: gke-<name>-<8 hex>-node, ONE hash after the
    cluster's own name. The bench's names end in the bench commit's sha8 (run606_pair.sh RUN_NAME_<X>,
    snowplow-bench-run24n1-c2967676: bench/gke_operations_evidence.json records such names from GKE), so the
    project's rules of 2026-11-12 (tests/fixtures/firewalls_bench_20261112.json) tag cluster
    snowplow-bench-run24n1-c2967676's nodes gke-snowplow-bench-run24n1-c2967676-c03bb5d8-node; c2967676 is this
    repository's commit (merge of #1349), c03bb5d8 GKE's. Matched whole: the sha-less snowplow-bench-run24n1
    does not match that tag (two groups follow it), nor does snowplow-bench-run24n1b's."""
    return re.compile(rf"gke-{re.escape(name)}-[0-9a-f]{{8}}-node")


def kubeconfig_path(name: str, kube_dir: str | None = None) -> str:
    """The run's dedicated kubeconfig, where gke.default_spec (and run606.sh's KCFG) put it."""
    return gke.default_spec(name, kubeconfig_dir=kube_dir).kubeconfig


def _last(url) -> str:
    return str(url or "").rstrip("/").rsplit("/", 1)[-1]


def _desc(item: dict) -> dict:
    d = item.get("description")
    if isinstance(d, dict):
        return d
    try:
        got = json.loads(d or "")
    except (TypeError, ValueError):
        return {}
    return got if isinstance(got, dict) else {}


def where(item: dict) -> tuple[str, str | None]:
    """("zone", z) / ("region", r) / ("global", None): where the item lives, from its own URLs."""
    if item.get("zone"):
        return "zone", _last(item["zone"])
    if item.get("region"):
        return "region", _last(item["region"])
    return "global", None


def list_command(kind: str, project: str) -> list[str]:
    """ONE project-wide list of `kind`, unfiltered: every zone and region (a bench run may be in any),
    and no --filter, which gcloud may apply client-side and answer [] with rc 0 (bench.gcevm's
    SELECTION). The selection is exact and made here."""
    return ["gcloud", "compute", kind, "list", "--project", project, "--format", "json"]


# Each kind's delete, spelled out: bench.vm606 derives the orchestrator SA's roles from the gcloud argv in the
# code (vm606.scan, CALL_ROLES), so every delete the sweep can make is one it reads by name
DELETE_ARGV = {
    "forwarding-rules": ["gcloud", "compute", "forwarding-rules", "delete"],
    "target-pools": ["gcloud", "compute", "target-pools", "delete"],
    "backend-services": ["gcloud", "compute", "backend-services", "delete"],
    "health-checks": ["gcloud", "compute", "health-checks", "delete"],
    "http-health-checks": ["gcloud", "compute", "http-health-checks", "delete"],
    "firewall-rules": ["gcloud", "compute", "firewall-rules", "delete"],
    "addresses": ["gcloud", "compute", "addresses", "delete"],
    "instances": ["gcloud", "compute", "instances", "delete"],
    "disks": ["gcloud", "compute", "disks", "delete"],
}


def delete_command(kind: str, names: Iterable[str], loc: tuple[str, str | None], project: str) -> list[str]:
    scope, at = loc
    flag = (["--zone", at] if scope == "zone" else ["--region", at] if scope == "region"
            else ["--global"] if kind in GLOBAL_FLAG_KINDS else [])
    return [*DELETE_ARGV[kind], *sorted(set(names)), *flag, "--project", project, "--quiet"]


# ─── what is this cluster's ─────────────────────────────────────────────────

def labels_name_this_cluster(labels: dict | None, name: str) -> bool:
    """GKE's name label names `name` and the labels are a bench cluster's (gke.assert_deletable: the
    bench name prefix, not forbidden, every bench label, the TTL label)."""
    lab = labels or {}
    if lab.get(gke.GKE_DISK_CLUSTER_NAME) != name:
        return False
    try:
        gke.assert_deletable({"name": name, "resourceLabels": lab})
    except gke.NotDeletable:
        return False
    return True


def tags_are_this_clusters(tags: Iterable[str] | None, name: str) -> list[str]:
    """The item's target tags when EVERY one is this cluster's node tag (a rule that also targets
    anything else is not GKE's for this cluster); [] otherwise."""
    tags = list(tags or [])
    pat = node_tag_pattern(name)
    return tags if tags and all(pat.fullmatch(t) for t in tags) else []


@dataclasses.dataclass
class Identity:
    """What identifies one bench cluster's leftovers: its name, and what was recorded from it (the
    teardown record) or learned from what GKE labelled or named for it."""
    name: str
    cluster_ids: set = dataclasses.field(default_factory=set)       # base32, GKE's disk id labels
    lb_names: dict = dataclasses.field(default_factory=dict)        # a<uid32> -> where it is known from
    recorded_lb: set = dataclasses.field(default_factory=set)       # of those, recorded from its Services
    cluster_uids: set = dataclasses.field(default_factory=set)      # the k8s cluster uid (health checks)
    node_tags: set = dataclasses.field(default_factory=set)
    id_recorded: bool = False                                       # the teardown record gave its id

    def __post_init__(self):
        gke._check_name(self.name)          # the refusal guard: bench prefix, never a forbidden name

    def learn(self, listed: dict) -> None:
        """Identifiers GKE wrote for THIS cluster, read from its own firewall rules and disks."""
        for fw in listed.get("firewall-rules") or []:
            tags = tags_are_this_clusters(fw.get("targetTags"), self.name)
            if not tags:
                continue
            self.node_tags.update(tags)
            n = str(fw.get("name") or "")
            m = _FW_LB.fullmatch(n) or _HC_FW_LB.fullmatch(n)
            if m:
                self.lb_names.setdefault(m.group(1), f"named by this cluster's firewall rule {n}")
            m = _HC_FW_NODES.fullmatch(n)
            if m and _desc(fw).get(CLUSTER_UID_KEY, m.group(1)) == m.group(1):
                self.cluster_uids.add(m.group(1))
        # the id from a disk GKE labelled with this cluster's name AND an id; never over a recorded id (a disk
        # of an earlier cluster of the same name carries that one's)
        for d in [] if self.id_recorded else listed.get("disks") or []:
            lab = d.get("labels") or {}
            if labels_name_this_cluster(lab, self.name):
                self.cluster_ids.update(lab[k] for k in gke.GKE_DISK_CLUSTER_ID_KEYS if lab.get(k))

    def as_record(self) -> dict:
        return {"cluster": self.name, "cluster_ids": sorted(self.cluster_ids),
                "lb_names": dict(sorted(self.lb_names.items())), "cluster_uids": sorted(self.cluster_uids),
                "node_tags": sorted(self.node_tags)}


def _disk_why(d: dict, ident: Identity) -> str | None:
    lab = d.get("labels") or {}
    named = lab.get(gke.GKE_DISK_CLUSTER_NAME)
    ids = {lab[k] for k in gke.GKE_DISK_CLUSTER_ID_KEYS if lab.get(k)}
    if named not in (None, ident.name):
        return None                          # GKE names another cluster: never ours
    if ids & ident.cluster_ids:
        return f"GKE's id label carries this cluster's id ({sorted(ids & ident.cluster_ids)[0]})"
    if ids and ident.cluster_ids:
        return None                          # an id, not this cluster's (an earlier cluster of the same name)
    if labels_name_this_cluster(lab, ident.name):
        return "GKE's labels name this cluster and carry the bench labels"
    return None


def why_ours(kind: str, item: dict, ident: Identity) -> str | None:
    """Why `item` (one row of `kind`'s list) is this cluster's, or None: it is not, or not provably."""
    n = str(item.get("name") or "")
    if kind == "firewall-rules":
        tags = tags_are_this_clusters(item.get("targetTags"), ident.name)
        if tags and (n.startswith("k8s") or any(n.startswith(t[:-len("node")]) for t in tags)):
            return f"targets only this cluster's nodes ({tags[0]})"
        m = _FW_LB.fullmatch(n) or _HC_FW_LB.fullmatch(n)
        if m and m.group(1) in ident.recorded_lb:
            return f"GKE's rule for load balancer {m.group(1)} ({ident.lb_names[m.group(1)]})"
        return None
    if kind in ("forwarding-rules", "target-pools", "backend-services", "addresses"):
        return f"load balancer {n}: {ident.lb_names[n]}" if n in ident.lb_names else None
    if kind in ("health-checks", "http-health-checks"):
        if n in ident.lb_names:
            return f"load balancer {n}: {ident.lb_names[n]}"
        for u in ident.cluster_uids:
            if n == f"k8s-{u}-node":
                return f"the nodes' shared check of this cluster (uid {u}, from its health-check firewall rule)"
        return None
    if kind == "instances":
        return "GKE's labels name this cluster and carry the bench labels" \
            if labels_name_this_cluster(item.get("labels"), ident.name) else None
    if kind == "disks":
        return _disk_why(item, ident)
    raise ValueError(f"unknown kind {kind!r}")


def blocker(kind: str, item: dict) -> str | None:
    """Why an item of this cluster's cannot be deleted now, or None."""
    if kind in IN_USE_KINDS and item.get("users"):
        return "in use by " + ", ".join(_last(u) for u in item["users"])
    return None


@dataclasses.dataclass(frozen=True)
class Found:
    kind: str
    name: str
    loc: tuple
    run: str
    why: str
    blocked: str | None

    def line(self) -> str:
        at = f"{self.loc[0]} {self.loc[1]}" if self.loc[1] else "global"
        return (f"{self.kind[:-1]} {self.name} ({at}) of {self.run}: {self.why}"
                + (f"; NOT deletable now: {self.blocked}" if self.blocked else ""))

    def as_record(self) -> dict:
        return {"kind": self.kind, "name": self.name, "where": "/".join(x for x in self.loc if x),
                "run": self.run, "why": self.why, "blocked": self.blocked}


def select(listed: dict, idents: list[Identity]) -> list[Found]:
    out: dict = {}
    for kind in KINDS:
        for item in listed.get(kind) or []:
            for ident in idents:
                why = why_ours(kind, item, ident)
                if why:
                    f = Found(kind, str(item.get("name")), where(item), ident.name, why, blocker(kind, item))
                    out.setdefault((kind, f.name, f.loc), f)
                    break
    return list(out.values())


# ─── reading and deleting ───────────────────────────────────────────────────

class _Calls:
    """Every gcloud call of one sweep, under ONE hard deadline: a call is not started once it has passed
    (it answers gke.GCLOUD_TIMED_OUT, a failed call, never an empty answer), and each runs at most what is
    left of it."""

    def __init__(self, budget_s: float, clock: Callable[[], float], log: Callable[[str], None],
                 sleep: Callable[[float], None] = time.sleep):
        self.clock, self.log, self.sleep = clock, log, sleep
        self.deadline = clock() + budget_s

    def left(self) -> float:
        return self.deadline - self.clock()

    def run_for_list_clusters(self, argv, *, dry_run=False, log=None, stderr_out=None):
        left = self.left()
        if left <= 0:
            return gke.GCLOUD_TIMED_OUT, ""
        try:
            return gke.execute(argv, dry_run=dry_run, log=lambda _m: None, stderr_out=stderr_out, timeout=left)
        except gke.subprocess.TimeoutExpired:
            return gke.GCLOUD_TIMED_OUT, ""

    def __call__(self, argv: list[str], **_kw) -> tuple[int, str]:
        return self.run_for_list_clusters(argv)

    def wait(self, seconds: float) -> bool:
        """Sleep `seconds`, or what is left of the budget; False when nothing is left."""
        left = self.left()
        if left <= 0:
            return False
        self.sleep(min(seconds, left))
        return True


def read_list(kind: str, project: str, call) -> tuple[list | None, str]:
    """(the items, "") or (None, why the list is not known): a non-zero exit (a partial error among
    them, gke.COMPUTE_LIST_ENV), a timeout, or an answer that is not a JSON list."""
    rc, out = call(list_command(kind, project))
    got = gke._json(out) if rc == 0 else None
    if not isinstance(got, list):
        return None, (f"gcloud compute {kind} list " + (f"failed (rc={rc})" if rc else "answered no JSON list")
                      + ": whether anything of it is left is unknown")
    return got, ""


def list_all(project: str, call) -> tuple[dict, dict]:
    listed, failed = {}, {}
    for kind in KINDS:
        listed[kind], why = read_list(kind, project, call)
        if listed[kind] is None:
            failed[kind] = why
    return listed, failed


def delete_found(found: list[Found], project: str, call, log: Callable[[str], None]) -> list[dict]:
    """One delete per kind and location, in KINDS order. The exit code is recorded, never trusted:
    the next list says what is gone."""
    calls = []
    for kind in KINDS:
        groups: dict = {}
        for f in found:
            if f.kind == kind and not f.blocked:
                groups.setdefault(f.loc, []).append(f)
        for loc, fs in sorted(groups.items(), key=lambda x: (x[0][0], x[0][1] or "")):
            argv = delete_command(kind, [f.name for f in fs], loc, project)
            log(f"sweep: deleting {len(fs)} {kind}: " + "; ".join(f.line() for f in fs))
            rc, _ = call(argv)
            calls.append({"argv": argv[1:4] + [f.name for f in fs], "rc": rc})
    return calls


def cluster_names(project: str, calls: _Calls) -> tuple[set | None, str]:
    clusters, why = gke.list_clusters(project, run=calls.run_for_list_clusters)
    if clusters is None:
        return None, why
    return {str(c.get("name")) for c in clusters}, ""


# ─── the sweep ──────────────────────────────────────────────────────────────

def _remove_kubeconfigs(paths: list[str], *, yes: bool, log: Callable[[str], None]) -> tuple[list[dict], list[str]]:
    out, problems = [], []
    for p in paths:
        existed = os.path.lexists(p)
        removed = False
        if existed and yes:
            try:
                os.remove(p)
            except FileNotFoundError:
                pass                    # another sweep (the pair's other arm) removed it first: it is gone
            except OSError as e:
                problems.append(f"the kubeconfig {p} could not be removed ({e.strerror})")
            removed = not os.path.lexists(p)
            if removed:
                log(f"sweep: removed the kubeconfig {p}")
        elif existed:
            log(f"sweep: would remove the kubeconfig {p}")
        out.append({"path": p, "existed": existed, "removed": removed})
    return out, problems


def _run(idents_for: Callable[[dict, dict], tuple[list[Identity], list[str], list[str]]], *, project: str,
         yes: bool, calls: _Calls, log: Callable[[str], None]) -> dict:
    """List -> select -> delete -> list again, up to MAX_ROUNDS deletes, then the verifying list.
    `idents_for(listed, failed)` names the clusters whose leftovers these are (it may refuse: no
    identities, a problem)."""
    rec: dict = {"deleted_calls": [], "rounds": 0}
    idents: list[Identity] | None = None
    problems: list[str] = []
    kube: list[str] = []
    first: list[Found] | None = None
    found: list[Found] = []
    failed: dict = {}
    for rnd in range(MAX_ROUNDS + 1):
        listed, failed = list_all(project, calls)
        if idents is None:
            idents, problems, kube = idents_for(listed, failed)
            if not idents:
                break
        for ident in idents:
            ident.learn(listed)
        found = select(listed, idents)
        if first is None:
            first = found
        todo = [f for f in found if not f.blocked]
        if not yes or not todo or rnd == MAX_ROUNDS:
            break
        rec["deleted_calls"] += delete_found(todo, project, calls, log)
        rec["rounds"] = rnd + 1
        # a delete GCE is still carrying out lists the item for a while: wait, then list again
        if not calls.wait(ROUND_WAIT_S):
            listed, failed = list_all(project, calls)       # past the budget: every list answers "unknown"
            found = select(listed, idents)
            break
    first = first or []
    gone = {(f.kind, f.name, f.loc) for f in first} - {(f.kind, f.name, f.loc) for f in found} if yes else set()
    rec.update({
        "identities": [i.as_record() for i in idents or []],
        "found": [f.as_record() for f in first],
        # found by the first list, not by the last one (deleted by this sweep, or gone meanwhile)
        "gone": [f.as_record() for f in first if (f.kind, f.name, f.loc) in gone],
        "remaining": [f.as_record() for f in found],
        "unknown": [{"kind": k, "why": w} for k, w in sorted(failed.items())],
    })
    kubeconfigs, kproblems = _remove_kubeconfigs(kube, yes=yes, log=log)
    rec["kubeconfigs"] = kubeconfigs
    problems = problems + kproblems
    if yes:
        problems += [f"still there after the sweep: {f.line()}" for f in found]
    problems += [f"{k}: {w}" for k, w in sorted(failed.items())]
    rec["problems"] = problems
    if not yes:
        for f in found:
            log(f"sweep: would delete {f.line()}")
        rec["outcome"] = "dry run (nothing deleted)" + (f": {len(found)} item(s) would be deleted" if found else
                                                        ": nothing of it listed")
    elif problems:
        rec["outcome"] = "LEFTOVERS REMAIN or UNKNOWN"
    else:
        rec["outcome"] = (f"clean: every list answered and none selects anything of "
                          f"{', '.join(i.name for i in idents or []) or 'an expired run'}"
                          + (f"; {len(rec['gone'])} found and now gone" if rec["gone"] else ""))
    return rec


def sweep_run(name: str, *, project: str, yes: bool, record_in: dict | None = None, kubeconfig: str | None = None,
              budget_s: float = DEFAULT_BUDGET_S, clock: Callable[[], float] = time.monotonic,
              sleep: Callable[[float], None] = time.sleep, log: Callable[[str], None] = print) -> tuple[int, dict]:
    """Sweep what is left of the bench cluster `name` (exit code, record). `record_in`: gke-down's
    teardown record (its lb_services' load-balancer names, its cluster_id_b32), when there is one."""
    try:
        ident = Identity(name)
    except gke.NotDeletable as e:
        return EXIT_REFUSED, {"mode": "run", "cluster": name, "outcome": f"refused: {e}", "problems": [str(e)]}
    rec_in = record_in or {}
    for s in rec_in.get("lb_services") or []:
        a = s.get("address")
        if isinstance(a, str) and LB_NAME.fullmatch(a):
            ident.lb_names[a] = f"recorded from this cluster's Service {s.get('service')}"
            ident.recorded_lb.add(a)
    if rec_in.get("cluster_id_b32"):
        ident.cluster_ids.add(rec_in["cluster_id_b32"])
        ident.id_recorded = True
    kube = [kubeconfig or kubeconfig_path(name)]
    calls = _Calls(budget_s, clock, log, sleep)
    present, why = cluster_names(project, calls)
    base = {"mode": "run", "cluster": name, "project": project, "yes": yes,
            "teardown_record": bool(rec_in)}
    live = related(name, present) if present is not None else []
    if present is None or live:
        why = (f"the project's clusters could not be listed ({why})" if present is None
               else f"a cluster named {name} still exists" if name in live
               else f"listed cluster(s) {', '.join(live)} start with {name} or begin it: refusing a name a live "
                    f"cluster's could be mistaken for")
        # the kubeconfig goes whatever happens: its last use (gke-down's release) is over
        kubeconfigs, kproblems = _remove_kubeconfigs(kube, yes=yes, log=log)
        return (EXIT_LEFT if present is None else EXIT_CLUSTER_PRESENT), \
            dict(base, outcome=f"NOT swept: {why}", kubeconfigs=kubeconfigs,
                 problems=[f"NOT swept: {why}; nothing of it was deleted"] + kproblems)

    def idents_for(_listed, _failed):
        return [ident], [], kube

    rec = dict(base, **_run(idents_for, project=project, yes=yes, calls=calls, log=log))
    return (EXIT_LEFT if rec["problems"] else EXIT_CLEAN), rec


def _ttl(labels: dict | None) -> int | None:
    try:
        return int((labels or {}).get(gke.TTL_LABEL, ""))
    except ValueError:
        return None


def expired_names(listed: dict) -> dict[str, list[int]]:
    """Every snowplow-bench-* name found on the leftovers (a firewall rule's node tag; a node's or a
    disk's GKE name label passing assert_deletable), with the ttl-expires of each labelled leftover of it."""
    names: dict[str, list[int]] = {}

    def add(n: str, ttl: int | None = None):
        try:
            gke._check_name(n)
        except gke.NotDeletable:
            return
        names.setdefault(n, [])
        if ttl is not None:
            names[n].append(ttl)

    for fw in listed.get("firewall-rules") or []:
        for t in fw.get("targetTags") or []:
            m = _ANY_NODE_TAG.fullmatch(str(t))
            if m:
                add(m.group(1))
    for kind in ("instances", "disks"):
        for item in listed.get(kind) or []:
            lab = item.get("labels") or {}
            n = lab.get(gke.GKE_DISK_CLUSTER_NAME)
            if isinstance(n, str) and labels_name_this_cluster(lab, n):
                add(n, _ttl(lab))
    return names


def related(name: str, present: Iterable[str]) -> list[str]:
    """The listed clusters `name` could be mistaken for: itself, one whose name starts with it (the run's
    sha-suffixed cluster, for its sha-less name), or one whose name it starts with. Both --run and --expired
    leave a name with any such cluster listed: a defence in depth beside the exact node-tag match. Only bench
    clusters count: a bench name begins with gke.BENCH_NAME_PREFIX, so a cluster of another name (`snowplow`,
    krateo-057) can only be a prefix of it, and nothing the sweep selects is its (every match is exact)."""
    bench = (p for p in present if p.startswith(gke.BENCH_NAME_PREFIX))
    return sorted(p for p in bench if p.startswith(name) or name.startswith(p))


def kubeconfig_names_project(path: str, name: str, project: str) -> bool:
    """Every context of the kubeconfig at `path` is gke_<project>_<location>_<name> (get-credentials' form):
    only its context names are read."""
    import yaml
    try:
        with open(path) as fh:
            doc = yaml.safe_load(fh)
    except (OSError, yaml.YAMLError):
        return False
    ctxs = [str((c or {}).get("name") or "") for c in (doc or {}).get("contexts") or []] if isinstance(doc, dict) else []
    pat = re.compile(rf"gke_{re.escape(project)}_[a-z0-9-]+_{re.escape(name)}")
    return bool(ctxs) and all(pat.fullmatch(c) for c in ctxs)


def sweep_expired(*, project: str, yes: bool, kube_dir: str | None = None, now: float | None = None,
                  budget_s: float = DEFAULT_BUDGET_S, clock: Callable[[], float] = time.monotonic,
                  sleep: Callable[[float], None] = time.sleep, log: Callable[[str], None] = print) -> tuple[int, dict]:
    """Sweep the leftovers of every bench run whose cluster is gone and past its TTL (module doc)."""
    now = time.time() if now is None else now
    kdir = kube_dir or os.path.expanduser(gke.KUBECONFIG_DIR)
    calls = _Calls(budget_s, clock, log, sleep)
    state: dict = {}

    def idents_for(listed, failed):
        try:
            files = sorted(os.listdir(kdir))
        except FileNotFoundError:
            files = []
        cands = expired_names(listed)
        # AFTER the lists: a cluster created meanwhile is in this list, so its resources are never a dead run's
        present, why = cluster_names(project, calls)
        if present is None:
            state["refused"] = f"the project's clusters could not be listed ({why}): no run is known to be gone"
            return [], [state["refused"] + "; nothing was deleted"], []
        state["live"] = {n: related(n, present) for n in sorted(cands) if related(n, present)}
        gone = [n for n in sorted(cands) if n not in state["live"]]
        state["not_expired"] = [n for n in gone if any(t >= now for t in cands[n])]
        state["ttl_unknown"] = [n for n in gone if not cands[n]]
        runs = [n for n in gone if n not in state["not_expired"] and n not in state["ttl_unknown"]]
        state["runs"] = runs
        if not runs:
            log("sweep: no expired bench run's leftovers listed")
        keep = set(state["live"]) | set(state["not_expired"]) | set(state["ttl_unknown"])
        kube = []
        for f in files:
            n = f[:-len(".kubeconfig")] if f.endswith(".kubeconfig") else None
            try:
                gke._check_name(n or "")
            except gke.NotDeletable:
                continue
            path = os.path.join(kdir, f)
            if n not in keep and not related(n, present) and kubeconfig_names_project(path, n, project):
                kube.append(path)
        return [Identity(n) for n in runs], [], kube

    rec = _run(idents_for, project=project, yes=yes, calls=calls, log=log)
    rec = dict({"mode": "expired", "project": project, "yes": yes, "kubeconfig_dir": kdir}, **state, **rec)
    if state.get("refused") and yes:
        rec["outcome"] = "NOT swept: " + state["refused"]
    return (EXIT_LEFT if rec["problems"] else EXIT_CLEAN), rec


def print_only(*, mode: str, name: str | None, project: str, kubeconfig: str | None,
               log: Callable[[str], None] = print) -> dict:
    """What the sweep would call, and nothing called (run606's dry pass)."""
    log(f"DRY-RUN: {' '.join(gke.all_clusters_command(project))}")
    for kind in KINDS:
        log(f"DRY-RUN: {' '.join(list_command(kind, project))}")
    log(f"DRY-RUN: (select {'the leftovers of ' + name if name else 'every expired bench run'} by its exact "
        f"identifiers; delete them with gcloud compute <kind> delete; list again)")
    if kubeconfig:
        log(f"DRY-RUN: rm {kubeconfig}")
    return {"mode": mode, "cluster": name, "project": project, "outcome": "print only (no cloud call)",
            "problems": []}


def _write(path: str | None, rec: dict, *, key: str | None) -> None:
    if not path:
        return
    doc = rec
    if key:
        try:
            with open(path) as fh:
                cur = json.load(fh)
        except (OSError, ValueError):
            cur = None
        doc = dict(cur if isinstance(cur, dict) else {}, **{key: rec})
    try:
        with open(path, "w") as fh:
            json.dump(doc, fh, indent=1)
            fh.write("\n")
    except OSError as e:
        sys.stderr.write(f"sweep: the record could not be written to {path} ({e.strerror})\n")


def main(argv: list[str] | None = None) -> int:
    import argparse
    p = argparse.ArgumentParser(prog="python -m bench.sweep", description=__doc__.split("\n\n")[0])
    what = p.add_mutually_exclusive_group(required=True)
    what.add_argument("--run", metavar="NAME", help=f"the bench cluster ({gke.BENCH_NAME_PREFIX}*) whose leftovers "
                                                     f"are swept; its cluster must be gone")
    what.add_argument("--expired", action="store_true",
                      help="every bench run whose cluster is gone and past its TTL")
    p.add_argument("--project", default=gke.DEFAULT_PROJECT)
    p.add_argument("--record", default=None,
                   help="--run: gke-down's teardown record (JSON), read for the recorded load-balancer names and "
                        "cluster id, and given the sweep's own record under 'sweep'; --expired: the record's path")
    p.add_argument("--kubeconfig", default=None, help="--run: the run's kubeconfig (default: where gke-up wrote it)")
    p.add_argument("--kubeconfig-dir", default=None, help="--expired: where the bench's kubeconfigs are")
    p.add_argument("--budget-s", type=float, default=DEFAULT_BUDGET_S, help="bound of every gcloud call together")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--yes", action="store_true", help="delete (default: list and say what would be deleted)")
    mode.add_argument("--print-only", action="store_true", help="make no cloud call: print what would be called")
    a = p.parse_args(argv)
    err = lambda m: sys.stderr.write(m + "\n")  # noqa: E731
    if a.run is not None:
        try:
            gke._check_name(a.run)          # the refusal guard, before anything is read or printed
        except gke.NotDeletable as e:
            err(f"{SWEEP_FAILED} for {a.run}: refused: {e}")
            return EXIT_REFUSED
    run_mode = a.run is not None
    if not run_mode and not a.expired:
        err(f"{SWEEP_FAILED}: neither --run NAME nor --expired")      # argparse requires one: never a fallthrough
        return EXIT_REFUSED
    if a.print_only:
        kube = (a.kubeconfig or kubeconfig_path(a.run)) if run_mode else None
        rec = print_only(mode="run" if run_mode else "expired", name=a.run, project=a.project, kubeconfig=kube)
        _write(a.record, rec, key="sweep" if run_mode else None)
        return EXIT_CLEAN
    if run_mode:
        rec_in = None
        if a.record:
            try:
                with open(a.record) as fh:
                    rec_in = json.load(fh)
            except (OSError, ValueError):
                err(f"sweep: no teardown record at {a.record}: {a.run}'s leftovers are selected by GKE's names and "
                    f"labels only")
        rc, rec = sweep_run(a.run, project=a.project, yes=a.yes, record_in=rec_in if isinstance(rec_in, dict) else None,
                            kubeconfig=a.kubeconfig, budget_s=a.budget_s)
        _write(a.record, rec, key="sweep")
        who = a.run
    else:
        rc, rec = sweep_expired(project=a.project, yes=a.yes, kube_dir=a.kubeconfig_dir, budget_s=a.budget_s)
        _write(a.record, rec, key=None)
        who = "expired bench runs"
    for prob in rec.get("problems") or []:
        err(f"{SWEEP_FAILED} for {who}: {prob}")
    print(f"sweep ({who}): {rec.get('outcome')}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
