"""Run 24: the CPU platform of every node a run measured on. Report only: evaluate shows it as
INFO lines with the verdict, and the paired verdict per arm; nothing judges it.

Spot nodes (owner, 2026-12-19): the same two readings also carry each node's identity, its Node
object's uid and its kernel's boot ID (status.nodeInfo.bootID, new on every boot of the VM), and
whether it is Ready. evaluate JUDGES those (`restart_check`, environment.node_restarts, given
--nodes): a node GCE reclaimed (a Spot preemption: the VM is stopped, then started again by its
instance group, or replaced) or that restarted for any other reason (auto-repair, a host error) between
the `up` reading and the `collect` one comes back with a new boot ID, a new uid, a new name, or is
not Ready yet; its pods restarted cold and the load it carried was lost, so the run is INVALID by
environment, naming the node. Why this signal and not GCE's `compute.instances.preempted`
operations: it is the effect that voids the run whatever reclaimed or restarted the node, the `up`
reading is its own positive control (every node listed, each with a boot ID: an empty or partial
reading is undecided, never "no restart"), and it reads only the cluster's own API, which both
readings already call. An empty filtered operations list has no such control (it reads the same
whether nothing was preempted or the filter or the listing missed it). A reading that is missing or
could not be taken makes the check undecided: INVALID too, never a PASS.

    python3 -m bench.nodes read --phase up|collect --project P --out OUT/cluster-shape-nodes.jsonl \\
        [--timeout-s 300] -- kubectl ...

Run 23's profile analysis found the load generator's node ran 11 % faster on one cluster than on
the other, on the same machine type: a GCE machine type is a family of CPU platforms, and no run
recorded which one each node got. Each reading (run606 takes one after gke-up, `up`, and one at
collect, `collect`: a node GKE replaced in between shows) records, per node:

  from `kubectl get nodes -o json`: the node's name, its GKE node pool
      (cloud.google.com/gke-nodepool: default-pool = the platform pool, snowplow, loadgen), the
      bench pool label, its zone and machine type labels;
  from `gcloud compute instances describe <node> --zone <zone>` (a GKE node is the GCE instance of
      its name): the instance's cpuPlatform (what GCE placed it on, e.g. "Intel Cascade Lake") and
      minCpuPlatform. The describe's output is projected to those fields only
      (--format json(name,zone,machineType,cpuPlatform,minCpuPlatform)): an instance's metadata and
      service account never leave gcloud.

A node whose describe fails, or that no kubectl reading lists, reads UNKNOWN with why (the error
code only, never gcloud's text: it names the operator's account; bench/identity.py). One record
per reading is appended to the file (kind node_platforms); run606's evaluate step reads every
cluster-shape*.jsonl, so the file is in the run's evidence as the cluster's shape is.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time

from bench import identity
from bench.sampler import Runner

UNKNOWN = "UNKNOWN"
KIND = "node_platforms"
POOL_LABEL = "cloud.google.com/gke-nodepool"
BENCH_POOL_LABEL = "bench.krateo.io/pool"
ZONE_LABEL = "topology.kubernetes.io/zone"
TYPE_LABEL = "node.kubernetes.io/instance-type"
DESCRIBE_FIELDS = "json(name,zone,machineType,cpuPlatform,minCpuPlatform,scheduling.provisioningModel)"
PHASES = ("up", "collect")
RESTART_CHECK = "environment.node_restarts"
IDENTITY = ["uid", "boot_id", "ready"]
EXIT_NOT_AS_ASKED = 3        # read --expect-cluster: the reading is not the asked nodes, all Ready
BY_ENV = "INVALID by environment: "                  # bench/clusterops.py's words, the same verdict
UNDECIDED = "INVALID by environment (undecided): "


def describe_command(project: str, zone: str, name: str) -> list[str]:
    return ["gcloud", "compute", "instances", "describe", name, "--project", project, "--zone", zone,
            "--format", DESCRIBE_FIELDS]


def _last(path) -> str | None:
    return path.rsplit("/", 1)[-1] if isinstance(path, str) and path else None


def node_rows(nodes: dict | None) -> list[dict]:
    """What kubectl says of each node: name, pool, zone, machine type (labels only)."""
    out = []
    for n in (nodes or {}).get("items") or []:
        md = n.get("metadata") or {}
        lb = md.get("labels") or {}
        st = n.get("status") or {}
        ready = next((c.get("status") for c in st.get("conditions") or [] if c.get("type") == "Ready"), None)
        out.append({"node": md.get("name"), "pool": lb.get(POOL_LABEL), "bench_pool": lb.get(BENCH_POOL_LABEL),
                    "zone": lb.get(ZONE_LABEL), "machine_type": lb.get(TYPE_LABEL),
                    # the node's identity (restart_check): its object, its boot, whether it is Ready
                    "uid": md.get("uid"), "boot_id": (st.get("nodeInfo") or {}).get("bootID") or None,
                    "ready": ready == "True"})
    return sorted(out, key=lambda r: (str(r["pool"]), str(r["node"])))


def platform(describe: dict | None, why: str | None) -> dict:
    """One instance's platform from its (projected) describe, or why it is UNKNOWN."""
    if not isinstance(describe, dict) or not describe.get("cpuPlatform"):
        return {"cpu_platform": UNKNOWN, "min_cpu_platform": None,
                "why": why or "the describe answered no cpuPlatform"}
    return {"cpu_platform": describe["cpuPlatform"], "min_cpu_platform": describe.get("minCpuPlatform"),
            "instance_machine_type": _last(describe.get("machineType")),
            # SPOT / STANDARD, as GCE has the instance (INFO; gke-up judges the pools' config.spot)
            "provisioning_model": (describe.get("scheduling") or {}).get("provisioningModel")}


def reading(phase: str, nodes: dict | None, describes: dict[str, tuple[dict | None, str | None]],
            *, nodes_why: str | None = None, t: float | None = None) -> dict:
    """One record: `describes` maps a node name to (its describe, or None, and why)."""
    # identity: this bench records each node's uid, boot ID and Ready, and its evaluate judges them (restart_check);
    # bench/reevaluate.py decides from it that a run dir is judged so
    rec = {"kind": KIND, "phase": phase, "t": time.time() if t is None else t, "identity": IDENTITY}
    if nodes is None:
        return {**rec, "state": UNKNOWN, "why": nodes_why or "the nodes were not read", "nodes": []}
    rows = []
    for r in node_rows(nodes):
        d, why = describes.get(r["node"], (None, "not described"))
        rows.append({**r, **platform(d, why)})
    return {**rec, "state": "read" if rows else UNKNOWN, "nodes": rows,
            **({} if rows else {"why": "kubectl listed no node"})}


def _run_json(runner: Runner, argv: list[str], deadline: float, what: str) -> tuple[dict | None, str | None]:
    left = math.ceil(deadline - time.monotonic())
    if left < 1:
        return None, f"{what} was not sent: the reading's bound was spent"
    rc, out, err, timed_out = runner.run(argv, left)
    if timed_out:
        return None, f"{what} did not answer within {left} s"
    if rc != 0:
        return None, f"{what} exit {rc}: {identity.error_summary(err.decode(errors='replace'))}"
    try:
        doc = json.loads(out)
    except ValueError:
        return None, f"{what}'s answer is not JSON"
    return (doc, None) if isinstance(doc, dict) else (None, f"{what}'s answer is not a JSON object")


# the node list is tried again after a failure that left time in the bound (a refused connection, a 5xx): a
# reading that could not be taken makes the run's node check undecided, so INVALID (restart_check)
LIST_ATTEMPTS = 3
LIST_PAUSE_S = 5.0


def read_live(phase: str, kubectl: list[str], project: str, timeout_s: float, runner: Runner | None = None,
              sleep=time.sleep) -> dict:
    """The reading: one kubectl list (up to LIST_ATTEMPTS while the bound lasts), one gcloud describe per node, all
    under ONE bound."""
    runner = runner or Runner()
    deadline = time.monotonic() + timeout_s
    nodes, why = None, "kubectl get nodes was not sent"
    for attempt in range(LIST_ATTEMPTS):
        if attempt:
            if deadline - time.monotonic() < LIST_PAUSE_S + 1:
                break
            sleep(LIST_PAUSE_S)
        left = max(1, math.ceil(deadline - time.monotonic()))
        nodes, why = _run_json(runner, kubectl + [f"--request-timeout={left}s", "get", "nodes", "-o", "json"],
                               deadline, "kubectl get nodes")
        if nodes is not None:
            break
        why = f"{why} (attempt {attempt + 1} of {LIST_ATTEMPTS})"
    describes = {}
    for r in node_rows(nodes):
        if not (r["node"] and r["zone"]):
            describes[r["node"]] = (None, "the node names no zone label: its instance cannot be described")
            continue
        describes[r["node"]] = _run_json(runner, describe_command(project, r["zone"], r["node"]), deadline,
                                         "gcloud compute instances describe")
    return reading(phase, nodes, describes, nodes_why=why)


def reading_line(rec: dict) -> str:
    if rec.get("state") != "read":
        return f"node CPU platforms ({rec.get('phase')}): UNKNOWN ({rec.get('why')})"
    by: dict[str, list[str]] = {}
    for n in rec["nodes"]:
        plat = n["cpu_platform"] if n["cpu_platform"] != UNKNOWN else f"UNKNOWN ({n.get('why')})"
        by.setdefault(str(n["pool"]), []).append(f"{n['node']} {plat} ({n['machine_type']}, {n['zone']})")
    return f"node CPU platforms ({rec['phase']}): " + "; ".join(f"{p}: " + ", ".join(v) for p, v in sorted(by.items()))


def report(recs: list[dict]) -> dict:
    """evaluate's nodes_report_only: every reading's line, and which node changed platform (or
    appeared, or went) between them. INFO only."""
    rs = sorted((r for r in recs if r.get("kind") == KIND), key=lambda r: r.get("t") or 0)
    if not rs:
        why = "no node_platforms record: the run recorded no reading (a run before run 24)"
        return {"result": "INFO", "state": UNKNOWN, "why": why, "lines": [f"INFO node CPU platforms: UNKNOWN ({why})"]}
    lines = ["INFO " + reading_line(r) for r in rs]
    by_pool: dict[str, list[str]] = {}
    for n in rs[-1].get("nodes") or []:
        by_pool.setdefault(str(n.get("pool")), []).append(n.get("cpu_platform"))
    changed = []
    if len(rs) > 1:
        first = {n["node"]: n.get("cpu_platform") for n in rs[0].get("nodes") or []}
        last = {n["node"]: n.get("cpu_platform") for n in rs[-1].get("nodes") or []}
        changed = sorted(k for k in set(first) | set(last) if first.get(k) != last.get(k))
        if changed and rs[0].get("state") == rs[-1].get("state") == "read":
            lines.append("INFO node CPU platforms changed between the readings: " + ", ".join(
                f"{k} {first.get(k, '(absent)')} -> {last.get(k, '(absent)')}" for k in changed))
    known = [r for r in rs if r.get("state") == "read"]
    return {"result": "INFO", "state": "read" if known else UNKNOWN, "readings": rs, "by_pool": by_pool,
            "changed": changed, "lines": lines}


def _identity(rec: dict) -> tuple[dict[str, dict], list[str]]:
    """{node name: its row} of a reading, and the nodes whose identity it does not hold (no uid or boot ID)."""
    rows = {str(n.get("node")): n for n in rec.get("nodes") or []}
    return rows, sorted(k for k, n in rows.items() if not (n.get("uid") and n.get("boot_id")))


def _node_said(n: dict) -> str:
    return f"{n.get('node')} ({n.get('pool')})"


def restart_check(recs: list[dict], path: str | None = None) -> dict:
    """evaluate's environment.node_restarts (module doc): every node of the `up` reading is in the `collect` one with
    the same uid and boot ID, Ready, and no other node is: PASS. A node gone, new, recreated, rebooted or not Ready:
    FAIL, INVALID by environment, each named. No `up` or `collect` reading, one not taken, or one that holds a node
    without its identity: FAIL, undecided."""
    base = {"check": RESTART_CHECK, "bar": "every node of the up reading is in the collect reading with the same uid "
                                           "and boot ID, Ready, and no other node is (nothing preempted, "
                                           "rebooted or replaced)"}
    rs = sorted((r for r in recs if r.get("kind") == KIND), key=lambda r: r.get("t") or 0)
    up = next((r for r in rs if r.get("phase") == "up"), None)
    end = next((r for r in reversed(rs) if r.get("phase") == "collect"), None)
    where = f" ({path})" if path else ""
    for ph, r in (("up", up), ("collect", end)):
        if r is None:
            return dict(base, value=None, result="FAIL",
                        why=UNDECIDED + f"the run has no {ph} reading of its nodes{where}: whether a node was "
                                        f"preempted or restarted during the run is unknown")
        if r.get("state") != "read":
            return dict(base, value=None, result="FAIL",
                        why=UNDECIDED + f"the {ph} reading of the nodes was not taken ({r.get('why')}): whether a "
                                        f"node was preempted or restarted during the run is unknown")
    first, no_id0 = _identity(up)
    last, no_id1 = _identity(end)
    if no_id0 or no_id1:
        return dict(base, value=None, result="FAIL",
                    why=UNDECIDED + "node(s) without a uid or boot ID in the "
                                    + "; ".join(f"{ph} reading: {', '.join(ns)}" for ph, ns in
                                                (("up", no_id0), ("collect", no_id1)) if ns)
                                    + ": whether they were preempted or restarted is unknown")
    found = []
    for k in sorted(set(first) - set(last)):
        found.append(f"{_node_said(first[k])} is gone (in the up reading, not at collect)")
    for k in sorted(set(last) - set(first)):
        found.append(f"{_node_said(last[k])} is new (at collect, not in the up reading: a replacement)")
    for k in sorted(set(first) & set(last)):
        a, b = first[k], last[k]
        if a["uid"] != b["uid"]:
            found.append(f"{_node_said(b)} was recreated (Node uid {a['uid']} -> {b['uid']})")
        elif a["boot_id"] != b["boot_id"]:
            found.append(f"{_node_said(b)} rebooted (boot ID {a['boot_id']} -> {b['boot_id']})")
        if b.get("ready") is not True:
            found.append(f"{_node_said(b)} is not Ready at collect")
    if found:
        return dict(base, value=found, result="FAIL",
                    why=BY_ENV + "a node was preempted (Spot) or restarted during the run, so the pods on it "
                                 "restarted cold and the load it carried was lost: " + "; ".join(found))
    return dict(base, value=len(first), result="PASS")


def up_problems(rec: dict, expect: dict[str, int]) -> list[str]:
    """What is wrong with the `up` reading against the cluster gke-up asked for (`expect`: node pool -> nodes): the
    reading not taken, a pool with another number of nodes, a pool not asked for, a node not Ready. [] = the nodes are
    exactly the asked ones, all Ready: the baseline every later reading is compared with (restart_check) is whole."""
    if rec.get("state") != "read":
        return [f"the nodes were not read ({rec.get('why')})"]
    got: dict[str, int] = {}
    for n in rec.get("nodes") or []:
        got[str(n.get("pool"))] = got.get(str(n.get("pool")), 0) + 1
    out = [f"node pool {p}: {got.get(p, 0)} node(s) listed, {k} asked" for p, k in sorted(expect.items())
           if got.get(p, 0) != k]
    out += [f"node pool {p}: {k} node(s) listed, a pool not asked for" for p, k in sorted(got.items()) if p not in expect]
    out += [f"{_node_said(n)} is not Ready" for n in rec.get("nodes") or [] if n.get("ready") is not True]
    return out


def asked_pools(name: str, project: str, zone: str) -> dict[str, int]:
    """node pool -> nodes, as gke-up creates the cluster `name` (bench/gke.py default_spec: count x node locations)."""
    from bench import gke
    spec = gke.default_spec(name, project=project, zone=zone)
    locs = len(gke.node_locations(spec))
    return {p.name: p.count * locs for p in (spec.platform_pool, *spec.extra_pools)}


def restart_check_file(path: str | None) -> dict:
    """restart_check over a records file (run606's cluster-shape-nodes.jsonl); one that cannot be read holds no
    reading."""
    recs = []
    try:
        with open(path or "") as fh:
            recs = [json.loads(ln) for ln in fh if ln.strip()]
    except (OSError, ValueError):
        recs = []
    return restart_check([r for r in recs if isinstance(r, dict)], path)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else list(argv)
    kubectl = []
    if "--" in argv:
        i = argv.index("--")
        argv, kubectl = argv[:i], argv[i + 1:]
    ap = argparse.ArgumentParser(prog="nodes")
    sub = ap.add_subparsers(dest="cmd", required=True)
    rd = sub.add_parser("read", help="one reading of every node's CPU platform (-- kubectl ...)")
    rd.add_argument("--phase", required=True, choices=PHASES)
    rd.add_argument("--project", required=True)
    rd.add_argument("--out", required=True, help="appended: one node_platforms record per reading")
    rd.add_argument("--timeout-s", type=float, default=300.0, help="the reading's ONE bound: every read together")
    rd.add_argument("--expect-cluster", default=None,
                    help="the run's cluster: the reading must list exactly the nodes gke-up asked for per pool, all "
                         "Ready, or the command exits 3 (run606's up reading: the baseline of the node check)")
    rd.add_argument("--zone", default=None, help="with --expect-cluster: the cluster's node zone")
    rp = sub.add_parser("report", help="evaluate's report-only section of a records file, as JSON")
    rp.add_argument("file")
    a = ap.parse_args(argv)
    if a.cmd == "report":
        recs = []
        try:
            with open(a.file) as fh:
                recs = [json.loads(ln) for ln in fh if ln.strip()]
        except (OSError, ValueError):
            pass
        print(json.dumps(report(recs), indent=1))
        return 0
    if not kubectl:
        ap.error("read: the kubectl command goes after --")
    rec = read_live(a.phase, kubectl, a.project, a.timeout_s)
    with open(a.out, "a") as fh:
        fh.write(json.dumps(rec, sort_keys=True) + "\n")
    print(reading_line(rec))
    if a.expect_cluster:
        bad = up_problems(rec, asked_pools(a.expect_cluster, a.project, a.zone))
        if bad:
            print(f"the nodes are not the ones the run asked for, all Ready: {'; '.join(bad)}", file=sys.stderr)
            return EXIT_NOT_AS_ASKED
    return 0


if __name__ == "__main__":
    sys.exit(main())
