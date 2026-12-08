"""#1781: what it costs snowplow when the portal re-fetches a live widget every 1000 ms instead of every 5000 ms.

The portal re-fetches a widget whose key keeps changing at most once per window (REFRESH_THROTTLE_MS, today
5000 ms; the candidate is 1000 ms). This module is the operator side of the workload: the PLAN (cells, arms,
the parameters a run records), the FIXTURES the workload seeds (its own namespaces, seeded only by the
refetch step), and the JUDGE that turns the driver's stream (bench/load606.py `refetch`) and kubectl top into
a verdict. The driver is `load606.run_refetch`.

THE MODEL (frontend owner, ui/src/hooks/refreshSse.ts at 1.8.189; relayed, not verified here): the window is per
widget; a frame on key K reaches every widget armed on K; no window open = enqueue the GET and open a window,
window open = mark pending; a window that ends with a pending frame enqueues one trailing GET and opens a new
window, so a continuously-changing key gives one GET per window per widget; MAX_INFLIGHT_REFETCH = 6 per TAB
across all widgets, one FIFO queue per tab that dedups and never skips; the window timer starts at ENQUEUE.
Reconnect revalidation is out of scope: the arms hold their streams open, and a stream that drops inside a
measured span makes that arm INVALID.

A CELL is one key kind x one share of a tab's widgets on continuously-changing keys. Kinds: `shared` (an
identity-independent key: a pure L1 hit) and `list100` / `list1000` / `list5000` (a list of N items, served
through each identity class's RBAC-filtered view). A cell runs four ARMS in the order A B B A (window 5000,
1000, 1000, 5000).

VALIDITY is the load having been APPLIED, never the result. An arm is valid when its object writes ran at the
target rate with none failed, snowplow's own /refreshes stream delivered at least 1/window frames per changing
widget per second (frames arriving proves the load was offered), no stream dropped, snowplow did not restart,
the load generator kept its schedule, and every answer was the right body class. The RESULT is never invalid:
the achieved refetch rate, the queue depth and the queue wait are reported per cell, because a refetch rate
below 1/window is exactly what "1000 ms stops being free" looks like (the per-tab cap queues).

THE RESULT. Per cell and per series (widget GET latency, frame-to-answer wait, snowplow CPU, snowplow heap):
B / A against A's own noise, by the paired customer-latency gate's method (bench/custlat.py: half-sample sd of
A over 10 s blocks, the one-sided normal quantile at FAMILY_ALPHA / number of judged cells, A1 against A2 as
the between-run term). No new rule: custlat._cell is called as it is. A cell whose B is past the bar on any
series has departed; the first such cell, in the order of the plan (share ascending, then key kind), is where
1000 ms stops being free.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import math
import re
import statistics
import sys
from statistics import NormalDist

from bench import custlat, rbac_model
from bench.load606 import THRESHOLDS, call_path

SCHEMA = "refetch_window/1"
WINDOWS_MS = (5000, 1000)            # A, B
ARM_ORDER = (0, 1, 1, 0)             # indexes of WINDOWS_MS: A B B A
CAP = 6                              # MAX_INFLIGHT_REFETCH per tab (frontend owner, 1.8.189, relayed)
SHARES = (0.1, 0.4)                  # of a tab's widgets on continuously-changing keys (lead ruling)
WIDGETS_PER_TAB = 10
KINDS = ("shared", "list100", "list1000", "list5000")
LIST_SIZES = {"list100": 100, "list1000": 1000, "list5000": 5000}
RA_NS = "bench-rf"
SHARED_NS = "bench-rf-shared"
LIST_NS = {k: f"bench-rf-{n}" for k, n in LIST_SIZES.items()}
CHANGING_MAX = 4                     # the largest share (0.4) x WIDGETS_PER_TAB
QUIET = WIDGETS_PER_TAB - 1          # the most quiet widgets a tab holds (share 0.1 = one changing)
WRITE_RATE_PER_TARGET = 2.0          # object writes/s on each changing key's object: above 1/s, so a 1000 ms
                                     # window always has a trailing frame pending
SPAN_S = 300.0
WARM_S = 90.0
LABEL = "app: scaletest-refetch"
MARKER_ANNOTATION = "snowplow-bench/refetch-marker"
WRITER_SA = ("refetch606", "bench-loadgen")
WIDEN_BAR = 0.05                     # achieved write rate within 5 % of target
# Wall-time allowances (assumptions, stated in the PR; the first paid run replaces them with measured ones):
LOGIN_S = 120.0                      # one cell's 1000-user login burst
LOAD_S = 90.0                        # an arm's first load of every tab + opening the streams
CLOSE_S = 30.0                       # an arm's close of every stream
FIXTURE_CHUNK = 1000                 # ConfigMaps per applied file


# What one driver process can carry (bench_get.py, the CPU of one driver GET of a list5000 answer, 185 KB of JSON,
# measured against an in-process server on a laptop: 1.44-1.50 ms; the figure includes that server's own side, so
# it is an upper bound). A Python process runs on one core (the GIL), and its stream reader threads and its
# schedule need part of it, so a process is budgeted half a core.
GET_CPU_MS = 1.5
PROC_CORE_BUDGET = 0.5
NODE_HEADROOM = 1.5                  # the loadgen node's CPU must be this many times the work, plus SYSTEM_CPUS
SYSTEM_CPUS = 1
LIST5000_BODY_BYTES = 185_074        # 5000 items of {name, v} as the fixture's RESTAction filters them


def load_requirements(users: int, shares=SHARES, windows_ms=WINDOWS_MS) -> dict:
    """What the WORST cell asks of the load generator, from the plan alone: every changing widget of every tab
    refetches once per window, so requests/s = changing widgets per tab x tabs / the shortest window. The
    worst cell is list5000 x 40 % x 1000 ms: 4 x 1000 / 1 s = 4000 GET/s of ~185 KB each (740 MB/s decoded). One
    driver process carries ~PROC_CORE_BUDGET / GET_CPU_MS = ~330 of them, so the Job is sharded: `shards`
    processes, and the node they run on needs `node_cpus` allocatable CPUs."""
    window_s = min(windows_ms) / 1000.0
    changing = max(max(1, round(sh * WIDGETS_PER_TAB)) for sh in shares)
    rps = changing * users / window_s
    cores = rps * GET_CPU_MS / 1000.0
    shards = min(users, max(1, math.ceil(cores / PROC_CORE_BUDGET)))
    return {"worst_cell": f"list5000@{max(shares):g} at {int(min(windows_ms))} ms", "requests_per_s": round(rps),
            "bytes_per_s_decoded": round(rps * LIST5000_BODY_BYTES), "cpu_cores_of_work": round(cores, 2),
            "per_process_cpu_budget": PROC_CORE_BUDGET, "shards": shards, "requests_per_s_per_shard": round(rps / shards),
            "node_cpus": math.ceil(cores * NODE_HEADROOM) + SYSTEM_CPUS,
            "basis": {"get_cpu_ms": GET_CPU_MS, "body_bytes": LIST5000_BODY_BYTES, "headroom": NODE_HEADROOM}}


def machine_cpus(machine_type: str) -> int | None:
    """vCPUs of a GCE machine type named like n2-standard-16 (the trailing number); None when it names none."""
    m = re.search(r"-(\d+)$", machine_type or "")
    return int(m.group(1)) if m else None


def plan(*, span_s: float = SPAN_S, warm_s: float = WARM_S, cap: int = CAP, users: int = 1000,
         write_rate: float = WRITE_RATE_PER_TARGET, shares=SHARES, windows_ms=WINDOWS_MS,
         shards: int | None = None) -> dict:
    """The run's plan, as the driver takes it and the verdict records it: every parameter the run used."""
    ras = {"shared": [f"rf-shared-{i}" for i in range(1, CHANGING_MAX + 1)]}
    ras.update({k: [f"rf-{k}-{i}" for i in range(1, CHANGING_MAX + 1)] for k in LIST_SIZES})
    targets = {"shared": [[SHARED_NS, f"live-{i}"] for i in range(1, CHANGING_MAX + 1)]}
    targets.update({k: [[LIST_NS[k], "item-0000"]] for k in LIST_SIZES})
    return {"schema": SCHEMA, "kinds": list(KINDS), "shares": list(shares), "widgets_per_tab": WIDGETS_PER_TAB,
            "windows_ms": list(windows_ms), "arm_order": list(ARM_ORDER), "cap": cap,
            "span_s": span_s, "warm_s": warm_s, "write_rate_per_target": write_rate,
            "users": users, "shards": shards or load_requirements(users, shares, windows_ms)["shards"],
            # the absolute slot of an arm: first load, writes + warm-up, span, close (every shard keeps it)
            "load_s": LOAD_S, "close_s": CLOSE_S, "login_s": LOGIN_S,
            "ra_namespace": RA_NS, "ras": ras, "quiet": [f"rf-quiet-{i}" for i in range(1, QUIET + 1)],
            "targets": targets, "expected_items": {"shared": 1, **LIST_SIZES},
            "model_source": "frontend owner, ui/src/hooks/refreshSse.ts at 1.8.189 (relayed, not verified)"}


# The SMOKE stage (Diego's ruling): the refetch step's first action on the real cluster, before any measured cell.
# One small cell on the identity-independent key: a few users, one changing widget, both windows (A then B), a short
# span. A mechanics check (login, real writes, frames, the observer's CPU, every shard on schedule, body class,
# the seeded fixture), not a measurement: it is judged by evaluate_smoke, never by the knee statistics and never
# against the 1000-answer floor.
SMOKE_USERS = 20
SMOKE_WARM_S = 20.0
SMOKE_SPAN_S = 60.0
SMOKE_LOGIN_S = 60.0
SMOKE_LOAD_S = 45.0
SMOKE_CLOSE_S = 15.0
SMOKE_KINDS = ("shared",)            # the load cell's key kind (its list views are read separately, below)
SMOKE_ARM_ORDER = (0, 1)             # 5000 then 1000: both windows, once each
SMOKE_EXIT_CODE = 70                 # run606.sh's exit when the smoke fails: distinct from every other failure


VIEW_CLASSES = 3                     # identity classes whose list views the smoke reads back (deterministic, recorded)
VIEW_POPULATION = 1000               # the population the classes are drawn from: the real run's users ...
VIEW_NAMESPACES = 50                 # ... and namespaces (run606's USERS / NAMESPACES defaults)


def view_sample(users: int = VIEW_POPULATION, namespaces: int = VIEW_NAMESPACES, n: int = VIEW_CLASSES) -> list[dict]:
    """The identity classes the smoke reads each list kind as, chosen the same way every time from the real
    population (rbac_model): the largest class, the smallest class that is not the admins', and the platform
    admins' class (ties go to the lowest user index). Each is read as its lowest-numbered user. Returns
    [{user, class, groups}], `class` a short hash of the group set (no group or user name is recorded in the
    verdict beyond the user's index). Exactly `n` DISTINCT classes or it raises: a population in which two of the
    three coincide is refused loudly, never filled in silently."""
    m = rbac_model.bench_model(users, namespaces)
    members: dict[tuple, list[int]] = {}
    for i in range(1, users + 1):
        members.setdefault(tuple(sorted(rbac_model.user_groups(i, m))), []).append(i)
    first = {k: v[0] for k, v in members.items()}
    order = sorted(members, key=lambda k: first[k])
    plain = [k for k in order if rbac_model.ADMIN_GROUP not in k]
    admin = [k for k in order if rbac_model.ADMIN_GROUP in k]
    if not plain or not admin:
        raise ValueError("the sample needs both admin and non-admin classes in the population")
    picks = [max(plain, key=lambda k: (len(members[k]), -first[k])),
             min(plain, key=lambda k: (len(members[k]), first[k])), admin[0]]
    if len(set(picks)) != n:
        raise ValueError(f"the sample's largest, smallest and admin classes are not {n} distinct classes "
                         f"({len(set(picks))}): refusing to sample fewer")
    return [{"user": first[k], "class": hashlib.sha1("|".join(k).encode()).hexdigest()[:8], "groups": list(k)}
            for k in picks]


def expected_view(groups, kind: str, expected_items: dict) -> int:
    """How many ConfigMaps a class's filtered list view must carry: the fixture namespaces are readable by the
    portal's base group only, so a class holding it sees every object, and one that does not sees none."""
    return int(expected_items[kind]) if rbac_model.BASE_GROUP in groups else 0


def fixture_counts(scale: float = 1.0) -> dict:
    """ConfigMaps each fixture namespace must hold once seeded."""
    out: dict = {}
    for ns, _ in configmap_objects(scale):
        out[ns] = out.get(ns, 0) + 1
    return out


def smoke_plan(shards: int, users: int = SMOKE_USERS, scale: float = 1.0) -> dict:
    """The smoke's plan: the real shard count (so the sharded Job is exercised live), the smallest cell for the
    load, and the correctness reads for every list kind (`views`) and every fixture namespace (`fixture_counts`)."""
    if not 1 <= shards <= users:
        raise ValueError("the smoke needs 1 <= shards <= users")
    q = plan(span_s=SMOKE_SPAN_S, warm_s=SMOKE_WARM_S, users=users, shards=shards, shares=(0.1,))
    if scale != 1.0:
        q = plan_scaled(q, scale)
    q.update(smoke=True, kinds=list(SMOKE_KINDS), arm_order=list(SMOKE_ARM_ORDER), load_s=SMOKE_LOAD_S,
             close_s=SMOKE_CLOSE_S, login_s=SMOKE_LOGIN_S, fixture_counts=fixture_counts(scale))
    q["views"] = [{"user": v["user"], "class": v["class"],
                   "expected": {k: expected_view(v["groups"], k, q["expected_items"]) for k in LIST_SIZES}}
                  for v in view_sample()]
    # the exact set the smoke's output must hold: every (class, list kind) pair once, nothing else
    q["views_sampled"] = {"classes": len(q["views"]),
                          "pairs": sorted([v["class"], k] for v in q["views"] for k in LIST_SIZES)}
    return q


def wall_time_s(p: dict) -> dict:
    """The whole step's wall time at the plan's parameters (login and load allowances are assumptions)."""
    cells = len(p["kinds"]) * len(p["shares"])
    arm = p.get("load_s", LOAD_S) + p["warm_s"] + p["span_s"] + p.get("close_s", CLOSE_S)
    cell = p.get("login_s", LOGIN_S) + len(p["arm_order"]) * arm
    return {"cells": cells, "arms_per_cell": len(p["arm_order"]), "arm_s": arm, "cell_s": cell,
            "total_s": cells * cell, "total_h": round(cells * cell / 3600, 2),
            "allowances_s": {"login_per_cell": p.get("login_s", LOGIN_S), "first_load_per_arm": p.get("load_s", LOAD_S),
                             "close_per_arm": p.get("close_s", CLOSE_S)}}


# ─── fixtures: seeded only by the refetch step, in namespaces of their own ──────────────────────────────────

def _filter_one(stage: str = "cm") -> str:
    return (f'[{{name: .{stage}.metadata.name, v: (.{stage}.metadata.annotations["{MARKER_ANNOTATION}"] // "")}}]')


def _filter_list(stage: str = "cm") -> str:
    return (f'[.{stage}.items[] | {{name: .metadata.name, v: (.metadata.annotations["{MARKER_ANNOTATION}"] // "")}}]')


def _ra(name: str, path: str, jq: str) -> str:
    return f"""\
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata:
  name: {name}
  namespace: {RA_NS}
  labels:
    {LABEL}
spec:
  api:
  - name: cm
    path: "{path}"
    filter: '{jq}'
"""


def restactions_yaml() -> str:
    docs = []
    for i in range(1, CHANGING_MAX + 1):
        docs.append(_ra(f"rf-shared-{i}", f"/api/v1/namespaces/{SHARED_NS}/configmaps/live-{i}", _filter_one()))
        for k in LIST_SIZES:
            docs.append(_ra(f"rf-{k}-{i}", f"/api/v1/namespaces/{LIST_NS[k]}/configmaps", _filter_list()))
    for i in range(1, QUIET + 1):
        docs.append(_ra(f"rf-quiet-{i}", f"/api/v1/namespaces/{SHARED_NS}/configmaps/quiet-{i}", _filter_one()))
    return "---\n".join(docs)


def namespaces_rbac_yaml() -> str:
    """The workload's namespaces, a Role + RoleBinding in each that lets the portal's base group (every user)
    read ConfigMaps (or, in RA_NS, the RESTActions), and the writer's Role: it may get and patch ConfigMaps
    in those namespaces only."""
    nss = [SHARED_NS, *LIST_NS.values()]
    docs = []
    for ns in [RA_NS, *nss]:
        docs.append(f"apiVersion: v1\nkind: Namespace\nmetadata:\n  name: {ns}\n  labels:\n    {LABEL}\n")
    for ns in nss:
        docs.append(f"""\
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: bench-rf-reader
  namespace: {ns}
  labels:
    {LABEL}
rules:
- apiGroups: [""]
  resources: ["configmaps"]
  verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: bench-rf-reader
  namespace: {ns}
  labels:
    {LABEL}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: bench-rf-reader
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: Group
  name: {rbac_model.BASE_GROUP}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: bench-rf-writer
  namespace: {ns}
  labels:
    {LABEL}
rules:
- apiGroups: [""]
  resources: ["configmaps"]
  verbs: ["get", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: bench-rf-writer
  namespace: {ns}
  labels:
    {LABEL}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: bench-rf-writer
subjects:
- kind: ServiceAccount
  name: {WRITER_SA[0]}
  namespace: {WRITER_SA[1]}
""")
    docs.append(f"""\
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: bench-rf-reader
  namespace: {RA_NS}
  labels:
    {LABEL}
rules:
- apiGroups: ["templates.krateo.io"]
  resources: ["restactions"]
  verbs: ["get", "list"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: bench-rf-reader
  namespace: {RA_NS}
  labels:
    {LABEL}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: bench-rf-reader
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: Group
  name: {rbac_model.BASE_GROUP}
""")
    return "---\n".join(docs)


def configmap_objects(scale: float = 1.0) -> list[tuple[str, str]]:
    """(namespace, name) of every ConfigMap the workload seeds. `scale` shrinks the list sizes for a
    rehearsal (the plan's expected item counts shrink with it: see plan_scaled)."""
    out = [(SHARED_NS, f"live-{i}") for i in range(1, CHANGING_MAX + 1)]
    out += [(SHARED_NS, f"quiet-{i}") for i in range(1, QUIET + 1)]
    for k, n in LIST_SIZES.items():
        out += [(LIST_NS[k], f"item-{j:04d}") for j in range(max(1, int(n * scale)))]
    return out


def configmaps_yaml(objs: list[tuple[str, str]]) -> str:
    return "---\n".join(
        f"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {n}\n  namespace: {ns}\n  labels:\n    {LABEL}\ndata:\n  k: \"{n}\"\n"
        for ns, n in objs)


def plan_scaled(p: dict, scale: float) -> dict:
    """A rehearsal's plan: list sizes x scale (the seeding and the expected counts agree)."""
    q = json.loads(json.dumps(p))
    q["expected_items"] = {k: (v if k == "shared" else max(1, int(v * scale))) for k, v in p["expected_items"].items()}
    q["scale"] = scale
    return q


def seed_files(out_dir: str, scale: float = 1.0) -> list[str]:
    """Write the seeding as files, in the order they are applied: namespaces + RBAC, RESTActions, then
    the ConfigMaps in chunks. Returns their paths (the shell applies each in turn)."""
    import os
    os.makedirs(out_dir, exist_ok=True)
    files = []
    for name, text in (("00-namespaces-rbac.yaml", namespaces_rbac_yaml()), ("01-restactions.yaml", restactions_yaml())):
        path = os.path.join(out_dir, name)
        open(path, "w").write(text)
        files.append(path)
    objs = configmap_objects(scale)
    for i in range(0, len(objs), FIXTURE_CHUNK):
        path = os.path.join(out_dir, f"cm-{i // FIXTURE_CHUNK:03d}.yaml")
        open(path, "w").write(configmaps_yaml(objs[i:i + FIXTURE_CHUNK]))
        files.append(path)
    return files


# ─── the judge ───────────────────────────────────────────────────────────────────────────────────────────────

SERIES = ("get_ms", "done_ms", "cpu_m", "heap_mb")
METRICS = {"get_ms": ("p50_ms", "p99_ms"), "done_ms": ("p50_ms", "p99_ms"), "cpu_m": ("p50_ms",),
           "heap_mb": ("p50_ms",)}                      # custlat names the percentile; cpu/heap are medians
BLOCK_S_BY_SERIES = {"get_ms": None, "done_ms": None, "cpu_m": 60.0, "heap_mb": None}   # kubectl top: ~15 s apart
TOP_MIN_SAMPLES = 4
_TEST_FLOOR = os.environ.get("BENCH_TEST_REFETCH_MIN_SAMPLES")
MIN_REFETCH_SAMPLES = int(_TEST_FLOOR) if _TEST_FLOOR else 1000   # a p99 over fewer answers than this says nothing
if _TEST_FLOOR:   # a reduced-scale rehearsal's seam: loud, recorded in the verdict, set by nothing in the kit
    print(f"[refetchwindow] WARNING: BENCH_TEST_REFETCH_MIN_SAMPLES is set ({_TEST_FLOOR}): the minimum-answer floor is "
          "the TEST SEAM's, not the real run's 1000", file=sys.stderr)
MEM_MIN_SAMPLES = 4


def _chk(name: str, ok: bool, value, bar: str) -> dict:
    return {"check": name, "ok": bool(ok), "value": value, "bar": bar}


def _top_series(tops: list[dict]) -> list[tuple[float, float]]:
    """(t, snowplow millicores summed over its pods) per sample of the observer's `top` segment that answered:
    the SAME in-cluster source the measure step's CPU comes from (observe606 -> bench.sampler -> top.jsonl,
    read by custlat.cpu_per_phase), never a kubectl run on the operator machine."""
    out = []
    for t in tops:
        if t.get("kind") != "top":        # the observer's `top` segment, as custlat.cpu_per_phase reads it
            continue
        if t.get("t") is None or t.get("failed"):
            continue
        ms = [int(m.group(2)) for m in custlat._TOP_CPU.finditer(t.get("raw") or "")]
        if ms:
            out.append((float(t["t"]), float(sum(ms))))
    return out


def merge_shards(recs: list[dict]) -> tuple[list[dict], dict]:
    """One `rf_arm_end` per arm from every shard's: tabs, frames, refetches and first-load counters add up, the
    worst of the schedule figures wins, the writer shard's record is the base (it alone writes and samples),
    and `shards_seen` / `late_s` say whether every shard was there and on time. Also the distinct keys each
    changing widget had across ALL shards: {arm: {widget: set(hash)}}."""
    by: dict[str, list[dict]] = {}
    for r in recs:
        if r.get("kind") == "rf_arm_end":
            by.setdefault(r["arm"], []).append(r)
    keys: dict[str, dict[str, set]] = {}
    for r in recs:
        if r.get("kind") == "rf_load":
            for w, ks in (r.get("distinct_keys_changing") or {}).items():
                keys.setdefault(r["arm"], {}).setdefault(w, set()).update(ks if isinstance(ks, list) else [])
    out = []
    for arm, es in by.items():
        base = dict(next((e for e in es if e.get("writer", True)), es[0]))
        n_ch = base["changing_per_tab"]
        base["tabs"] = sum(e["tabs"] for e in es)
        base["changing_frames"] = sum(e["changing_frames"] for e in es)
        base["frames_per_changing_widget_s"] = round(
            base["changing_frames"] / max(1e-9, base["tabs"] * n_ch * base["span_s_measured"]), 4)
        base["load"] = {k: sum((e.get("load") or {}).get(k, 0) for e in es)
                        for k in ("gets", "errors", "no_key", "body_mismatch", "body_checked")}
        base["hub"] = {k: sum((e.get("hub") or {}).get(k, 0) for e in es) for k in base["hub"]}
        base["stream_drops_in_span"] = sum(e.get("stream_drops_in_span") or 0 for e in es)
        for k in ("queue_max_depth", "queued_max_sampled", "tick_lag_p95_ms", "tick_lag_max_ms", "driver_cpu_cores"):
            base[k] = max((e.get(k) or 0) for e in es)
        base["late_s"] = max((e.get("late_s") or 0) for e in es)
        base["shards_seen"] = len({e.get("shard", 0) for e in es})
        base["shards_expected"] = es[0].get("shards", 1)
        out.append(base)
    return out, keys


def arm_report(end: dict, recs: list[dict], top: list[tuple[float, float]], restarts_ok: bool | None,
               keys: dict | None = None, users: int | None = None, smoke: bool = False) -> dict:
    """One arm: the validity checks and the result figures, from the driver's own records."""
    arm, t0, t1 = end["arm"], end["t0"], end["t1"]
    span = max(1e-9, end["span_s_measured"])
    window_s = end["window_ms"] / 1000.0
    st = [r for r in recs if r.get("arm") == arm and r.get("kind") == "push_refetch"
          and r.get("t_done") is not None and t0 <= r["t_done"] <= t1]
    ok_rf = [r for r in st if r.get("status") == 200]
    mem = [r for r in recs if r.get("arm") == arm and r.get("kind") == "mem" and r.get("span")
           and r.get("heap_inuse_mb") is not None and t0 <= r["t"] <= t1]
    cpu = [(t, v) for t, v in top if t0 <= t <= t1]
    ch = end.get("churn") or {}
    target = ch.get("target_rate") or 0
    load = end.get("load") or {}
    keys = {w: len(ks) for w, ks in ((keys or {}).get(arm) or {}).items()}
    shared = end["cell"].startswith("shared@")
    checks = [
        _chk("writes_at_target", target > 0 and abs((ch.get("achieved_rate") or 0) - target) <= WIDEN_BAR * target
             and ch.get("failed") == 0, {"achieved": ch.get("achieved_rate"), "target": target, "failed": ch.get("failed")},
             f"achieved within {int(WIDEN_BAR * 100)} % of target, 0 failed"),
        _chk("frames_offered", end["frames_per_changing_widget_s"] >= 1.0 / window_s,
             end["frames_per_changing_widget_s"], f">= {round(1.0 / window_s, 4)} frames/s per changing widget (1/window)"),
        _chk("window_as_run", (end.get("hub_config") or {}).get("window_ms") == end["window_ms"]
             and (end.get("hub_config") or {}).get("max_inflight_per_tab") == end["cap"], end.get("hub_config"),
             "the hub ran this arm's window and cap (the label is not the evidence)"),
        _chk("every_shard_present_and_on_time", end.get("shards_seen", 1) == end.get("shards_expected", 1)
             and (end.get("late_s") or 0) <= 0, {"seen": end.get("shards_seen", 1), "expected": end.get("shards_expected", 1),
                                                 "late_s": end.get("late_s")},
             "every shard reported, and each had every tab armed before the writes began"),
        _chk("every_tab_present", users is None or end["tabs"] == users, {"tabs": end["tabs"], "users": users},
             "== the plan's users"),
        _chk("no_stream_drop", end.get("stream_drops_in_span") == 0, end.get("stream_drops_in_span"), "== 0"),
        _chk("no_snowplow_restart", restarts_ok is True, restarts_ok, "pod restarts unchanged over the step"),
        _chk("loadgen_on_schedule", end["tick_lag_p95_ms"] <= THRESHOLDS["max_sched_lag_p95_ms"],
             end["tick_lag_p95_ms"], f"<= {THRESHOLDS['max_sched_lag_p95_ms']} ms (the bench's own driver bar)"),
        _chk("right_body_class", load.get("errors") == 0 and load.get("no_key") == 0
             and load.get("body_mismatch") == 0 and (load.get("body_checked") or 0) > 0, load,
             "every first load 200 with a key; every changing widget's body the expected item count"),
        _chk("key_kind_as_declared", bool(keys) and (all(v == 1 for v in keys.values()) if shared
                                                      else all(v >= 1 for v in keys.values())),
             keys, "shared: one key across all users; lists: one per identity class"),
        (_chk("smoke_mechanics_ran", len(ok_rf) >= 1 and len(mem) >= 1 and len(cpu) >= 1,
              {"refetches": len(ok_rf), "mem_samples": len(mem), "observer_cpu_samples": len(cpu)},
              "SMOKE MODE: >= 1 answered refetch, >= 1 heap sample and >= 1 sample from the stage's observer in the span "
              "(the 1000-answer floor does not apply to a mechanics check)")
         if smoke else
         _chk("measured_something", len(ok_rf) >= MIN_REFETCH_SAMPLES and len(mem) >= MEM_MIN_SAMPLES and len(cpu) >= TOP_MIN_SAMPLES,
              {"refetches": len(ok_rf), "mem_samples": len(mem), "top_samples": len(cpu)},
              f"refetches >= {MIN_REFETCH_SAMPLES}, >= {MEM_MIN_SAMPLES} heap and >= {TOP_MIN_SAMPLES} CPU samples in the span")),
    ]
    refetches = end["hub"]["refetches"]
    width = max(1, end["tabs"] * end["changing_per_tab"])
    return {
        "arm": arm, "pos": end["pos"], "window_ms": end["window_ms"], "valid": all(c["ok"] for c in checks),
        "checks": checks,
        "result": {                    # reported, never judged invalid: a shortfall IS the finding
            "refetch_per_changing_widget_s": round(refetches / (width * span), 4),
            "refetch_target_per_widget_s": round(1.0 / window_s, 4),
            "errors_in_span": len(st) - len(ok_rf),
            "queue_wait_ms": {"p50": _r(custlat._pct([r["start_lag_ms"] for r in ok_rf], 50)),
                              "p99": _r(custlat._pct([r["start_lag_ms"] for r in ok_rf], 99))},
            "get_ms": {"p50": _r(custlat._pct([r["wall_ms"] for r in ok_rf], 50)),
                       "p99": _r(custlat._pct([r["wall_ms"] for r in ok_rf], 99))},
            "frame_to_answer_ms": {"p50": _r(custlat._pct([r["done_ms"] for r in ok_rf], 50)),
                                   "p99": _r(custlat._pct([r["done_ms"] for r in ok_rf], 99))},
            "queue_depth_max": end.get("queue_max_depth"), "queued_max_sampled": end.get("queued_max_sampled"),
            "queue_deduped": end["hub"].get("queue_deduped"),
            "cpu_seconds": _r(statistics.fmean(v for _, v in cpu) / 1000.0 * span) if cpu else None,
            "heap_inuse_mb_median": _r(statistics.median(r["heap_inuse_mb"] for r in mem)) if mem else None,
            "sys_mb_end_not_judged": end.get("sys_mb_end"),
            "driver_cpu_cores": end.get("driver_cpu_cores"),
        },
        "_series": {"get_ms": [(r["t_done"], r["wall_ms"]) for r in ok_rf],
                    "done_ms": [(r["t_done"], r["done_ms"]) for r in ok_rf],
                    "cpu_m": cpu, "heap_mb": [(r["t"], r["heap_inuse_mb"]) for r in mem]},
        "_t0": t0, "_span": span}


def _r(x):
    return None if x is None else round(x, 2)


def _stack(arms: list[dict], series: str) -> list[tuple[float, float]]:
    """Arms of one window laid end to end on a synthetic clock (each arm's own time kept inside its slot), so
    custlat's blocks pair adjacent blocks of the SAME arm sequence: both halves keep the time profile."""
    out, off = [], 0.0
    for a in arms:
        out += [(off + (t - a["_t0"]), v) for t, v in a["_series"][series]]
        off += a["_span"]
    return out


def _stat_block(cs: list[tuple[float, float]], metrics: tuple[str, ...], block_s: float | None) -> dict:
    wins: list = []
    b = custlat.blocks(cs, wins, block_s=block_s).get(custlat.STEADY) or []
    if not b:
        return {}
    return {"n": sum(len(v) for v, _ in b), "seconds": round(sum(s for _, s in b), 1), "blocks": len(b),
            **{m: (round(x, 3) if (x := custlat._stat(b, m)) is not None else None) for m in metrics},
            "half_sd": {m: (round(s, 4) if (s := custlat.half_sd(b, m)) is not None else None) for m in metrics}}


def cell_verdict(cell: str, arms: list[dict], z: float | None, *, n_judged: int,
                 windows: tuple = WINDOWS_MS) -> dict:
    """B / A for one cell over every series, by custlat._cell. `arms` in A B B A order."""
    by = {}
    for a in arms:
        by.setdefault(a["window_ms"], []).append(a)
    wa, wb = windows                      # A, B: the plan's own windows (a rehearsal runs shorter ones)
    A, B = by.get(wa, []), by.get(wb, [])
    out = {"cell": cell, "valid": all(a["valid"] for a in arms) and len(A) == 2 and len(B) == 2,
           "invalid_reasons": [f"{a['arm']}: {c['check']} {c['value']} (bar {c['bar']})"
                               for a in arms for c in a["checks"] if not c["ok"]],
           "arms": [{k: v for k, v in a.items() if not k.startswith("_") and k != "checks"} | {
               "failed_checks": [c["check"] for c in a["checks"] if not c["ok"]]} for a in arms]}
    if not out["valid"]:
        out["status"] = "INVALID"
        return out
    zz = z if z is not None else NormalDist().inv_cdf(1 - custlat.FAMILY_ALPHA / max(1, n_judged))
    rows, replicas = [], {"phases": {}}
    stats = {}
    for s in SERIES:
        sa = _stat_block(_stack(A, s), METRICS[s], BLOCK_S_BY_SERIES[s])
        sb = _stat_block(_stack(B, s), METRICS[s], BLOCK_S_BY_SERIES[s])
        a1 = _stat_block(_stack(A[:1], s), METRICS[s], BLOCK_S_BY_SERIES[s])
        a2 = _stat_block(_stack(A[1:], s), METRICS[s], BLOCK_S_BY_SERIES[s])
        b1 = _stat_block(_stack(B[:1], s), METRICS[s], BLOCK_S_BY_SERIES[s])
        b2 = _stat_block(_stack(B[1:], s), METRICS[s], BLOCK_S_BY_SERIES[s])
        stats[s] = {"A": sa, "B": sb}
        for m in METRICS[s]:
            x, y = a1.get(m), a2.get(m)
            if x and y:      # the between-run term: how far two runs of the SAME arm were apart
                replicas["phases"].setdefault(f"{cell}:{s}", {})[m] = round(math.exp(abs(math.log(x / y))), 4)
            u, v = b1.get(m), b2.get(m)
            rows.append({"series": s, "metric": m, "b1_over_b2": round(u / v, 4) if u and v else None})
    cells = []
    for s in SERIES:
        for m in METRICS[s]:
            c = custlat._cell(f"{cell}:{s}", m, stats[s]["A"], stats[s]["B"], zz, replicas, judged=True)
            cells.append({"series": s, "metric": m, **(c or {"result": "UNMEASURED"})})
    b_rep = {(r["series"], r["metric"]): r["b1_over_b2"] for r in rows}
    for c in cells:
        c["b1_over_b2"] = b_rep.get((c["series"], c["metric"]))
        c.pop("excluded", None)
    out["cells"] = cells
    out["departed"] = [f"{c['series']} {c['metric']}: B/A {c.get('ratio')} past {c.get('bar')}"
                       for c in cells if c.get("result") not in ("PASS",)]
    out["status"] = "DEPARTS" if out["departed"] else "FREE"
    out["arm_results"] = {a["arm"]: a["result"] for a in arms}
    return out


def evaluate(recs: list[dict], tops: list[dict], *, restarts_before: int | None, restarts_after: int | None) -> dict:
    """The verdict from the driver's records and the run's kubectl-top samples."""
    plan_rec = next((r["plan"] for r in recs if r.get("kind") == "rf_plan"), None)
    if (plan_rec or {}).get("smoke"):
        raise ValueError("these are the SMOKE stage's records: they are judged by evaluate_smoke, never as a measurement "
                         "and never into the knee statistics")
    ends, keys = merge_shards(recs)
    top = _top_series(tops)
    restarts_ok = (None if restarts_before is None or restarts_after is None else restarts_before == restarts_after)
    order = ([f"{k}@{s:g}" for s in sorted(plan_rec["shares"]) for k in plan_rec["kinds"]] if plan_rec
             else sorted({e["cell"] for e in ends}))
    by_cell: dict[str, list] = {}
    for e in sorted(ends, key=lambda e: (e["cell"], e["pos"])):
        by_cell.setdefault(e["cell"], []).append(arm_report(e, recs, top, restarts_ok, keys,
                                                           (plan_rec or {}).get("users")))
    n_series = sum(len(METRICS[s]) for s in SERIES)
    n_judged = max(1, len(order) * n_series)
    z = NormalDist().inv_cdf(1 - custlat.FAMILY_ALPHA / n_judged)
    windows = tuple(plan_rec["windows_ms"]) if plan_rec else WINDOWS_MS
    cells = [cell_verdict(c, by_cell[c], z, n_judged=n_judged, windows=windows) for c in order if c in by_cell]
    missing = [c for c in order if c not in by_cell]
    knee = next((c["cell"] for c in cells if c["status"] == "DEPARTS"), None)
    return {"schema": SCHEMA, "test_seam_min_refetch_samples": _TEST_FLOOR or None, "plan": plan_rec, "z": round(z, 4), "judged_comparisons": n_judged,
            "method": {"block_s": custlat.BLOCK_S, "block_s_cpu": BLOCK_S_BY_SERIES["cpu_m"],
                       "half_samples": custlat.HALF_SAMPLES, "family_alpha": custlat.FAMILY_ALPHA,
                       "between_run_term": "A1 against A2 (custlat replica role)"},
            "cells": cells, "cells_missing": missing,
            "invalid_cells": [c["cell"] for c in cells if c["status"] == "INVALID"],
            "first_departure": knee,
            "summary": ("no cell departed from the 5000 ms arm beyond the noise bars" if cells and knee is None
                        and not missing and not any(c["status"] == "INVALID" for c in cells)
                        else f"1000 ms departs first at {knee}" if knee else "undecided: see invalid / missing cells")}


def smoke_view_checks(recs: list[dict], plan_rec: dict, fixtures: dict | None) -> list[dict]:
    """The smoke's correctness reads: every fixture namespace holds what the plan seeded (read back from the API
    server), and each sampled identity class's filtered list view of every list kind carries its expected count."""
    want = plan_rec.get("fixture_counts") or {}
    chk = [_chk("fixtures_seeded", fixtures is not None and bool(want) and all(fixtures.get(ns, 0) == n for ns, n in want.items()),
                {ns: {"found": (fixtures or {}).get(ns, 0), "planned": n} for ns, n in want.items()} if fixtures is not None
                else "no read-back", "every fixture namespace holds exactly the ConfigMaps the plan seeded (read back)")]
    views = [r for r in recs if r.get("kind") == "rf_view"]
    pv = plan_rec.get("views") or []
    sampled = plan_rec.get("views_sampled") or {}
    exp = {(v["class"], k): (v["user"], n) for v in pv for k, n in v["expected"].items()}
    planned_pairs = sorted([list(p) for p in exp])
    seen: dict = {}
    for r in views:
        seen.setdefault((r.get("class"), r.get("list_kind")), []).append(r)
    bad = [{"class": c, "list_kind": k, "expected": n, "reads": len(seen.get((c, k), [])),
            "found": [r.get("items") for r in seen.get((c, k), [])], "status": [r.get("status") for r in seen.get((c, k), [])]}
           for (c, k), (u, n) in exp.items()
           if len(seen.get((c, k), [])) != 1
           or any(r.get("status") != 200 or r.get("items") != n or r.get("user") != u for r in seen[(c, k)])]
    extras = sorted([c, k] for (c, k) in seen if (c, k) not in exp)
    plan_ok = (len({v["class"] for v in pv}) == len(pv) == sampled.get("classes") == VIEW_CLASSES
               and sampled.get("pairs") == planned_pairs and len(planned_pairs) == VIEW_CLASSES * len(LIST_SIZES))
    chk.append(_chk("list_views_correct", plan_ok and not bad and not extras and len(views) == len(planned_pairs),
                    {"classes_planned": len(pv), "classes_required": VIEW_CLASSES, "sample_ok": plan_ok,
                     "classes": [{"user_index": v["user"], "class": v["class"]} for v in pv],
                     "reads": len(views), "reads_planned": len(planned_pairs), "wrong_or_missing": bad, "extras": extras},
                    f"the plan samples exactly {VIEW_CLASSES} distinct classes; the output holds every planned (class, list "
                    "kind) pair exactly once and nothing else; each answered 200 with the class's expected item count "
                    "(every class holds the base group: all of them)"))
    return chk


def evaluate_smoke(recs: list[dict], tops: list[dict], *, restarts_before: int | None,
                   restarts_after: int | None, fixtures: dict | None = None) -> dict:
    """The smoke's verdict (SMOKE MODE, named and recorded): every validity check of an arm, with the floor of a
    mechanics check, on each of the plan's arms. PASS only if every arm is complete and valid. No statistics, no
    cells, nothing that can enter a knee."""
    plan_rec = next((r["plan"] for r in recs if r.get("kind") == "rf_plan"), None)
    if not (plan_rec or {}).get("smoke"):
        raise ValueError("evaluate_smoke judges the smoke stage's records only (its plan names smoke)")
    ends, keys = merge_shards(recs)
    top = _top_series(tops)
    restarts_ok = (None if restarts_before is None or restarts_after is None else restarts_before == restarts_after)
    arms = sorted((arm_report(e, recs, top, restarts_ok, keys, plan_rec.get("users"), smoke=True) for e in ends),
                  key=lambda a: a["pos"])
    want = len(plan_rec["arm_order"])
    checks = [_chk("arms_present", len(arms) == want, {"arms": len(arms), "expected": want},
                   "every arm of the smoke plan produced a record (A then B)")]
    checks += smoke_view_checks(recs, plan_rec, fixtures)
    for a in arms:
        checks += [dict(c, check=f"{a['arm']}: {c['check']}") for c in a["checks"]]
    failed = [c["check"] for c in checks if not c["ok"]]
    return {"schema": SCHEMA, "mode": "smoke", "refetch_smoke": "FAIL" if failed else "PASS", "failed_checks": failed,
            "checks": checks, "plan": plan_rec,
            "arms": [{k: v for k, v in a.items() if not k.startswith("_")} for a in arms],
            "not_judged": "no knee statistics, no 1000-answer floor: a mechanics check"}


def _read_jsonl(path: str) -> list[dict]:
    out = []
    with open(path) as fh:
        for ln in fh:
            try:
                out.append(json.loads(ln))
            except ValueError:
                pass
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="refetchwindow")
    sub = p.add_subparsers(dest="cmd", required=True)
    pl = sub.add_parser("plan", help="print the plan JSON (and its wall time on stderr)")
    pl.add_argument("--span-s", type=float, default=SPAN_S)
    pl.add_argument("--warm-s", type=float, default=WARM_S)
    pl.add_argument("--cap", type=int, default=CAP)
    pl.add_argument("--write-rate", type=float, default=WRITE_RATE_PER_TARGET)
    pl.add_argument("--users", type=int, default=1000)
    pl.add_argument("--shards", type=int, default=None, help="default: what the worst cell needs (load_requirements)")
    pl.add_argument("--scale", type=float, default=1.0, help="rehearsal: list sizes x scale")
    pl.add_argument("--out", required=True)
    sd = sub.add_parser("seed-files", help="write the fixtures as files; print their paths in apply order")
    sd.add_argument("--out-dir", required=True)
    sd.add_argument("--scale", type=float, default=1.0)
    pl_smoke = sub.choices["plan"]
    pl_smoke.add_argument("--smoke", action="store_true", help="the smoke stage's plan (uses --shards as the real count)")
    evs = sub.add_parser("evaluate-smoke", help="the smoke stage's verdict (smoke mode): exit 0 PASS, 1 FAIL")
    evs.add_argument("--stream", required=True, nargs="+")
    evs.add_argument("--top", required=True)
    evs.add_argument("--pod-before", default=None)
    evs.add_argument("--pod-after", default=None)
    evs.add_argument("--fixtures", default=None,
                     help="the read-back of the seeded ConfigMaps: one namespace per line (kubectl ... -o jsonpath)")
    evs.add_argument("--out", required=True)
    ev = sub.add_parser("evaluate")
    ev.add_argument("--stream", required=True, nargs="+", help="every shard's refetch-<i>.jsonl")
    ev.add_argument("--top", required=True)
    ev.add_argument("--pod-before", default=None, help="load606 pod-record's line before the step")
    ev.add_argument("--pod-after", default=None, help="load606 pod-record's line after the step")
    ev.add_argument("--out", required=True)
    rj = sub.add_parser("render-job", help="the Job manifest (plan ConfigMap, writer ServiceAccount, Job)")
    rj.add_argument("--plan", required=True)
    rj.add_argument("--t-start", type=float, required=True, help="the epoch every shard's schedule counts from")
    rj.add_argument("--snowplow-url", required=True)
    rj.add_argument("--authn-url", required=True)
    rj.add_argument("--password", required=True)
    rj.add_argument("--debug-user", default=rbac_model.DEBUG_READER)
    rj.add_argument("--linger-s", type=float, default=3600.0)
    rj.add_argument("--cells", nargs="*", default=None, help="a rehearsal: run these cell ids only")
    rj.add_argument("--out", required=True)
    ls = sub.add_parser("load-requirements", help="the worst cell's demand on the load generator, from the plan")
    ls.add_argument("--users", type=int, default=1000)
    ls.add_argument("--machine-type", default=None, help="exit 1 unless its vCPUs cover node_cpus")
    a = p.parse_args(argv)
    if a.cmd == "plan" and a.smoke:
        pn = smoke_plan(a.shards or load_requirements(1000)["shards"], SMOKE_USERS, a.scale)
        pn["wall_time"] = wall_time_s(pn)
        json.dump(pn, open(a.out, "w"), indent=1)
        print(json.dumps(pn["wall_time"]), file=sys.stderr)
        return 0
    if a.cmd == "evaluate-smoke":
        fx = None
        if a.fixtures:
            fx = {}
            for ln in open(a.fixtures).read().split():
                fx[ln] = fx.get(ln, 0) + 1
        v = evaluate_smoke([x for f in a.stream for x in _read_jsonl(f)], _read_jsonl(a.top) if a.top != "-" else [],
                           restarts_before=_restarts(a.pod_before), restarts_after=_restarts(a.pod_after), fixtures=fx)
        json.dump(v, open(a.out, "w"), indent=1)
        if v["failed_checks"]:
            print(f"refetch smoke FAILED: {v['failed_checks'][0]}")
            return 1
        print("refetch_smoke: PASS " + json.dumps({a["arm"]: a["result"] for a in v["arms"]}))
        return 0
    if a.cmd == "plan":
        pn = plan(span_s=a.span_s, warm_s=a.warm_s, cap=a.cap, write_rate=a.write_rate, users=a.users,
                  shards=a.shards)
        if a.scale != 1.0:
            pn = plan_scaled(pn, a.scale)
        pn["wall_time"] = wall_time_s(pn)
        json.dump(pn, open(a.out, "w"), indent=1)
        print(json.dumps(pn["wall_time"]), file=sys.stderr)
        return 0
    if a.cmd == "seed-files":
        print("\n".join(seed_files(a.out_dir, a.scale)))
        return 0
    if a.cmd == "render-job":
        from bench import load606_job
        pl = json.load(open(a.plan))
        text = load606_job.render_refetch(users=pl["users"], shards=pl["shards"], t_start=a.t_start,
                                          snowplow_url=a.snowplow_url, authn_url=a.authn_url,
                                          password=a.password, debug_user=a.debug_user,
                                          plan_json=open(a.plan).read(), linger_s=a.linger_s,
                                          cells=a.cells or ())
        open(a.out, "w").write(text)
        return 0
    if a.cmd == "load-requirements":
        r = load_requirements(a.users)
        print(json.dumps(r))
        have = machine_cpus(a.machine_type) if a.machine_type else None
        if a.machine_type and (have is None or have < r["node_cpus"]):
            print(f"the load generator ({a.machine_type}: {have} vCPUs) cannot carry the worst cell: it needs "
                  f"{r['node_cpus']} allocatable CPUs ({r['shards']} processes, {r['requests_per_s']} GET/s)", file=sys.stderr)
            return 1
        return 0
    v = evaluate([x for f in a.stream for x in _read_jsonl(f)], _read_jsonl(a.top) if a.top != "-" else [],
                 restarts_before=_restarts(a.pod_before), restarts_after=_restarts(a.pod_after))
    json.dump(v, open(a.out, "w"), indent=1)
    print(v["summary"])
    return 0


def _restarts(path: str | None) -> int | None:
    """The restart count of a pod record (load606 pod-record); None when it is unreadable or names none."""
    if not path:
        return None
    try:
        with open(path) as fh:
            r = json.loads(fh.readline())
    except (OSError, ValueError):
        return None
    return r.get("restarts") if isinstance(r.get("restarts"), int) else None



if __name__ == "__main__":
    sys.exit(main())
