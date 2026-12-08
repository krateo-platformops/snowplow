"""Render the in-cluster load-generator manifest for #606.

Namespace + ConfigMap (carrying bench/load606.py verbatim) + an Indexed Job
with one pod per shard, pinned to the tainted `loadgen` pool. Each pod drives
users [start, end] of its shard and writes JSONL to its /out (DRIVE_OUT, read
back with `kubectl cp`); only shard 0 samples /debug/vars (one sampler, not N,
so the sampler's own reads are a known constant).

The password is passed on the command line of a short-lived Job on a
throwaway cluster, for synthetic test users only; it is the same fixed test
password lifecycle._scaleuser_password() already uses.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

__all__ = ["main", "render", "shard_ranges"]

LOAD606_SRC = Path(__file__).with_name("load606.py")
# The bench's one identity redaction, shipped beside load606.py: the preflight
# Job redacts its record with it (mounted at bench/identity.py, so the same
# `from bench import identity` resolves on the host and in the Job)
IDENTITY_SRC = Path(__file__).with_name("identity.py")
IMAGE = "python:3.12-slim"
# Result files on the pods' /out emptyDir (#817): never stdout, whose container
# log the kubelet rotates under the reader.
DRIVE_OUT = "/out/nav.jsonl"
MEM_OUT = "/out/mem.jsonl"


def shard_ranges(users: int, shards: int) -> list[tuple[int, int]]:
    """Split users 1..N into `shards` contiguous, near-equal ranges."""
    if users < 1 or shards < 1 or shards > users:
        raise ValueError("need 1 <= shards <= users")
    base, extra = divmod(users, shards)
    out, start = [], 1
    for i in range(shards):
        n = base + (1 if i < extra else 0)
        out.append((start, start + n - 1))
        start += n
    return out


def render_base(src: str | None = None) -> str:
    """The bench-loadgen Namespace + the load606 ConfigMap (load606.py
    verbatim) every in-cluster Job mounts."""
    src = LOAD606_SRC.read_text() if src is None else src
    return f"""\
apiVersion: v1
kind: Namespace
metadata:
  name: bench-loadgen
  labels:
    app: scaletest
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: load606
  namespace: bench-loadgen
data:
  load606.py: |
{_indent(src, 4)}
  identity.py: |
{_indent(IDENTITY_SRC.read_text(), 4)}
"""


def _indent(text: str, n: int) -> str:
    pad = " " * n
    return "\n".join(pad + ln if ln else ln for ln in text.splitlines())


def render(*, users: int, shards: int, think_s: float, duration_s: float,
           snowplow_url: str, authn_url: str, password: str, debug_user: str,
           init: str, frontend_ns: str = "krateo-system",
           builders_ns: str = "krateo-system", src: str | None = None,
           composite_routes: list[str] | tuple = (), burst_users: int = 0,
           burst_at_s: float = 600.0, viewers: bool = True,
           linger_s: float = 3600.0, name: str = "load606") -> str:
    if not init.startswith("/call"):
        raise ValueError("init must be the frontend config.json api.INIT /call path")
    src = LOAD606_SRC.read_text() if src is None else src
    ranges = shard_ranges(users, shards)
    # Shell case over JOB_COMPLETION_INDEX → this pod's user range.
    case = "\n".join(f"  {i}) S={a}; E={b};;" for i, (a, b) in enumerate(ranges))
    portal_args = (f"--init {json.dumps(init)} --frontend-ns {json.dumps(frontend_ns)} "
                   f"--builders-ns {json.dumps(builders_ns)}")
    # Cold composite-page burst (#710 ruling 3): the last N users of the
    # LAST shard arrive together at burst_at_s, each deep-linking to one of
    # the composite routes the preflight derived from the live menu.
    burst_args = ""
    if burst_users > 0:
        burst_args = (f" --burst-users \"$BURST\" --burst-at-s {burst_at_s:g}"
                      + "".join(f" --composite-route {json.dumps(r)}" for r in composite_routes))
    # The results go to a FILE on the pod's /out, never to stdout (#817): the
    # kubelet rotates container logs at a size cap and `kubectl logs` returns
    # only the current file, so run 9's ~30 min of navigations were gone by
    # collect. When drive exits the wrapper appends its exit code, writes it
    # to /out/done (the pod turns Ready: its results are final; run606 reads
    # the code) and stays up for `kubectl cp` until linger_s.
    script = f"""set -eu
case "$JOB_COMPLETION_INDEX" in
{case}
  *) echo "bad index" >&2; exit 2;;
esac
VARS=0; DEBUG=""; [ "$JOB_COMPLETION_INDEX" = "0" ] && VARS=15 && DEBUG={json.dumps(debug_user)}
BURST=0; [ "$JOB_COMPLETION_INDEX" = "{shards - 1}" ] && BURST={burst_users}
rc=0
python3 -u /opt/load606/load606.py drive \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --password {json.dumps(password)} --user-start "$S" --user-end "$E" \\
  --think-s {think_s} --duration-s {duration_s} --vars-interval "$VARS" --debug-user "$DEBUG" \\
  {portal_args}{burst_args}{"" if viewers else " --no-viewers"} --out {DRIVE_OUT} || rc=$?
printf '{{"kind": "drive_exit", "rc": %d, "t": %d}}\\n' "$rc" "$(date +%s)" >> {DRIVE_OUT}
echo "drive exited rc=$rc; results in {DRIVE_OUT}; holding {linger_s:g}s for collect"
echo "$rc" > /out/done
sleep {linger_s:g}
exit "$rc"
"""
    return render_base(src) + f"""---
apiVersion: batch/v1
kind: Job
metadata:
  name: {name}
  namespace: bench-loadgen
spec:
  completionMode: Indexed
  completions: {shards}
  parallelism: {shards}
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: {name}
    spec:
      restartPolicy: Never
      nodeSelector:
        bench.krateo.io/pool: loadgen
      tolerations:
      - key: dedicated
        operator: Equal
        value: loadgen
        effect: NoSchedule
      containers:
      - name: driver
        image: {IMAGE}
        command: ["/bin/sh", "-c"]
        args:
        - |
{_indent(script, 10)}
        resources:
          requests:
            cpu: "3"
            memory: 4Gi
        readinessProbe:
          exec:
            command: ["test", "-f", "/out/done"]
          periodSeconds: 10
        volumeMounts:
        - name: src
          mountPath: /opt/load606
        - name: out
          mountPath: /out
      volumes:
      - name: src
        configMap:
          name: load606
      - name: out
        emptyDir: {{}}
"""


def render_preflight(*, snowplow_url: str, authn_url: str, user: str,
                     password: str, init: str, frontend_ns: str,
                     builders_ns: str, src: str | None = None,
                     job_name: str = "preflight606", debug_user: str | None = None,
                     expect_families: tuple[str, ...] = ()) -> str:
    """Namespace + ConfigMap + the preflight606 Job: one user, seconds-scale
    (`load606 preflight --full-walk`). Exit 2 = refused (an unserved type or
    a 404 on INIT or a menu route, no sidebar route, a sidebar that changed
    between two reads); product 5xx are recorded in its JSON line, never a
    refusal. The ConfigMap ships bench/identity.py beside load606.py, mounted
    as bench/identity.py: the record is redacted with it.
    #1717: with `debug_user` the Job also reads /debug/vars as that identity (the debug reader) and records which
    tracked expvar families the SUT publishes; each of `expect_families` the SUT lacks is a refusal (exit 2)."""
    families = ("" if debug_user is None else
                f" \\\n  --debug-user {json.dumps(debug_user)}"
                + "".join(f" --expect-family {json.dumps(f)}" for f in expect_families))
    script = f"""set -eu
exec python3 -u /opt/load606/load606.py preflight \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --user {json.dumps(user)} --password {json.dumps(password)} \\
  --init {json.dumps(init)} --frontend-ns {json.dumps(frontend_ns)} \\
  --builders-ns {json.dumps(builders_ns)} --full-walk{families}
"""
    return _one_shot_job(job_name, script, src)


GO_RUNTIME_JOB = "runtime606"


def render_go_runtime(*, snowplow_url: str, authn_url: str, user: str, password: str, deadline: int,
                      preflight_user: str, init: str, src: str | None = None,
                      job_name: str = GO_RUNTIME_JOB) -> str:
    """Namespace + ConfigMap + the runtime606 Job: the bench's debug reader logs in and reads
    /debug/vars' snowplow_go_runtime (`load606 go-runtime`): the GC settings the snowplow process
    runs with. No answer is tried again until `deadline` (epoch s, the step's own: run606 GO_RUNTIME_S
    from the apply), each attempt one line. Meanwhile its boot window (load606 BootWindow): /readyz
    (anonymous) and the boot root `init` (the preflight user) every 5 s, and one goroutine dump (the
    debug reader) when a request passes 5 s without a byte. The record last. On the loadgen pool."""
    script = f"""set -eu
exec python3 -u /opt/load606/load606.py go-runtime \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --user {json.dumps(user)} --password {json.dumps(password)} --deadline {int(deadline)} \\
  --preflight-user {json.dumps(preflight_user)} --init {json.dumps(init)}
"""
    return _one_shot_job(job_name, script, src)



def _one_shot_job(job_name: str, script: str, src: str | None = None) -> str:
    """Namespace + ConfigMap (load606.py, identity.py) + one Job of one container that runs `script`
    on the loadgen pool, once."""
    src = LOAD606_SRC.read_text() if src is None else src
    return f"""\
apiVersion: v1
kind: Namespace
metadata:
  name: bench-loadgen
  labels:
    app: scaletest
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: load606
  namespace: bench-loadgen
data:
  load606.py: |
{_indent(src, 4)}
  identity.py: |
{_indent(IDENTITY_SRC.read_text(), 4)}
---
apiVersion: batch/v1
kind: Job
metadata:
  name: {job_name}
  namespace: bench-loadgen
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: {job_name}
    spec:
      restartPolicy: Never
      nodeSelector:
        bench.krateo.io/pool: loadgen
      tolerations:
      - key: dedicated
        operator: Equal
        value: loadgen
        effect: NoSchedule
      containers:
      - name: preflight
        image: {IMAGE}
        command: ["/bin/sh", "-c"]
        args:
        - |
{_indent(script, 10)}
        volumeMounts:
        - name: src
          mountPath: /opt/load606
      volumes:
      - name: src
        configMap:
          name: load606
          items:
          - key: load606.py
            path: load606.py
          - key: identity.py
            path: bench/identity.py
"""


def render_mem(*, snowplow_url: str, authn_url: str, user: str, password: str,
               duration_s: float, interval_s: float = 15.0,
               profile_every_s: float = 120.0,
               vars_prefixes: tuple[str, ...] = (), linger_s: float = 3600.0,
               cpu_profile_s: int = 30, cpu_storm_s: float = 600.0,
               cpu_every_s: float = 300.0, burst_at_s: float | None = None,
               cpu_profile_gated: bool = False) -> str:
    """mem606: the standard memory capture for every run (#710) — memstats
    every interval_s and heap profiles at Ready / under load / after any
    restart, kept in the pod's /out until the collect step copies them.
    METADATA ONLY. Uses the load606 ConfigMap that render() creates.
    Run 12: also CPU profiles (load606.CpuPlan: back to back through the
    login storm and around the composite burst at `burst_at_s`, periodic
    otherwise), GC pauses and the goroutine count.

    Framed and crash-proof like the driver (#817): memwatch writes mem_start /
    mem_end and ends early once /out/stop exists (collect asks for the final
    stream); this wrapper — not python — appends mem_exit, writes the code to
    /out/exited and lingers, so a crashed sampler's stream is still copied."""
    script = f"""set -eu
rc=0
python3 -u /opt/load606/load606.py memwatch \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --user {json.dumps(user)} --password {json.dumps(password)} \\
  --duration-s {duration_s:g} --interval-s {interval_s:g} --linger-s 0 --stop-file /out/stop \\
  --profile-every-s {profile_every_s:g} --cpu-profile-s {cpu_profile_s:d} \\
  --cpu-storm-s {cpu_storm_s:g} --cpu-every-s {cpu_every_s:g}{"" if burst_at_s is None else f" --burst-at-s {burst_at_s:g}"}{" --cpu-profile-gated" if cpu_profile_gated else ""} \\
  --out-dir /out --out {MEM_OUT}{"".join(f" --vars-prefix {json.dumps(x)}" for x in vars_prefixes)} || rc=$?
printf '{{"kind": "mem_exit", "rc": %d, "t": %d}}\\n' "$rc" "$(date +%s)" >> {MEM_OUT}
echo "$rc" > /out/exited
sleep {linger_s:g}
exit "$rc"
"""
    return f"""\
---
apiVersion: batch/v1
kind: Job
metadata:
  name: mem606
  namespace: bench-loadgen
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: mem606
    spec:
      restartPolicy: Never
      nodeSelector:
        bench.krateo.io/pool: loadgen
      tolerations:
      - key: dedicated
        operator: Equal
        value: loadgen
        effect: NoSchedule
      containers:
      - name: mem
        image: {IMAGE}
        command: ["/bin/sh", "-c"]
        args:
        - |
{_indent(script, 10)}
        volumeMounts:
        - name: src
          mountPath: /opt/load606
        - name: out
          mountPath: /out
      volumes:
      - name: src
        configMap:
          name: load606
      - name: out
        emptyDir: {{}}
"""


def render_fresh(*, snowplow_url: str, authn_url: str, user: str, password: str, debug_user: str,
                 rates: list[str], samples: int, gap_s: float, probe_name: str,
                 namespaces: int, comp_group: str, comp_version: str,
                 comp_plural: str, poll_ms: int = 100,
                 delay_s: float = 0, viewer: bool = True,
                 modes: list[str] | tuple = ("annotation",)) -> str:
    """The freshness probe as an in-cluster Job (fresh606) on the loadgen pool.

    It talks to snowplow/authn by Service DNS (no external IP needed) and
    mutates the probe + churn compositions through the Kubernetes API with its
    own ServiceAccount, whose ClusterRole allows get/patch on the bench
    composition kind ONLY (never Secrets). Uses the load606 ConfigMap that
    render() creates; apply both in one manifest.
    """
    rate_args = " ".join(str(r) for r in rates)
    modes = list(modes or ("annotation",))
    # An annotation-only probe renders exactly as before (run 8); status
    # churn (run 9) adds the phases and the /status write permission.
    mode_args = "" if modes == ["annotation"] else " --modes " + " ".join(modes)
    status_rule = ""
    if "status" in modes:
        status_rule = f"""
- apiGroups: ["{comp_group}"]
  resources: ["{comp_plural}/status"]
  verbs: ["get", "update"]"""
    # The delay lets every virtual user's FIRST navigation land before
    # freshness is sampled (the load Job starts at the same time).
    script = f"""set -eu
sleep {delay_s:g}
exec python3 -u /opt/load606/load606.py fresh --mutator incluster \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --user {json.dumps(user)} --debug-user {json.dumps(debug_user)} --password {json.dumps(password)} \\
  --group {comp_group} --version {comp_version} --plural {comp_plural} \\
  --probe-name {probe_name} --rates {rate_args} --samples {samples} \\
  --gap-s {gap_s} --poll-ms {poll_ms} --churn-namespaces {namespaces} \\
  --wait-for-load{"" if viewer else " --no-viewer"}{mode_args} --out /dev/stdout
"""
    return f"""\
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: fresh606
  namespace: bench-loadgen
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: bench-fresh606-patch
  labels:
    app: scaletest
rules:
- apiGroups: ["{comp_group}"]
  resources: ["{comp_plural}"]
  verbs: ["get", "patch"]{status_rule}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: bench-fresh606-patch
  labels:
    app: scaletest
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: bench-fresh606-patch
subjects:
- kind: ServiceAccount
  name: fresh606
  namespace: bench-loadgen
---
apiVersion: batch/v1
kind: Job
metadata:
  name: fresh606
  namespace: bench-loadgen
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: fresh606
    spec:
      serviceAccountName: fresh606
      restartPolicy: Never
      nodeSelector:
        bench.krateo.io/pool: loadgen
      tolerations:
      - key: dedicated
        operator: Equal
        value: loadgen
        effect: NoSchedule
      containers:
      - name: fresh
        image: {IMAGE}
        command: ["/bin/sh", "-c"]
        args:
        - |
{_indent(script, 10)}
        resources:
          requests:
            cpu: "1"
            memory: 1Gi
        volumeMounts:
        - name: src
          mountPath: /opt/load606
      volumes:
      - name: src
        configMap:
          name: load606
"""


REFETCH_OUT = "/out/refetch.jsonl"
REFETCH_JOB = "refetch606"


def render_refetch(*, users: int, snowplow_url: str, authn_url: str, password: str, debug_user: str,
                   plan_json: str, t_start: float, shards: int = 1, linger_s: float = 3600.0, cpu: str = "1",
                   memory: str = "1Gi", cells: list[str] | tuple = (), src: str | None = None) -> str:
    """#1781: the refetch-window workload as one in-cluster Job on the loadgen pool: the plan (a ConfigMap), the
    writer's ServiceAccount (its Roles live in the workload's own fixtures, bench/refetchwindow.py, in the
    workload's namespaces only), and a Job that runs `load606.py refetch` into /out/refetch.jsonl. As load606's
    wrapper: the exit code is appended, /out/done is written (the pod turns Ready) and the pod stays up for
    `kubectl cp` until linger_s."""
    from bench import refetchwindow as rw
    sa, sa_ns = rw.WRITER_SA
    ranges = shard_ranges(users, shards)
    case = "\n".join(f"  {i}) S={a}; E={b};;" for i, (a, b) in enumerate(ranges))
    cells_arg = (" --cells " + " ".join(json.dumps(c) for c in cells)) if cells else ""
    # SHARDED: one pod per shard (Indexed Job, load606's pattern), every pod on the same absolute schedule from
    # t_start; shard 0 alone writes the objects and samples /debug/vars (as the debug reader)
    script = f"""set -eu
case "$JOB_COMPLETION_INDEX" in
{case}
  *) echo "bad index" >&2; exit 2;;
esac
DEBUG=""; [ "$JOB_COMPLETION_INDEX" = "0" ] && DEBUG={json.dumps(debug_user)}
rc=0
python3 -u /opt/load606/load606.py refetch \\
  --snowplow-url {json.dumps(snowplow_url)} --authn-url {json.dumps(authn_url)} \\
  --password {json.dumps(password)} --user-start "$S" --user-end "$E" --debug-user "$DEBUG" \\
  --shard "$JOB_COMPLETION_INDEX" --shards {shards} --t-start {t_start:.3f} \\
  --plan /opt/refetch/plan.json{cells_arg} --out {REFETCH_OUT} || rc=$?
printf '{{"kind": "refetch_exit", "rc": %d, "t": %d}}\\n' "$rc" "$(date +%s)" >> {REFETCH_OUT}
echo "refetch exited rc=$rc; results in {REFETCH_OUT}; holding {linger_s:g}s for collect"
echo "$rc" > /out/done
sleep {linger_s:g}
exit "$rc"
"""
    return render_base(src) + f"""---
apiVersion: v1
kind: ConfigMap
metadata:
  name: refetch-plan
  namespace: {sa_ns}
data:
  plan.json: |
{_indent(plan_json.strip(), 4)}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {sa}
  namespace: {sa_ns}
---
apiVersion: batch/v1
kind: Job
metadata:
  name: {REFETCH_JOB}
  namespace: {sa_ns}
spec:
  completionMode: Indexed
  completions: {shards}
  parallelism: {shards}
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: {REFETCH_JOB}
    spec:
      serviceAccountName: {sa}
      restartPolicy: Never
      nodeSelector:
        bench.krateo.io/pool: loadgen
      tolerations:
      - key: dedicated
        operator: Equal
        value: loadgen
        effect: NoSchedule
      containers:
      - name: refetch
        image: {IMAGE}
        command: ["/bin/sh", "-c"]
        args:
        - |
{_indent(script, 10)}
        resources:
          requests:
            cpu: "{cpu}"
            memory: {memory}
        readinessProbe:
          exec:
            command: ["test", "-f", "/out/done"]
          periodSeconds: 10
        volumeMounts:
        - name: src
          mountPath: /opt/load606
        - name: plan
          mountPath: /opt/refetch
        - name: out
          mountPath: /out
      volumes:
      - name: src
        configMap:
          name: load606
      - name: plan
        configMap:
          name: refetch-plan
      - name: out
        emptyDir: {{}}
"""


def preflight_routes(path: str) -> list[dict]:
    """The run's route table: the preflight's routes (menu order), with the
    content endpoint each one fetches; only routes it found servable."""
    rec = None
    with open(path) as fh:
        for line in fh:
            if line.startswith("{"):
                r = json.loads(line)
                if r.get("kind") == "preflight":
                    rec = r
    if rec is None:
        raise ValueError(f"{path}: no preflight record")
    return [{"path": r["path"], "endpoint": r["endpoint"]} for r in rec.get("routes") or []
            if r.get("endpoint") and r.get("status") == 200]


# The browser loads the portal from its OWN origin (run 19, Diego's ruling:
# same-origin like 057's gateway): the platform gateway the installer routes
# the portal stack through (exposure.type=Gateway, gatewayMode=path: / the
# SPA, /auth authn, /content snowplow, /events sse-proxy), read from the
# frontend's live config.json (load606 portal-origin). The localhost
# forwarder it replaces gave the SPA four origins, and a cross-origin
# Bearer-header fetch is preflighted: sse-proxy 1.2.0 answers that preflight
# 401, so no /notifications stream ever opened (run 17 attempt 5). That mode
# is gone, not parked behind a flag.


def k6_population(users: int, namespaces: int, browser_sessions: int, burst_users: int, dry_run: bool):
    """(burst users, browser sessions, menu class of user i): the users k6
    drives and their menu classes, under the model data606 creates the users
    with (rbac_model.bench_model), the same for bench.menu_classes and the
    driver's render."""
    from bench import k6_job, rbac_model
    burst = min(burst_users, users - 1) if dry_run else burst_users
    model = rbac_model.bench_model(users, namespaces)
    sessions = k6_job.browser_sessions(model, browser_sessions, last=max(0, users - burst - 1))

    def class_of(i):
        return rbac_model.menu_class(rbac_model.user_groups(i, model), model)
    return burst, sessions, class_of


def menu_classes_driven(users: int, namespaces: int, browser_sessions: int, burst_users: int,
                        dry_run: bool) -> list[str]:
    """The menu classes of the users k6 drives (sorted)."""
    from bench import k6_job
    burst, sessions, class_of = k6_population(users, namespaces, browser_sessions, burst_users, dry_run)
    nav, burst_ids = k6_job.k6_users(users, burst, [s["index"] for s in sessions])
    return sorted({class_of(i) for i in nav + burst_ids})


def _k6_population(a):
    return k6_population(a.users, a.namespaces, a.browser_sessions, a.burst_users, a.dry_run)


def class_tables(specs: list[str]) -> dict[str, list[dict]]:
    """--class-preflight LABEL=FILE → {menu class: its preflight's route table}."""
    out = {}
    for spec in specs:
        label, sep, path = spec.partition("=")
        if not sep or not label or not path:
            raise ValueError(f"--class-preflight wants LABEL=FILE, got {spec!r}")
        out[label] = preflight_routes(path)
    return out


#: #1422 (the owner's ruling of 2026-11-16): the warm-up Job, run606's settle step. It drives the measure's
#: customer load (the same users, routes, think time, viewers and burst; k6, or the load606 driver) on the
#: loaded cluster until GKE's control plane has settled, and is deleted before the measured reboot. NOT in
#: it: the real-Chrome sessions (their fresh identity classes must reach the measure never signed in,
#: #935), fresh606 (its probe's churn is what the measure's freshness phases time) and mem606 (a reading
#: of the measure). WARMUP_CONTAINER: the container whose run IS the load (bench.clusterops settle waits
#: on it, and counts the load from its start).
WARMUP_JOB = "warmup606"
WARMUP_CONTAINER = {"k6": "k6", "load606": "driver"}


def render_k6_driver(a) -> str:
    """#830: the k6 load Job and the real-Chrome Job, from the CLI args (--warmup: the k6 load Job only,
    as WARMUP_JOB)."""
    import os

    from bench import k6_job
    viewers = not a.no_viewers
    k6_job.loadgen_fit(a.loadgen_machine_type, k6_job.k6_plan_requests(viewers=viewers))
    burst_users, sessions, class_of = _k6_population(a)
    if a.preflight_file and os.path.exists(a.preflight_file):
        routes = preflight_routes(a.preflight_file)
        menu_classes = class_tables(a.class_preflight or [])
    elif a.dry_run:
        # BENCH_606_DRY_RUN prints the manifests and applies nothing; there is
        # no preflight to read, so the route tables are visible placeholders.
        routes = [{"path": "/dry-run-no-preflight", "endpoint": a.init}]
        menu_classes = {c: routes for c in menu_classes_driven(a.users, a.namespaces, a.browser_sessions,
                                                               a.burst_users, a.dry_run)}
    else:
        raise ValueError(f"no preflight route table at {a.preflight_file!r}")
    if not (a.browser_origin and a.browser_snowplow_url):
        raise ValueError("the browser needs the portal's origin and snowplow URL "
                         "(--browser-origin, --browser-snowplow-url: load606 portal-origin)")
    think_s = a.think_s if a.think_s > 0 or not a.dry_run else 1.0   # dry: printed, never run
    cfg = k6_job.k6_config(snowplow_url=a.snowplow_url, init=a.init, frontend_ns=a.frontend_ns,
                           builders_ns=a.builders_ns, routes=routes, users=a.users,
                           burst_users=burst_users, think_s=think_s,
                           duration_s=a.duration_s, burst_at_s=a.burst_at_s,
                           composite_routes=a.composite_route or (
                               [routes[0]["path"]] if a.dry_run else []),
                           menu_classes=menu_classes, class_of=class_of,
                           browser_users=[s["index"] for s in sessions], viewers=viewers)
    if a.warmup:
        return k6_job.render_k6(config=cfg, authn_url=a.authn_url, password=a.password, linger_s=a.linger_s,
                                name=WARMUP_JOB, configmap=WARMUP_JOB)
    fresh = None
    if a.fresh_classes:
        import json
        with open(a.fresh_classes) as fh:
            fresh = json.load(fh)
    bcfg = k6_job.browser_config(sessions=sessions, routes=[r["path"] for r in routes],
                                 password=a.password, think_s=a.browser_think_s,
                                 duration_s=a.duration_s, fresh=fresh,
                                 frontend_url=a.browser_origin, snowplow_url=a.browser_snowplow_url,
                                 authn_url=a.authn_url, debug_user=a.debug_user)
    return (k6_job.render_k6(config=cfg, authn_url=a.authn_url, password=a.password,
                             linger_s=a.linger_s)
            + k6_job.render_browser(config=bcfg, linger_s=a.linger_s))


def main(argv: list[str] | None = None) -> int:
    from bench import rbac_model
    p = argparse.ArgumentParser(prog="load606_job")
    p.add_argument("--users", type=int, default=1000)
    p.add_argument("--shards", type=int, default=2)
    p.add_argument("--think-s", type=float, default=60.0)
    p.add_argument("--duration-s", type=float, default=1800.0)
    p.add_argument("--linger-s", type=float, default=3600.0,
                   help="how long a finished driver pod stays up for collect (kubectl cp)")
    p.add_argument("--snowplow-url", required=True)
    p.add_argument("--authn-url", required=True)
    p.add_argument("--password", required=True)
    p.add_argument("--init", default=None, help="the portal's boot root (required)")
    p.add_argument("--composite-route", action="append", default=None)
    p.add_argument("--burst-users", type=int, default=0)
    p.add_argument("--burst-at-s", type=float, default=600.0)
    p.add_argument("--frontend-ns", default="krateo-system")
    p.add_argument("--builders-ns", default="krateo-system")
    p.add_argument("--preflight-only", action="store_true",
                   help="render ONLY the preflight Job (+ namespace/configmap)")
    p.add_argument("--preflight-user", default="scaleuser-0000")
    p.add_argument("--debug-user", default=rbac_model.DEBUG_READER,
                   help="the ONE identity every /debug read is done as (bench/rbac_model.py THE DEBUG READER)")
    p.add_argument("--check-families", action="store_true",
                   help="--preflight-only (#1717): the Job also reads the SUT's tracked expvar families as "
                        "--debug-user; each --expect-family the SUT lacks refuses the preflight")
    p.add_argument("--expect-family", action="append", default=None,
                   help="--check-families: a family (bench.load606 TRACKED_FAMILIES name) the arm declares the "
                        "SUT must publish (repeatable)")
    p.add_argument("--go-runtime-only", action="store_true",
                   help="render only the runtime606 Job: the debug reader reads the GC settings the snowplow "
                        "process runs with (/debug/vars snowplow_go_runtime); its boot window probes /readyz "
                        "and the boot root (--init, as --preflight-user) meanwhile")
    p.add_argument("--go-runtime-deadline", type=int, default=None,
                   help="--go-runtime-only (required): epoch s, the step's deadline (run606 GO_RUNTIME_S)")
    p.add_argument("--preflight-job-name", default="preflight606",
                   help="--preflight-only: the Job's name (a menu class's preflight, run606 s_classes)")
    p.add_argument("--menu-classes", action="store_true",
                   help="print each menu class k6 drives, one per line, then exit (bench.menu_classes "
                        "makes each one's preflight identity)")
    p.add_argument("--class-preflight", action="append", default=None,
                   help="k6: LABEL=FILE, a menu class's preflight.jsonl (repeatable): that class's table")
    # Optional in-cluster freshness Job (fresh606), same manifest.
    p.add_argument("--fresh-rates", nargs="*", default=None)
    p.add_argument("--fresh-user", default="scaleuser-0001")
    p.add_argument("--fresh-samples", type=int, default=60)
    p.add_argument("--fresh-gap-s", type=float, default=5.0)
    p.add_argument("--fresh-delay-s", type=float, default=60.0)
    p.add_argument("--mem-vars-prefix", action="append", default=None,
                   help="extra /debug/vars key prefixes for mem606 (repeatable)")
    p.add_argument("--mem-duration-s", type=float, default=0.0,
                   help=">0 also renders the mem606 memory/heap sampler Job")
    p.add_argument("--cpu-profile-gated", action="store_true",
                   help="#1717: let mem606 take CPU profiles in the GATED phases too (storm, churn, steady). "
                        "Default: only inside the composite burst window, the one phase no latency gate judges; "
                        "a run with this flag is a profiling run, its latency gates are not judged")
    p.add_argument("--probe-name", default="bench-app-01-01")
    p.add_argument("--namespaces", type=int, default=50)
    p.add_argument("--comp-group", default="composition.krateo.io")
    p.add_argument("--comp-version", default="v1-2-2")
    p.add_argument("--comp-plural", default="githubscaffoldingwithcompositionpages")
    p.add_argument("--fresh-modes", nargs="*", default=None,
                   help="fresh606 churn modes: annotation and/or status (run 9)")
    p.add_argument("--no-viewers", action="store_true",
                   help="driver and probe open NO /refreshes viewers (#764)")
    # #830: run 11's load = k6 + real Chrome, instead of the load606 driver.
    p.add_argument("--driver", choices=["k6", "load606"], default="load606")
    p.add_argument("--preflight-file", default=None,
                   help="k6: preflight.jsonl, whose routes are the run's route table")
    p.add_argument("--browser-sessions", type=int, default=5)
    p.add_argument("--loadgen-machine-type", default="n2-standard-16",
                   help="k6: the loadgen node the plan must fit (bench/gke.py LOADGEN_MACHINE_TYPE)")
    p.add_argument("--dry-run", action="store_true",
                   help="k6: no preflight exists (BENCH_606_DRY_RUN); placeholder route table")
    p.add_argument("--browser-think-s", type=float, default=15.0)
    p.add_argument("--fresh-classes", default=None,
                   help="#935: bench/fresh_classes plan JSON (each browser session's fresh identity classes)")
    p.add_argument("--browser-origin", default=None,
                   help="k6: the portal's origin as the frontend config names it (load606 portal-origin)")
    p.add_argument("--warmup", action="store_true",
                   help="#1422: render only the warm-up Job (WARMUP_JOB): the driver's customer load; no browser, "
                        "no fresh606, no mem606")
    p.add_argument("--browser-snowplow-url", default=None,
                   help="k6: snowplow as the browser reaches it (config SNOWPLOW_API_BASE_URL)")
    a = p.parse_args(argv)
    if a.init is None:
        p.error("the following arguments are required: --init")
    if a.menu_classes:
        for label in menu_classes_driven(a.users, a.namespaces, a.browser_sessions, a.burst_users, a.dry_run):
            print(label)
        return 0
    if a.go_runtime_only:
        if a.go_runtime_deadline is None:
            p.error("--go-runtime-only needs --go-runtime-deadline (the step's deadline, epoch s)")
        sys.stdout.write(render_go_runtime(snowplow_url=a.snowplow_url, authn_url=a.authn_url,
                                           user=a.debug_user, password=a.password,
                                           deadline=a.go_runtime_deadline, preflight_user=a.preflight_user,
                                           init=a.init))
        return 0
    if a.preflight_only:
        sys.stdout.write(render_preflight(
            snowplow_url=a.snowplow_url, authn_url=a.authn_url,
            user=a.preflight_user, password=a.password, init=a.init,
            frontend_ns=a.frontend_ns, builders_ns=a.builders_ns,
            job_name=a.preflight_job_name,
            debug_user=a.debug_user if a.check_families else None,
            expect_families=tuple(a.expect_family or ())))
        return 0
    if a.driver == "k6":
        sys.stdout.write(render_base() + render_k6_driver(a))
    else:
        sys.stdout.write(render(users=a.users, shards=a.shards, think_s=a.think_s,
                            duration_s=a.duration_s,
                            snowplow_url=a.snowplow_url,
                            authn_url=a.authn_url, password=a.password, debug_user=a.debug_user,
                            init=a.init, frontend_ns=a.frontend_ns,
                            builders_ns=a.builders_ns,
                            composite_routes=a.composite_route or [],
                            burst_users=a.burst_users, burst_at_s=a.burst_at_s,
                            viewers=not a.no_viewers, linger_s=a.linger_s,
                            name=WARMUP_JOB if a.warmup else "load606"))
    if a.warmup:
        return 0
    if a.mem_duration_s > 0:
        sys.stdout.write(render_mem(
            snowplow_url=a.snowplow_url, authn_url=a.authn_url,
            user=a.debug_user, password=a.password,
            duration_s=a.mem_duration_s,
            vars_prefixes=tuple(a.mem_vars_prefix or ()), linger_s=a.linger_s,
            burst_at_s=a.burst_at_s if a.burst_users > 0 else None,
            cpu_profile_gated=a.cpu_profile_gated))
    if a.fresh_rates:
        sys.stdout.write(render_fresh(
            snowplow_url=a.snowplow_url, authn_url=a.authn_url,
            user=a.fresh_user, password=a.password, debug_user=a.debug_user, rates=a.fresh_rates,
            samples=a.fresh_samples, gap_s=a.fresh_gap_s,
            probe_name=a.probe_name, namespaces=a.namespaces,
            comp_group=a.comp_group, comp_version=a.comp_version,
            comp_plural=a.comp_plural, delay_s=a.fresh_delay_s,
            viewer=not a.no_viewers,
            modes=tuple(a.fresh_modes or ("annotation",))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
