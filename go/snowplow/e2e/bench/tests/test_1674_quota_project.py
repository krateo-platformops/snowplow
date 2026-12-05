"""#1674: every gcloud call the bench makes bills the RUN'S OWN project, never gcloud's shared SDK client project.

Run 34 (2026-11-30 13:38:45Z) refused at `vm606 up` on `gcloud projects describe`: HTTP 429 on cloudresourcemanager's
ReadRequestsPerMinutePerProject (2400) of consumer 32555940559, which is gcloud's own OAuth client project (CLOUDSDK_CLIENT_ID), not
ours: with user credentials and no quota project gcloud sends no X-Goog-User-Project, and Google bills the call to that shared
project. The fix is ONE place, bench.gke.gcloud_env (the environment builder every gcloud spawn site uses), which sets
CLOUDSDK_BILLING_QUOTA_PROJECT from the project the argv itself names.

No cloud call, no process: subprocess is faked at each spawn site. Three layers:
  1. the derivation (quota_project_of) and the builder (gcloud_env), on every argv shape the bench builds;
  2. every spawn site that runs gcloud actually passes the env (gke.execute, gcevm.gcloud, gcevm.stream, gcp_apis._gcloud_read),
     and an ENUMERATION GUARD over bench/*.py: any function that spawns a process and mentions gcloud must be one of those four
     and must call gcloud_env, so a new spawn site that forgets it fails here;
  3. MUTANTS: the same checks, with the call removed at one site (gcloud_env a no-op, or the call deleted from a site's
     source), go red; and the refusal text when the quota project itself is the cause.
"""

from __future__ import annotations

import ast
import glob
import inspect
import os
import subprocess
import textwrap
from pathlib import Path

import pytest

from bench import candidate, clusterops, durable, gcevm, gcp_apis, gke, nodes, vm606

BENCH = Path(__file__).resolve().parents[1]
PROJECT = "operations-dev-krateo-io"
OTHER = "some-other-project-1"
VAR = gke.QUOTA_PROJECT_ENV


# ─── 1. the derivation and the builder ──────────────────────────────────────

@pytest.mark.parametrize("argv, want", [
    (["gcloud", "compute", "instances", "list", "--project", PROJECT, "--format", "json"], PROJECT),
    (["gcloud", "compute", "instances", "list", f"--project={PROJECT}"], PROJECT),
    (["compute", "instances", "list", "--project", PROJECT], PROJECT),                      # without the leading gcloud
    (["gcloud", "projects", "describe", PROJECT, "--format", "json"], PROJECT),             # the project is positional
    (["gcloud", "projects", "add-iam-policy-binding", PROJECT, "--member", "m"], PROJECT),
    (["gcloud", "storage", "cp", "x", f"gs://{gke.EVIDENCE_BUCKET_PREFIX}{PROJECT}/runs/l/"], PROJECT),
    (["gcloud", "storage", "objects", "list", f"gs://{gke.EVIDENCE_BUCKET_PREFIX}{PROJECT}"], PROJECT),
    # the flags of an ssh stop at `--`: a remote command that spells --project is not the call's project
    (["gcloud", "compute", "ssh", "vm", "--project", PROJECT, "--", "x", "--project", OTHER], PROJECT),
    # no project named: none invented
    (["gcloud", "auth", "print-access-token"], None),
    (["gcloud", "version"], None),
    (["gcloud", "storage", "ls", "gs://some-bucket/x"], None),                             # not the evidence bucket's name
    (["gcloud", "projects", "list"], None),
    (["gcloud", "compute", "ssh", "vm", "--", "--project", PROJECT], None),
    (["gcloud", "compute", "instances", "list", "--project", "NOT_A_PROJECT"], None),     # not a project id
])
def test_the_project_an_argv_names(argv, want):
    assert gke.quota_project_of(argv) == want


def test_the_builder_sets_the_variable_over_a_callers_own():
    env = gke.gcloud_env(["gcloud", "projects", "describe", PROJECT], {VAR: OTHER, "X": "1"})
    assert env[VAR] == PROJECT and env["X"] == "1"      # the call is billed to the project it names


def test_the_builder_composes_with_the_compute_list_property():
    env = gke.gcloud_env(["gcloud", "compute", "disks", "list", "--project", PROJECT], {"X": "1"})
    assert env[VAR] == PROJECT and env["CLOUDSDK_COMPUTE_ALLOW_PARTIAL_ERROR"] == "false" and env["X"] == "1"


def test_inherited_env_stays_inherited_when_nothing_is_named():
    assert gke.gcloud_env(["gcloud", "auth", "print-access-token"], None) is None
    assert gke.gcloud_env(["kubectl", "--project", PROJECT], None) is None       # not gcloud: never touched


def test_inherited_env_becomes_the_process_env_plus_the_variable(monkeypatch):
    monkeypatch.setenv("BENCH_1674_MARK", "1")
    env = gke.gcloud_env(["gcloud", "projects", "describe", PROJECT], None)
    assert env[VAR] == PROJECT and env["BENCH_1674_MARK"] == "1"


def test_every_argv_builder_of_the_bench_names_its_project():
    spec = gke.default_spec("snowplow-bench-r1674")
    zone = "europe-west4-a"
    argvs = [*gke.create_commands(spec), gke.delete_command(spec), gke.project_quotas_command(spec.project),
             gke.region_quotas_command(spec.project, zone), gke.region_list_command("instances", spec.project),
             gke.all_clusters_command(spec.project), clusterops.list_command(spec),
             gcevm.ssh_argv("vm", spec.project, zone, "true"), nodes.describe_command(spec.project, zone, "n"),
             gcp_apis.services_list_argv(spec.project)]
    for argv in argvs:
        full = argv if argv[:1] == ["gcloud"] else ["gcloud", *argv]
        assert gke.quota_project_of(full) == spec.project, full


def test_the_evidence_bucket_name_and_its_project_are_one_rule():
    assert durable.bucket_name(PROJECT) == f"{gke.EVIDENCE_BUCKET_PREFIX}{PROJECT}"
    for argv in (["gcloud", "storage", "objects", "list", f"gs://{durable.bucket_name(PROJECT)}/runs/x/**"],
                 ["gcloud", "storage", "cp", f"gs://{durable.bucket_name(PROJECT)}/m.json", "/tmp/m"]):
        assert gke.quota_project_of(argv) == PROJECT


# ─── 2. every spawn site that runs gcloud passes it ─────────────────────────

class _Stop(Exception):
    pass


def _fake_run(seen):
    def run(argv, *a, **kw):
        seen.append(kw.get("env"))
        return subprocess.CompletedProcess(argv, 0, stdout="{}", stderr="")
    return run


def _sites(monkeypatch):
    """Each spawn site, called once with a project-naming argv under a faked subprocess: {name: the env it spawned with}."""
    got: dict[str, dict | None] = {}
    argv = ["gcloud", "compute", "instances", "list", "--project", PROJECT, "--format", "json"]

    seen: list = []
    monkeypatch.setattr(gke.subprocess, "run", _fake_run(seen))
    gke.execute(argv, dry_run=False, log=lambda _m: None)
    got["gke.execute"] = seen[-1]

    seen = []
    monkeypatch.setattr(gcevm.subprocess, "run", _fake_run(seen))
    gcevm.gcloud(["projects", "describe", PROJECT], timeout=5, quiet=True)
    got["gcevm.gcloud"] = seen[-1]

    seen = []

    def popen(full, *a, **kw):
        seen.append(kw.get("env"))
        raise _Stop()
    monkeypatch.setattr(gcevm.subprocess, "Popen", popen)
    with pytest.raises(_Stop):
        gcevm.stream(gcevm.ssh_argv("vm", PROJECT, "europe-west4-a", "true"), what="t", nbytes=1, bound_s=5, stall_s=5)
    got["gcevm.stream"] = seen[-1]

    seen = []
    monkeypatch.setattr(gcp_apis.subprocess, "run", _fake_run(seen))
    gcp_apis._gcloud_read(gcp_apis.services_list_argv(PROJECT))
    got["gcp_apis._gcloud_read"] = seen[-1]
    return got


def _quota_env_of_every_site(monkeypatch) -> dict[str, str | None]:
    return {k: (v or {}).get(VAR) for k, v in _sites(monkeypatch).items()}


def test_every_gcloud_spawn_site_bills_the_project_it_names(monkeypatch):
    assert _quota_env_of_every_site(monkeypatch) == {
        "gke.execute": PROJECT, "gcevm.gcloud": PROJECT, "gcevm.stream": PROJECT, "gcp_apis._gcloud_read": PROJECT}


SPAWN_ATTRS = {"run", "Popen", "check_output", "check_call", "call", "getoutput", "getstatusoutput"}
#: the spawn sites that run gcloud (function qualified by its module): each must call gke.gcloud_env
GCLOUD_SPAWNERS = {"gke.execute", "gcevm.gcloud", "gcevm.stream", "gcp_apis._gcloud_read"}
#: EVERY other place in bench/*.py that spawns a process, or holds subprocess.run/Popen to be called later (a default argument, a
#: type), and why it is not a gcloud call. A spawn that is on neither list fails the guard, whatever the function says: a new
#: site is classified here, with its reason, or goes through gke.gcloud_env.
NOT_GCLOUD = {
    # kubectl, one argv per call, always a kubectl binary
    **{q: "kubectl" for q in (
        "browser._read_password_from_secret", "cli._gke_context_guard", "cluster.gke_context_guard", "cluster.kubectl",
        "clusterops._read_pods", "data606_parity._kubectl", "flowcontrol._kubectl", "lifecycle._start_port_forward",
        "load606.kubectl_annotate", "load606.kubectl_status_condition", "phases._supervise", "s6browser._kubectl",
        "testvm._kubectl", "verify_serve_stale.run")},
    # helm (a pull from ghcr or a template), through its own bounded runner or an injected `run`
    **{q: "helm" for q in (
        "cli._gate_helm_lockstep", "ghcr_pull.run", "lifecycle._set_cache_via_helm", "noanswer.helm", "cert_manager.preflight",
        "crd_schema.pull", "crd_schema.pull_all", "installer_src.oci_preflight", "installer_src.prepare")},
    # git and gh (GitHub's API), never gcloud
    **{q: "git / gh" for q in ("candidate._git", "candidate.gh_api", "testvm._git", "testvm.make_bundle",
                               "installer_schema_source.ls_remote")},   # git ls-remote of a public repository, no credential helper
    "browser.record_video_to_gif": "ffmpeg",
    "durable.rejudge": "bash run606_stats.sh (the statistics stage; no gcloud in it)",
    "chart_render.helm_template": "helm template of a component chart (#1702)",
    "incluster.run_data606": "python -m bench data606, the in-cluster driver (bench's own entry point)",
    "incluster.launch": "a process whose argv its caller built (kubectl / python); not gcloud",
    "sampler.run": "a sampler's argv from its caller (kubectl); not gcloud",
    # names of the process type only (an annotation or a held handle), no spawn
    **{q: "holds a Popen handle; the spawn is elsewhere on this list" for q in (
        "gcevm._kill", "incluster.__init__", "incluster._kill_group", "phases.__init__", "sampler.__init__",
        "verify_serve_stale.__init__")},
    "diag606.__init__": "an injected `run` defaulting to subprocess.run, used for kubectl reads",
    # the orchestrator VM's own call: `gcloud auth print-access-token` as the orchestrator SA (metadata-server credentials, billed to
    # that SA's project, not a user login), through bench.candidate's runner; it is in NO_PROJECT_CALLS
    "candidate._run": "the orchestrator VM's runner (as its SA); gcloud auth print-access-token is a NO_PROJECT_CALLS call",
}
#: members of NOT_GCLOUD whose text names gcloud although they do not spawn it (a comment, a message)
MAY_NAME_GCLOUD = {"gcevm._kill", "candidate._run", "diag606.__init__", "cli._gke_context_guard", "cluster.gke_context_guard", "ghcr_pull.run",
                   "installer_src.prepare", "installer_src.oci_preflight", "durable.rejudge", "lifecycle._set_cache_via_helm"}


def _functions(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield node


def _own_nodes(fn: ast.AST):
    """The nodes of a function that are its own: not those of a function nested in it (that one is its own site)."""
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        n = stack.pop()
        yield n
        if not isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            stack.extend(ast.iter_child_nodes(n))


def _spawn_owners(src: str) -> dict[str, ast.AST]:
    """{function name: function node} for every function that spawns a process OR names subprocess.<spawner> (a call or a
    reference, e.g. `run=subprocess.run`): the places a process can be started from."""
    tree = ast.parse(src)
    out: dict[str, ast.AST] = {}
    for fn in _functions(tree):
        for n in _own_nodes(fn):
            if isinstance(n, ast.Attribute) and n.attr in SPAWN_ATTRS and isinstance(n.value, ast.Name) \
                    and n.value.id == "subprocess":
                out[fn.name] = fn
    return out


def unguarded_gcloud_spawn_sites(sources: dict[str, str]) -> list[str]:
    """{module: source} -> what the guard refuses: a spawn site that is on neither GCLOUD_SPAWNERS nor NOT_GCLOUD (a new one,
    classified or routed through gke.gcloud_env), a GCLOUD_SPAWNERS site that does not call gcloud_env, a NOT_GCLOUD site
    whose function names gcloud without being listed in MAY_NAME_GCLOUD, and a listed site that no longer exists."""
    bad = []
    seen: set[str] = set()
    for mod, src in sources.items():
        for name, fn in _spawn_owners(src).items():
            q = f"{mod}.{name}"
            seen.add(q)
            text = ast.get_source_segment(src, fn) or ""
            calls_env = any(isinstance(n, ast.Call) and ((isinstance(n.func, ast.Attribute) and n.func.attr == "gcloud_env")
                                                         or (isinstance(n.func, ast.Name) and n.func.id == "gcloud_env"))
                            for n in ast.walk(fn))
            if q in GCLOUD_SPAWNERS:
                if not calls_env:
                    bad.append(f"{q}: spawns gcloud without gke.gcloud_env")
            elif q in NOT_GCLOUD:
                if "gcloud" in text and q not in MAY_NAME_GCLOUD:
                    bad.append(f"{q}: listed as not gcloud ({NOT_GCLOUD[q]}) but its text names gcloud")
            else:
                bad.append(f"{q}: spawns a process and is not classified: route it through gke.gcloud_env (GCLOUD_SPAWNERS) or "
                           f"list it in NOT_GCLOUD with the reason it is not gcloud")
    for q in sorted((GCLOUD_SPAWNERS | set(NOT_GCLOUD)) - seen):
        bad.append(f"{q}: listed, but no longer a spawn site: remove it from the guard's lists")
    return bad


def _sources() -> dict[str, str]:
    return {Path(p).stem: Path(p).read_text() for p in sorted(glob.glob(str(BENCH / "bench" / "*.py")))}


def test_the_enumeration_guard_holds_over_the_whole_bench():
    assert unguarded_gcloud_spawn_sites(_sources()) == []


def test_the_classified_sites_exist():
    src = _sources()
    found = {f"{m}.{n}" for m, s in src.items() for n in _spawn_owners(s)}
    assert GCLOUD_SPAWNERS <= found and set(NOT_GCLOUD) <= found


def test_a_new_spawn_site_that_names_gcloud_fails_the_guard():
    src = _sources()
    src["newmod"] = textwrap.dedent('''
        import subprocess
        def run_it(project):
            return subprocess.run(["gcloud", "projects", "describe", project], capture_output=True)
    ''')
    assert any(b.startswith("newmod.run_it") for b in unguarded_gcloud_spawn_sites(src))


def test_a_new_spawn_site_that_never_says_gcloud_fails_the_guard_too():
    """The earlier guard only saw functions that name gcloud: an argv built elsewhere escaped it. Now every spawn is classified."""
    src = _sources()
    src["newmod"] = textwrap.dedent('''
        import subprocess
        def run_it(argv):
            return subprocess.run(argv, capture_output=True)
    ''')
    assert [b for b in unguarded_gcloud_spawn_sites(src) if b.startswith("newmod.run_it")] \
        and "not classified" in unguarded_gcloud_spawn_sites(src)[0]


def test_a_new_spawn_reference_is_a_spawn_site_too():
    src = _sources()
    src["newmod"] = "import subprocess\ndef make(run=subprocess.run):\n    return run\n"
    assert any(b.startswith("newmod.make") for b in unguarded_gcloud_spawn_sites(src))


def test_mutant_an_unlisted_subprocess_run_in_a_real_module_goes_red():
    src = _sources()
    src["flowcontrol"] += "\n\ndef _sneaky(argv):\n    return subprocess.run(argv)\n"
    bad = unguarded_gcloud_spawn_sites(src)
    assert any(b.startswith("flowcontrol._sneaky") for b in bad)


def test_a_listed_site_that_vanished_is_reported():
    src = _sources()
    src.pop("flowcontrol")
    assert any(b.startswith("flowcontrol._kubectl: listed, but no longer") for b in unguarded_gcloud_spawn_sites(src))


# ─── 3. mutants ──────────────────────────────────────────────────────────────

def test_mutant_the_builder_is_a_no_op_so_every_site_goes_red(monkeypatch):
    monkeypatch.setattr(gke, "gcloud_env", lambda argv, env: env)
    got = _quota_env_of_every_site(monkeypatch)
    assert all(v is None for v in got.values()), got
    with pytest.raises(AssertionError):
        assert got == {"gke.execute": PROJECT, "gcevm.gcloud": PROJECT, "gcevm.stream": PROJECT,
                       "gcp_apis._gcloud_read": PROJECT}


@pytest.mark.parametrize("mod, fn, site", [
    ("gke", "execute", "env=gcloud_env(argv, env)"),
    ("gcevm", "gcloud", "env=gke.gcloud_env(argv, dict(os.environ, **(env or {})))"),
    ("gcevm", "stream", "env=gke.gcloud_env(full, None)"),
    ("gcp_apis", "_gcloud_read", "env=gke.gcloud_env(argv, dict(os.environ, **gke.COMPUTE_LIST_ENV))"),
])
def test_mutant_one_site_drops_the_call_and_the_guard_names_it(mod, fn, site):
    src = _sources()
    assert site in src[mod], f"{mod}.{fn}: the site's call text moved: update this mutant"
    src[mod] = src[mod].replace(site, "env=None")
    bad = unguarded_gcloud_spawn_sites(src)
    assert any(b.startswith(f"{mod}.{fn}:") for b in bad), bad
    assert len([b for b in bad if b.startswith(f"{mod}.")]) == 1       # only that site


def test_mutant_a_site_that_drops_it_is_seen_at_run_time_too(monkeypatch):
    real = gke.gcloud_env
    monkeypatch.setattr(gcp_apis.gke, "gcloud_env",
                        lambda argv, env: dict(os.environ) if argv[:3] == ["gcloud", "services", "list"] else real(argv, env))
    got = _quota_env_of_every_site(monkeypatch)
    assert got["gcp_apis._gcloud_read"] is None and got["gke.execute"] == PROJECT


# ─── the refusal when the quota project itself is the cause ─────────────────

def _project_doc_refusal(monkeypatch, err: str) -> str:
    monkeypatch.setattr(gcevm, "gcloud", lambda *a, **k: (1, "", err))
    with pytest.raises(gcevm.Refused) as e:
        gcevm.project_doc(PROJECT)
    return str(e.value)


def test_the_refusal_names_a_missing_serviceusage_use(monkeypatch):
    msg = _project_doc_refusal(monkeypatch, "ERROR: (gcloud.projects.describe) USER_PROJECT_DENIED: Caller does not have "
                                            "required permission to use project operations-dev-krateo-io; serviceusage.services.use")
    assert "could not be read" in msg and "serviceusage.services.use" in msg and f"quota project {PROJECT}" in msg


def test_the_refusal_says_a_429_is_now_the_projects_own(monkeypatch):
    msg = _project_doc_refusal(monkeypatch, "ERROR: HttpError 429 RESOURCE_EXHAUSTED ReadRequestsPerMinutePerProject")
    assert "could not be read" in msg and f"billed to {PROJECT} itself" in msg and "not gcloud's shared SDK client project" in msg


def test_an_unrelated_failure_keeps_its_refusal_without_a_quota_hint(monkeypatch):
    msg = _project_doc_refusal(monkeypatch, "ERROR: (gcloud.projects.describe) NOT_FOUND")
    assert "could not be read" in msg and "quota project" not in msg and "billed to" not in msg


def test_up_keeps_failing_closed_on_the_first_read():
    """vm606 `up` reads the project first through gcevm.project_doc; that refusal is the one the owner saw, unchanged in kind."""
    src = inspect.getsource(gcevm.project_doc)
    assert "raise Refused" in src and "nothing in it is read as absent" in src


def test_the_no_project_calls_are_the_two_listed():
    assert gke.NO_PROJECT_CALLS == (("auth", "print-access-token"), ("version",))
    for words in gke.NO_PROJECT_CALLS:
        assert gke.quota_project_of(["gcloud", *words]) is None
    assert candidate  # (candidate.py's `gcloud auth print-access-token` runs on the VM as the orchestrator SA: not a user login)
    assert vm606


# ─── fail closed: a gcloud call that names no project raises (never the shared SDK client project, silently) ──────────────

@pytest.mark.parametrize("argv", [
    ["gcloud", "compute", "instances", "list"],
    ["gcloud", "services", "list", "--enabled"],
    ["gcloud", "storage", "cp", "x", "gs://some-custom-bucket/y"],              # a custom bucket names no project
    ["gcloud", "projects", "list"],
    ["gcloud", "compute", "instances", "list", "--project", "NOT_A_PROJECT"],
    ["gcloud", "compute", "ssh", "vm", "--", "--project", PROJECT],            # after `--` is the remote command's
])
def test_a_gcloud_call_that_names_no_project_raises(argv):
    with pytest.raises(gke.NoQuotaProject) as e:
        gke.gcloud_env(argv, None)
    assert "names no project" in str(e.value) and "gcloud " + " ".join(argv[1:3]) in str(e.value)


@pytest.mark.parametrize("argv", [["gcloud", "auth", "print-access-token"], ["gcloud", "version"], ["gcloud", "version", "--format", "json"]])
def test_the_two_listed_calls_may_name_none(argv):
    assert gke.gcloud_env(argv, None) is None


def test_every_executor_raises_for_an_unnamed_project_before_spawning(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("spawned")
    for mod in (gke, gcevm, gcp_apis):
        monkeypatch.setattr(mod.subprocess, "run", boom)
        monkeypatch.setattr(mod.subprocess, "Popen", boom)
    with pytest.raises(gke.NoQuotaProject):
        gke.execute(["gcloud", "compute", "instances", "list"], dry_run=False, log=lambda _m: None)
    with pytest.raises(gke.NoQuotaProject):
        gcevm.gcloud(["compute", "instances", "list"], timeout=5, quiet=True)
    with pytest.raises(gke.NoQuotaProject):
        gcp_apis._gcloud_read(["gcloud", "services", "list", "--enabled"])
    with pytest.raises(gke.NoQuotaProject):
        gcevm.stream(["compute", "ssh", "vm", "--command", "true"], what="t", nbytes=1, bound_s=5, stall_s=5)


def test_a_custom_bucket_call_passes_its_project_explicitly(monkeypatch):
    seen = []
    monkeypatch.setattr(gke.subprocess, "run", _fake_run(seen))
    ok_argv = ["gcloud", "storage", "cp", "x", "gs://a-custom-bucket/y"]
    with pytest.raises(gke.NoQuotaProject):
        durable._gcloud(ok_argv)                                           # no project: refused
    durable._gcloud(ok_argv, project=PROJECT)
    assert seen[-1][VAR] == PROJECT


def test_the_durable_flag_goes_after_the_command_words(monkeypatch):
    got = []
    monkeypatch.setattr(gke, "execute", lambda argv, **kw: (got.append(argv), (0, "")) [1])
    durable._gcloud(["gcloud", "storage", "cp", "x", "gs://a-custom-bucket/y"], project=PROJECT)
    assert got[-1] == ["gcloud", "storage", "cp", "--project", PROJECT, "x", "gs://a-custom-bucket/y"]   # the object URL stays last


def test_the_evidence_bucket_needs_no_explicit_project(monkeypatch):
    seen = []
    monkeypatch.setattr(gke.subprocess, "run", _fake_run(seen))
    durable._gcloud(["gcloud", "storage", "objects", "list", f"gs://{durable.bucket_name(PROJECT)}/runs/x/**"])
    assert seen[-1][VAR] == PROJECT


@pytest.mark.parametrize("builder, args", [
    ("project_quotas_command", (PROJECT,)),
    ("region_list_command", ("instances", PROJECT)),
    ("all_clusters_command", (PROJECT,)),
])
def test_mutant_a_real_builder_that_drops_its_project_makes_the_executor_refuse(monkeypatch, builder, args):
    real = getattr(gke, builder)
    full = real(*args)
    assert gke.quota_project_of(full) == PROJECT
    cut = full.index("--project")
    assert gke.quota_project_of(full[:cut] + full[cut + 2:]) is None
    monkeypatch.setattr(gke, builder, lambda *a, **k: (lambda v: v[:v.index("--project")] + v[v.index("--project") + 2:])(real(*a, **k)))
    monkeypatch.setattr(gke.subprocess, "run", _fake_run([]))
    with pytest.raises(gke.NoQuotaProject):
        gke.execute(getattr(gke, builder)(*args), dry_run=False, log=lambda _m: None)
