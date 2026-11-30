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


SPAWNS = {"run", "Popen", "check_output", "check_call", "call"}
#: the spawn sites that run gcloud (function qualified by its module): each must call gke.gcloud_env
GCLOUD_SPAWNERS = {"gke.execute", "gcevm.gcloud", "gcevm.stream", "gcp_apis._gcloud_read"}


def _functions(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield node


def _spawns(fn: ast.AST) -> list[ast.Call]:
    out = []
    for n in ast.walk(fn):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in SPAWNS \
                and isinstance(n.func.value, ast.Name) and n.func.value.id == "subprocess":
            out.append(n)
    return out


def unguarded_gcloud_spawn_sites(sources: dict[str, str]) -> list[str]:
    """{module: source} -> the spawn sites that run gcloud and do not pass gke.gcloud_env. A site runs gcloud when its function
    names gcloud (a literal "gcloud", or the word in its text) or is one of GCLOUD_SPAWNERS; it is held when it calls gcloud_env.
    A function that spawns and mentions gcloud but is not in GCLOUD_SPAWNERS is a NEW site: it fails until it is classified."""
    bad = []
    for mod, src in sources.items():
        tree = ast.parse(src)
        for fn in _functions(tree):
            sp = _spawns(fn)
            if not sp:
                continue
            q = f"{mod}.{fn.name}"
            text = ast.get_source_segment(src, fn) or ""
            names_gcloud = "gcloud" in text
            calls_env = any(isinstance(n, ast.Call) and ((isinstance(n.func, ast.Attribute) and n.func.attr == "gcloud_env")
                                                         or (isinstance(n.func, ast.Name) and n.func.id == "gcloud_env"))
                            for n in ast.walk(fn))
            if q in GCLOUD_SPAWNERS and not calls_env:
                bad.append(f"{q}: spawns gcloud without gke.gcloud_env")
            elif q not in GCLOUD_SPAWNERS and names_gcloud:
                bad.append(f"{q}: spawns a process and mentions gcloud but is not a classified gcloud spawn site "
                           f"(add it to GCLOUD_SPAWNERS and have it call gke.gcloud_env, or stop it naming gcloud)")
    return bad


def _sources() -> dict[str, str]:
    return {Path(p).stem: Path(p).read_text() for p in sorted(glob.glob(str(BENCH / "bench" / "*.py")))}


def test_the_enumeration_guard_holds_over_the_whole_bench():
    assert unguarded_gcloud_spawn_sites(_sources()) == []


def test_the_classified_sites_exist():
    src = _sources()
    found = {f"{m}.{fn.name}" for m, s in src.items() for fn in _functions(ast.parse(s)) if _spawns(fn)}
    assert GCLOUD_SPAWNERS <= found


def test_a_new_spawn_site_that_names_gcloud_fails_the_guard():
    src = _sources()
    src["newmod"] = textwrap.dedent('''
        import subprocess
        def run_it(project):
            return subprocess.run(["gcloud", "projects", "describe", project], capture_output=True)
    ''')
    assert any(b.startswith("newmod.run_it") for b in unguarded_gcloud_spawn_sites(src))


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
