"""bench/testvm.py (#1338): a disposable GCE VM for a heavy test suite, through its CLI (main(argv)), against
vm606's fake gcloud (tests/fake_vm606.py): the VM is a directory, `compute ssh` runs the module's remote
scripts and byte streams there, `compute instances create` records what was asked. Nothing is created in GCP.

Every test checks at its end that the VM login user's identity-shaped home (fake_vm606.IDENTITY) appears in no
output and no laptop record, and that no gcloud call used --filter or `compute scp`.
"""

from __future__ import annotations

import base64
import hashlib
import http.server
import io
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tarfile
import threading
import time
from pathlib import Path

import pytest

from bench import gcevm, testvm
from tests import fake_vm606

RUN = "oasgen1"
VM = testvm.vm_name(RUN)
PROJECT = "operations-dev-krateo-io"
ZONE = "europe-west3-a"
REPO = "krateo-platformops/oasgen-provider"
BOOT = {"git": "git version 2.47.3", "python3": "Python 3.13.5", "gcc": "gcc (Debian 14.2.0-19) 14.2.0",
        "bash": "GNU bash, version 5.2.37(1)-release"}
SENTINEL = "SENTINEL-CREDENTIAL-never-on-the-vm"
GO = "1.25.11"

_OUTPUT: list[str] = []

FAKE_CURL = r'''#!/usr/bin/env python3
# go.dev and python-build-standalone for the fake VM, as curl -fsSL[o] fetches them: go.dev's download index and
# its archive; GitHub's release list, one release's SHA256SUMS and its CPython archive. The fake VM passes its
# commands none of the test's environment: the archives, the log and the versions are written in here
import hashlib, json, os, sys
TGZ, PYTGZ, STATE, VERSION, PY = "@TGZ@", "@PYTGZ@", "@STATE@", "@VERSION@", "@PY@"
# <state>/go_bad_sum, <state>/pbs_bad_sum: that index lists a sha256 its archive does not have
sum_of = lambda path, kind: "0" * 64 if os.path.exists(f"{STATE}/{kind}_bad_sum") else \
    hashlib.sha256(open(path, "rb").read()).hexdigest()
a = sys.argv[1:]
url = next(x for x in a if x.startswith("https://"))
out = a[a.index("-o") + 1] if "-o" in a else (a[a.index("-fsSLo") + 1] if "-fsSLo" in a else None)
with open(STATE + "/curl.log", "a") as fh:
    fh.write(url + "\n")
tag = "20261110"
pyname = lambda arch: f"cpython-{PY}+{tag}-{arch}-unknown-linux-gnu-install_only.tar.gz"
if "mode=json" in url:
    files = [{"filename": f"go{VERSION}.linux-{arch}.tar.gz", "kind": "archive",
              "sha256": sum_of(TGZ, "go")} for arch in ("amd64", "arm64")]
    body = json.dumps([{"version": "go" + VERSION, "files": files}]).encode()
elif url.startswith("https://api.github.com/"):
    body = json.dumps([{"tag_name": tag, "draft": False, "prerelease": False}] if "page=1" in url else []).encode()
elif url.endswith("/SHA256SUMS"):
    sha = sum_of(PYTGZ, "pbs")
    body = "".join(f"{sha}  {pyname(arch)}\n" for arch in ("x86_64", "aarch64")).encode()
elif "/python-build-standalone/" in url:
    body = open(PYTGZ, "rb").read()
else:
    body = open(TGZ, "rb").read()
if out:
    open(out, "wb").write(body)
else:
    sys.stdout.buffer.write(body)
'''

FAKE_KUBECTL = r'''#!/usr/bin/env python3
# kubectl for the laptop side of --cluster: apply / create token / delete, each logged; the token is JWT-shaped
import base64, json, os, sys, time
a = sys.argv[1:]
with open(os.environ["FAKE_STATE"] + "/kubectl.log", "a") as fh:
    fh.write(json.dumps({"argv": a, "stdin": sys.stdin.read() if "apply" in a else None}) + "\n")
if "token" in a:
    exp = int(time.time()) + int(next(x for x in a if x.startswith("--duration=")).split("=")[1][:-1])
    body = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=")
    print("eyJhbGciOiJSUzI1NiJ9." + body + "." + os.environ["FAKE_TOKEN_SIG"])
'''


PY = "3.12.16"


def _py_tgz(path: Path) -> None:
    """A python-build-standalone install_only archive's shape: python/bin/python3, which says the declared version and
    is otherwise this interpreter (its venv and pip work offline)."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        body = (f'#!/bin/sh\n[ "$1" = --version ] && {{ echo "Python {PY}"; exit 0; }}\n'
                f'exec {shlex.quote(sys.executable)} "$@"\n').encode()
        ti = tarfile.TarInfo("python/bin/python3")
        ti.size, ti.mode = len(body), 0o755
        tf.addfile(ti, io.BytesIO(body))
    path.write_bytes(buf.getvalue())


def _go_tgz(path: Path) -> None:
    """A Go release archive's shape: go/bin/go, which says its version."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        body = f'#!/bin/sh\necho "go version go{GO} linux/amd64"\n'.encode()
        ti = tarfile.TarInfo("go/bin/go")
        ti.size, ti.mode = len(body), 0o755
        tf.addfile(ti, io.BytesIO(body))
    path.write_bytes(buf.getvalue())


@pytest.fixture
def fake(tmp_path, monkeypatch, run_trees):
    st = tmp_path / "gce"
    fake_vm606.install(tmp_path / "bin", st)
    curl = (FAKE_CURL.replace("@TGZ@", str(tmp_path / "go.tgz")).replace("@PYTGZ@", str(tmp_path / "py.tgz"))
            .replace("@STATE@", str(st)).replace("@VERSION@", GO).replace("@PY@", PY))
    _py_tgz(tmp_path / "py.tgz")
    for name, body in (("curl", curl), ("kubectl", FAKE_KUBECTL)):
        (tmp_path / "bin" / name).write_text(body)
        (tmp_path / "bin" / name).chmod(0o755)
    _go_tgz(tmp_path / "go.tgz")
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_STATE", str(st))
    monkeypatch.setenv("FAKE_BOOTSTRAP", json.dumps(BOOT))
    monkeypatch.setenv("FAKE_TOKEN_SIG", SENTINEL)
    home = tmp_path / "laptop"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "laptop-data"))
    for k in ("FAKE_LIST_FAILS", "FAKE_KEEP_DISKS", "FAKE_IAP_DISABLED", "FAKE_SSH_FAIL", "FAKE_SSH_FAIL_TIMES",
              "FAKE_STREAM_STALL", "FAKE_LIMIT_E2_CPUS", "FAKE_FW_DELETE_LOST", "FAKE_INSTANCE_DELETE_LOST",
              "FAKE_INSTANCE_ON_CREATE", "FAKE_CREATE_FAIL", "FAKE_FW_CREATE_FAIL", "FAKE_PROJECT_USAGE_FIREWALLS",
              "FAKE_PROJECT_INFO_FAIL", "FAKE_NOT_READY", "FAKE_OP_DESCRIBE_FAIL"):
        monkeypatch.delenv(k, raising=False)
    _OUTPUT.clear()
    yield st
    records = [p.read_text(errors="replace") for p in (tmp_path / "laptop-data").rglob("*")
               if p.is_file() and p.suffix in (".json", ".log", ".sh")]
    for text in [*_OUTPUT, *records]:
        assert fake_vm606.IDENTITY not in text, text[-2000:]
        assert SENTINEL not in text, text[-2000:]              # the cluster token never reaches the laptop's record
    calls = fake_vm606.calls(st)
    assert not [c for c in calls if "--filter" in c["argv"]]
    assert not [c for c in calls if c["argv"][:2] == ["compute", "scp"]]     # every transfer is an ssh stream


def _run(capsys, *argv) -> tuple[int, str, str]:
    rc = testvm.main(list(argv))
    out, err = capsys.readouterr()
    _OUTPUT.extend([out, err])
    return rc, out, err


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), "-c", "user.email=t@example.invalid", "-c", "user.name=t", *args],
                          check=True, capture_output=True, text=True).stdout.strip()


def _repo(tmp_path, origin: str = f"https://github.com/{REPO}.git", files: dict | None = None,
          go: bool = True) -> tuple[Path, str]:
    """A clone of REPO's stand-in: a go.mod (go line and toolchain line; none when not `go`), a package; returns
    (clone, its commit)."""
    r = tmp_path / "clone"
    r.mkdir()
    subprocess.run(["git", "init", "-q", str(r)], check=True)
    mods = {"go.mod": f"module example.com/x\n\ngo 1.25.6\n\ntoolchain go{GO}\n",
            "tools/go.mod": "module example.com/x/tools\n\ngo 1.22\n"} if go else {}
    for rel, body in {**mods, "pkg/a.go": "package pkg\n", **(files or {})}.items():
        (r / rel).parent.mkdir(parents=True, exist_ok=True)
        if isinstance(body, bytes):
            (r / rel).write_bytes(body)
        else:
            (r / rel).write_text(body)
    _git(r, "add", "-A")
    _git(r, "commit", "-q", "-m", "c1")
    _git(r, "remote", "add", "origin", origin)
    _git(r, "update-ref", "refs/remotes/origin/main", "HEAD")           # as a fetch of origin leaves it
    return r, _git(r, "rev-parse", "HEAD")


def _commit(r: Path, files: dict) -> str:
    for rel, body in files.items():
        (r / rel).parent.mkdir(parents=True, exist_ok=True)
        (r / rel).write_text(body)
    _git(r, "add", "-A")
    _git(r, "commit", "-q", "-m", "next")
    _git(r, "update-ref", "refs/remotes/origin/main", "HEAD")           # pushed
    return _git(r, "rev-parse", "HEAD")


def _up_args(clone, sha, *extra, session="6", parallelism="4"):
    return ["up", "--run", RUN, "--repo", REPO, "--clone", str(clone), "--sha", sha, "--parallelism", parallelism,
            "--session-hours", session, "--zone", ZONE, "--poll-s", "0", *extra]


def _srv(fake) -> Path:
    return fake / "vm" / VM / "srv"


def _rundir(fake) -> Path:
    return _srv(fake) / RUN


def _state() -> dict:
    return json.loads((testvm.state_dir(RUN) / "state.json").read_text())


def _verbs(st) -> list[str]:
    return [" ".join(c["argv"][:3]) for c in fake_vm606.calls(st)]


def _up(fake, capsys, tmp_path, **kw):
    clone, sha = _repo(tmp_path, **kw)
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 0, err + out
    return clone, sha, out


# ─── the bundle: exactly the SHA's tree ─────────────────────────────────────

def test_the_bundle_holds_exactly_the_shas_tree_and_nothing_of_the_working_tree(tmp_path):
    clone, sha1 = _repo(tmp_path, files={".gitignore": "*.secret\n"})
    sha2 = _commit(clone, {"pkg/b.go": "package pkg\n// two\n"})
    # the working tree holds what no commit does: an edit, an untracked and an ignored file
    (clone / "pkg" / "a.go").write_text("package pkg\n// uncommitted\n")
    (clone / ".env").write_text(SENTINEL)
    (clone / "x.secret").write_text(SENTINEL)
    out = tmp_path / "b1.bundle"
    b = testvm.make_bundle(str(clone), sha1, [], out)
    assert b["bytes"] == out.stat().st_size and b["sha256"] == hashlib.sha256(out.read_bytes()).hexdigest()
    assert SENTINEL.encode() not in out.read_bytes()
    # its one head is the SHA asked (not the clone's HEAD, sha2, of which sha1 is an ancestor)
    assert _git(clone, "bundle", "list-heads", str(out)) == f"{sha1} refs/heads/testvm"
    vm = tmp_path / "vm-checkout"
    subprocess.run(["git", "init", "-q", str(vm)], check=True)
    _git(vm, "fetch", "-q", str(out), f"refs/heads/testvm:refs/testvm/{sha1}")
    _git(vm, "checkout", "-q", "--detach", sha1)
    assert _git(vm, "rev-parse", "HEAD") == sha1                       # the SHA asked, not the clone's HEAD (sha2)
    assert _git(vm, "rev-parse", "HEAD^{tree}") == _git(clone, "rev-parse", f"{sha1}^{{tree}}")
    assert _git(vm, "ls-tree", "-r", "HEAD") == _git(clone, "ls-tree", "-r", sha1)
    assert not (vm / ".env").exists() and (vm / "pkg" / "a.go").read_text() == "package pkg\n"
    # a later push carries only what the VM lacks, and needs what it has
    out2 = tmp_path / "b2.bundle"
    testvm.make_bundle(str(clone), sha2, [sha1], out2)
    empty = tmp_path / "empty"
    subprocess.run(["git", "init", "-q", str(empty)], check=True)
    assert subprocess.run(["git", "-C", str(empty), "bundle", "verify", str(out2)], capture_output=True).returncode != 0
    _git(vm, "bundle", "verify", str(out2))                            # its prerequisite is sha1, which the VM has
    _git(vm, "fetch", "-q", str(out2), f"refs/heads/testvm:refs/testvm/{sha2}")
    assert _git(vm, "rev-parse", f"{sha2}^{{tree}}") == _git(clone, "rev-parse", f"{sha2}^{{tree}}")
    assert out2.stat().st_size < out.stat().st_size + 400
    assert "testvm" not in _git(clone, "for-each-ref")                  # the clone was never written


# ─── provenance: the clone must be of the repo the caller declares ──────────

@pytest.mark.parametrize("origin", [
    f"https://github.com/{REPO}.git", f"git@github.com:{REPO}.git", f"ssh://git@github.com/{REPO}",
    "https://x-access-token:" + SENTINEL + "@github.com/Krateo-Platformops/oasgen-provider.git"])
def test_an_origin_in_any_form_that_resolves_to_the_declared_repo_is_accepted_and_recorded_without_userinfo(
        tmp_path, origin):
    clone, sha = _repo(tmp_path, origin=origin)
    src = testvm.source(str(clone), REPO, sha)
    assert src["repo"] == f"github.com/{REPO}" and src["sha"] == sha
    assert src["tree"] == _git(clone, "rev-parse", f"{sha}^{{tree}}")
    assert SENTINEL not in src["origin"] and "github.com" in src["origin"]


@pytest.mark.parametrize("origin", [
    "https://github.com/krateoplatformops/oasgen-provider.git",      # the no-hyphen org's stale twin
    "git@github.com:krateo-platformops/oasgen-providers.git", "https://gitlab.com/krateo-platformops/oasgen-provider",
    "/srv/mirrors/oasgen-provider.git"])
def test_a_clone_whose_origin_is_not_the_declared_repo_is_refused_at_bundle_time(fake, capsys, tmp_path, origin):
    clone, sha = _repo(tmp_path, origin=origin)
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and "refusing to bundle it" in err and f"not github.com/{REPO} (--repo)" in err
    assert fake_vm606.calls(fake) == []                                   # before anything in GCP
    assert not (testvm.state_dir(RUN) / "state.json").exists()


# ─── the toolchain: derived from the repo ───────────────────────────────────

WORKFLOW = """
name: ci
on: [push]
jobs:
  t:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: tools
    steps:
      - uses: actions/checkout@v5
      - uses: actions/setup-go@v6
        with: {go-version-file: go.mod}
      - uses: actions/setup-node@v4
        with: {node-version: "22"}
      - uses: actions/setup-python@v5
        with: {python-version: "3.12"}
      - name: deps
        run: python -m pip install -r requirements.txt -c ../constraints.txt --index-url https://pypi.example pyyaml
      - run: go test ./...
"""
PY_FILES = {".github/workflows/ci.yaml": WORKFLOW, "tools/requirements.txt": "", "constraints.txt": ""}


def test_the_toolchain_is_read_from_the_shas_tree(tmp_path):
    clone, sha = _repo(tmp_path, files=PY_FILES)
    tc = testvm.toolchain(str(clone), sha)
    assert tc["go"] == GO and tc["go_from"] == ["go.mod"]                 # the highest: go.mod's toolchain line
    assert tc["python"] == "3.12" and tc["python_from"] == [".github/workflows/ci.yaml"]
    # the files the pip step names, each in its working-directory; a package outside them is no declaration
    assert tc["requirements"] == [
        {"workflow": ".github/workflows/ci.yaml", "dir": "tools", "step": 0, "flag": "-r", "file": "tools/requirements.txt"},
        {"workflow": ".github/workflows/ci.yaml", "dir": "tools", "step": 0, "flag": "-c", "file": "constraints.txt"}]
    assert tc["not_installed"] == ["pyyaml"]                             # the index URL is an option's value
    assert tc["not_provided"] == ["actions/setup-go (.github/workflows/ci.yaml)",
                                  "actions/setup-node (.github/workflows/ci.yaml)"]
    assert testvm.go_release("1.22") == "1.22.0" and testvm.go_release("1.20") == "1.20"
    # a later SHA that moves the toolchain line moves the derivation: nothing is pinned here
    sha2 = _commit(clone, {"go.mod": "module example.com/x\n\ngo 1.26.1\n"})
    assert testvm.toolchain(str(clone), sha2)["go"] == "1.26.1"


@pytest.mark.parametrize("files, why", [
    ({}, "declares no toolchain: no go.mod, and no actions/setup-python"),
    ({".github/workflows/ci.yaml": WORKFLOW.replace("-r requirements.txt -c ../constraints.txt ", "")},
     "declares Python 3.12 but no requirements: no pip step names a requirement file (-r"),
    ({".github/workflows/ci.yaml": WORKFLOW.replace("      - uses: actions/setup-python@v5\n        with: "
                                                    "{python-version: \"3.12\"}\n", ""), **{
        k: v for k, v in PY_FILES.items() if k != ".github/workflows/ci.yaml"}},
     "installs Python packages but declares no python-version"),
    ({**PY_FILES, "tools/uv.lock": ""}, "tools/uv.lock: a lock file of another tool"),
    ({".github/workflows/ci.yaml": WORKFLOW}, "names tools/requirements.txt, which is not in the tree"),
])
def test_a_repo_that_declares_no_toolchain_or_python_without_its_requirements_refuses_naming_it(tmp_path, files, why):
    clone, sha = _repo(tmp_path, files=files, go=bool(files))
    with pytest.raises(testvm.Refused, match=re.escape(why)):
        testvm.toolchain(str(clone), sha)


def test_workflows_that_disagree_on_python_refuse_until_one_is_named(tmp_path):
    other = WORKFLOW.replace('"3.12"', '"3.11"')
    clone, sha = _repo(tmp_path, files={**PY_FILES, ".github/workflows/old.yml": other})
    with pytest.raises(testvm.Refused, match=r"different Pythons \(3.11: .github/workflows/old.yml; 3.12: "):
        testvm.toolchain(str(clone), sha)
    assert testvm.toolchain(str(clone), sha, ".github/workflows/old.yml")["python"] == "3.11"
    with pytest.raises(testvm.Refused, match="not a workflow"):
        testvm.toolchain(str(clone), sha, ".github/workflows/nope.yaml")


# ─── up: no credentials, disposable, sized, quota first ─────────────────────

def test_create_flags_are_exactly_the_as_made_fields_and_carry_no_service_account():
    argv = testvm.create_command(RUN, PROJECT, ZONE, "e2-standard-4", "/s.sh", "2026-11-11T20:00:00Z")
    flags = {f for f in argv if f.startswith("--")}
    assert flags == {f for fl in testvm.INSTANCE_FIELDS.values() for f in fl if f.startswith("--")}
    assert set(testvm.instance_want(RUN, PROJECT, ZONE, "e2-standard-4", "x")) == set(testvm.INSTANCE_FIELDS)
    assert "--no-service-account" in argv and "--no-scopes" in argv
    assert "--service-account" not in argv and "--scopes" not in argv
    assert argv[argv.index("--labels") + 1] == f"owner=snowplow-testvm,testvm=true,run={RUN}"
    assert argv[argv.index("--instance-termination-action") + 1] == "DELETE"


def test_the_deadline_is_set_once_at_up_and_nothing_moves_it(capsys):
    with pytest.raises(SystemExit):
        testvm.main(["extend", "--run", RUN, "--hours", "3", "--yes"])       # no such subcommand
    assert "invalid choice: 'extend'" in capsys.readouterr().err
    assert not [c for c in vars(testvm) if "extend" in c.lower()]
    for gone in ("FETCH_WINDOW_S", "KILL_GRACE_S", "BOOTSTRAP_TIMEOUT_S", "PREPARE_TIMEOUT_S", "CLUSTER_PROBE_BOUND_S",
                 "SSH_READY_TIMEOUT_S", "MAX_SESSION_HOURS"):
        assert not hasattr(testvm, gone)                                   # no fixed window: each derives
    assert not hasattr(gcevm, "PROBE_BOUND_S")


def test_up_dry_prints_the_vm_and_creates_nothing(fake, capsys, tmp_path):
    clone, sha = _repo(tmp_path)
    rc, out, err = _run(capsys, *_up_args(clone, sha, parallelism="5"))
    assert rc == 0, err
    create = next(ln for ln in out.splitlines() if ln.startswith("DRY-RUN: gcloud compute instances create"))
    assert "--machine-type e2-standard-8" in create                  # the smallest e2-standard with >= 5 vCPU
    assert "--no-service-account --no-scopes" in create and "--termination-time 20" in create
    assert "E2_CPUS" in out                                           # the quota, read first
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]
    assert not (testvm.state_dir(RUN) / "state.json").exists()


def test_up_refuses_parallelism_no_e2_type_has_and_a_vm_the_quota_cannot_hold(fake, capsys, tmp_path, monkeypatch):
    clone, sha = _repo(tmp_path)
    rc, _o, err = _run(capsys, *_up_args(clone, sha, parallelism="33"))
    assert rc == 2 and "lists no e2-standard type with 33 vCPU or more" in err
    monkeypatch.setenv("FAKE_LIMIT_E2_CPUS", "4")
    rc, _o, err = _run(capsys, *_up_args(clone, sha, "--yes", parallelism="8"))
    assert rc == 2 and "does not fit" in err and "E2_CPUS" in err
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]


def test_up_makes_a_vm_with_no_credentials_and_pushes_the_exact_sha(fake, capsys, tmp_path):
    t0 = time.time()
    clone, sha, out = _up(fake, capsys, tmp_path)
    st = _state()
    inst = json.loads((fake / "instances" / f"{VM}.json").read_text())
    assert inst["serviceAccounts"] == []                              # no metadata token on the VM
    assert inst["labels"] == {"owner": "snowplow-testvm", "testvm": "true", "run": RUN}
    assert inst["scheduling"]["instanceTerminationAction"] == "DELETE"
    got = gcevm.epoch(inst["scheduling"]["terminationTime"])
    assert t0 + 6 * 3600 - 1 <= got <= time.time() + 6 * 3600                 # exactly the declared --session-hours
    assert gcevm.utc(inst["scheduling"]["terminationTime"]) == st["terminates_at"] == \
        st["made"]["instance"]["terminationTime"]
    assert st["machine"]["name"] == "e2-standard-4" and "ceiling" not in st
    # record before create: the as-made was on the laptop before the first create call
    assert st["made"]["instance"]["serviceAccounts"] == []
    src = _rundir(fake) / "src"
    assert _git(src, "rev-parse", "HEAD") == sha and _git(src, "status", "--porcelain") == ""
    assert _git(src, "rev-parse", "HEAD^{tree}") == st["checkout"]["tree"] == _git(clone, "rev-parse", f"{sha}^{{tree}}")
    assert st["checkout"]["repo"] == f"github.com/{REPO}" and st["checkout"]["origin"] == f"https://github.com/{REPO}.git"
    assert st["checkout"]["go_version"] == f"go version go{GO} linux/amd64"     # from go.dev's index, sha256 checked
    assert f"RUN: push of {sha}: checkout verified" in out
    assert re.search(r"bundle transfer: \d+ bytes, bound \d+ s, stall \d+ s", out)
    assert not (testvm.state_dir(RUN) / f"{sha}.bundle").exists()     # the laptop keeps no copy


def test_a_run_name_is_used_once(fake, capsys, tmp_path):
    clone, sha, _ = _up(fake, capsys, tmp_path)
    rc, _o, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched")
    assert rc == 0, err
    n = len([v for v in _verbs(fake) if "instances create" in v])
    rc, _o, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and f"run {RUN} is in use: its record" in err and "used once" in err
    assert len([v for v in _verbs(fake) if "instances create" in v]) == n


def test_a_run_name_another_instance_claims_by_label_is_in_use(fake, capsys, tmp_path):
    clone, sha = _repo(tmp_path)
    fake_vm606.put_instance(fake, "someone-else", {"run": RUN}, "2030-01-01T00:00:00Z", zone="europe-west1-b")
    rc, _o, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and "instance someone-else (europe-west1-b)" in err
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]


# ─── no credential file is ever copied ──────────────────────────────────────

def test_no_credential_file_ever_reaches_the_vm(fake, capsys, tmp_path):
    home = Path(os.environ["HOME"])
    for rel in (".config/gcloud/application_default_credentials.json", ".config/gcloud/credentials.db",
                ".config/snowplow-bench/ghcr-pull.env", ".docker/config.json", ".kube/config", ".netrc",
                ".git-credentials", ".ssh/id_ed25519"):
        (home / rel).parent.mkdir(parents=True, exist_ok=True)
        (home / rel).write_text(SENTINEL)
        (home / rel).chmod(0o600)
    clone, sha = _repo(tmp_path, files={".gitignore": "*.key\n"})
    (clone / "deploy.key").write_text(SENTINEL)                       # ignored, never committed
    (clone / ".env").write_text(SENTINEL)                             # untracked
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 0, err + out
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "bash", "-c", "env; ls -la ~")
    assert rc == 0, err + out
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    on_vm = [p for p in (fake / "vm" / VM).rglob("*") if p.is_file()]
    assert on_vm and not [p for p in on_vm if SENTINEL.encode() in p.read_bytes()]
    streams = [c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:2] == ["compute", "ssh"]]
    commands = [a[a.index("--command") + 1] for a in streams]
    # the laptop's paths never appear in what reaches the VM; only the probe and the bundle travel up
    assert not [c for c in commands if str(home) + os.sep in c or str(clone) + os.sep in c]
    uploads = [c for c in commands if "head -c" in c and ".part" in c]
    assert len(uploads) == 2 and "incoming/probe" in uploads[0] and f"incoming/{sha}.bundle" in uploads[1]
    create = next(c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:3] == ["compute", "instances", "create"])
    assert "--no-service-account" in create and not [x for x in create if str(home) + os.sep in x]
    inst = json.loads((fake / "instances" / f"{VM}.json").read_text())
    assert {i["key"]: i["value"] for i in inst["metadata"]["items"]} == {
        "enable-oslogin": "TRUE", "block-project-ssh-keys": "TRUE", "startup-script": testvm.startup_script()}
    stdout = (testvm.state_dir(RUN) / "results" / "1" / "stdout.log").read_text()
    assert SENTINEL not in stdout and "TESTVM_RESULTS=" in stdout


# ─── run: many runs on one VM, results, budget, host health ─────────────────

JUNIT = '<?xml version="1.0"?><testsuites><testsuite name="x" tests="1"><testcase name="a"/></testsuite></testsuites>'


def test_many_runs_on_one_vm_each_with_its_results_and_the_session_survives(fake, capsys, tmp_path):
    clone, sha, _ = _up(fake, capsys, tmp_path)
    junit_cmd = (f"echo out-1; echo err-1 >&2; mkdir -p pkg/report; printf '%s' {shlex.quote(JUNIT)} > "
                 f"pkg/report/junit.xml; go version")
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "bash", "-c", junit_cmd)
    assert rc == 0, err + out
    assert re.search(r"^RUN: start: run 1 of [0-9a-f]{12} on testvm-oasgen1, detached", out, re.M)
    assert re.search(r"^RUN: command: exit 0 in [0-9.]+ s \(budget 300 s\)$", out, re.M)
    assert "RUN: junit: 1 file(s)" in out
    assert re.search(r"^RUN: host health at start: load [0-9./]+ on \d+ CPU", out, re.M)
    assert re.search(r"^RUN: host health at end: load", out, re.M)
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "bash", "-c", "echo two; exit 3")
    assert rc == 1 and "RUN: command: exit 3" in out and "NOT RUN: junit: the command wrote no JUnit XML" in out
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    r1 = testvm.state_dir(RUN) / "results" / "1"
    assert (r1 / "stdout.log").read_text().startswith("out-1\n") and "err-1" in (r1 / "stderr.log").read_text()
    assert f"go version go{GO}" in (r1 / "stdout.log").read_text()        # the repo's Go, first on PATH
    assert (r1 / "junit" / "pkg" / "report" / "junit.xml").read_text() == JUNIT
    header = json.loads((r1 / "header.json").read_text())
    assert header["repo"] == f"github.com/{REPO}" and header["origin"] == f"https://github.com/{REPO}.git"
    assert header["sha"] == sha and header["tree"] == _git(clone, "rev-parse", f"{sha}^{{tree}}")
    host = json.loads((r1 / "host.json").read_text())
    for at in ("start", "end"):
        assert set(host[at]) >= {"load", "cpus", "mem_available_kb", "cpu_jiffies"}
    assert json.loads((testvm.state_dir(RUN) / "results" / "2" / "done.json").read_text())["command"]["rc"] == 3
    st = _state()
    assert [r["fetched"] for r in st["runs"]] == [True, True]
    assert len([v for v in _verbs(fake) if "instances create" in v]) == 1     # one VM for the whole session


@pytest.mark.serial  # #1166/#1174: bounds the run's wall clock by a multiple of its budget
def test_a_command_past_its_budget_is_stopped_with_its_whole_process_group(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    budget_s = 12
    t0 = time.monotonic()
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", str(budget_s / 60), "--", "bash", "-c",
                        "trap '' TERM; sleep 600 & sleep 600; wait")
    took = time.monotonic() - t0
    assert rc == 1, err + out
    assert f"RUN: command: stopped at its budget of {budget_s} s (its process group killed" in out
    cmd = json.loads((_rundir(fake) / "runs" / "1" / "command.json").read_text())
    # relative to the budget, never an additive allowance: the command never outlives its budget, and the whole
    # run (SSH, start, kill, its records) stays inside twice it
    assert cmd["ended"] == "budget" and cmd["elapsed_s"] <= budget_s
    assert took < 2 * budget_s, took
    pid = int((_rundir(fake) / "runs" / "1" / "pid.cmd").read_text())
    with pytest.raises(ProcessLookupError):
        os.killpg(pid, 0)                                             # nothing it started outlives it


def test_run_refuses_a_budget_the_vm_does_not_outlive(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "600", "--", "true")
    assert rc == 2 and "does not fit" in err and "a longer session is `down`, then `up` with a new --run" in err
    assert _state()["runs"] == []


def test_push_moves_the_same_vm_to_a_later_sha_with_its_own_toolchain(fake, capsys, tmp_path):
    clone, sha1, _ = _up(fake, capsys, tmp_path)
    sha2 = _commit(clone, {"pkg/a.go": "package pkg\n// fixed\n", **PY_FILES})
    (_rundir(fake) / "src" / "build-output.bin").write_text("left by run 1")        # an untracked build output
    rc, out, err = _run(capsys, "push", "--run", RUN, "--repo", REPO, "--clone", str(clone), "--sha", sha2)
    assert rc == 0, err + out
    assert "(1 earlier SHA(s) as prerequisites)" in out
    assert "NOT PROVIDED: actions/setup-node (.github/workflows/ci.yaml)" in out
    assert "NOT INSTALLED: pyyaml" in out
    src = _rundir(fake) / "src"
    assert _git(src, "rev-parse", "HEAD") == sha2 and not (src / "build-output.bin").exists()
    st = _state()
    # the declared Python: the newest 3.12 of python-build-standalone, its sha256 from the release's SHA256SUMS
    assert st["checkout"]["sha"] == sha2 and st["checkout"]["python_version"] == f"Python {PY}"
    assert f"testvm: CPython from python-build-standalone 20261110: cpython-{PY}+20261110-" in out
    assert "testvm: pip install -r tools/requirements.txt -c constraints.txt (.github/workflows/ci.yaml)" in out
    assert (_rundir(fake) / "venv" / "bin" / "python").exists()
    curls = (fake / "curl.log").read_text().splitlines()
    assert not [u for u in curls if "pypi" in u or "uv" in u.split("/")[-1]]   # no installer fetched from PyPI
    assert [p["sha"] for p in st["pushes"]] == [sha1, sha2]
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "cat", "pkg/a.go")
    assert rc == 0 and "exit 0" in out


@pytest.mark.parametrize("bad, why", [("go", f"go{GO}.linux-"), ("pbs", f"cpython-{PY}+20261110-")])
def test_a_toolchain_archive_whose_sha256_is_not_its_indexs_is_refused(fake, capsys, tmp_path, bad, why):
    clone, sha = _repo(tmp_path, files=PY_FILES)
    (fake / f"{bad}_bad_sum").write_text("")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and why in err and "arrived with sha256" in err and "0" * 64 in err
    assert "checkout" not in _state()


def test_push_refuses_while_a_run_is_running(fake, capsys, tmp_path):
    clone, _sha, _ = _up(fake, capsys, tmp_path)
    res = _rundir(fake) / "runs" / "1"
    res.mkdir(parents=True)
    p = subprocess.Popen(["sleep", "30"])
    try:
        (res / "pid").write_text(str(p.pid))
        sha2 = _commit(clone, {"pkg/c.go": "package pkg\n"})
        rc, _o, err = _run(capsys, "push", "--run", RUN, "--repo", REPO, "--clone", str(clone), "--sha", sha2)
        assert rc == 2 and "run 1 is still running: push once it has ended" in err
    finally:
        p.kill()
        p.wait()


# ─── transfers: bounded, a stall refused by name ────────────────────────────

def _ssh_calls(fake) -> int:
    return len([c for c in fake_vm606.calls(fake) if c["argv"][:2] == ["compute", "ssh"]])


@pytest.mark.serial  # #1166/#1174: asserts the refusal inside its bound and stall window, on the wall clock
def test_a_stalled_bundle_upload_is_refused_by_name_within_its_bound(fake, capsys, tmp_path, monkeypatch):
    clone, sha = _repo(tmp_path, files={"blob.bin": os.urandom(3 << 20)})       # beyond any pipe's buffer
    # up's ssh calls: the bootstrap marker (1), the run's directory (2), the round trip (3), the upload probe (4),
    # the bundle (5)
    monkeypatch.setenv("FAKE_STREAM_STALL", "5:131072")
    seen = {}
    real = gcevm.stream

    def spy(argv, **kw):
        if kw["what"] == "the bundle transfer":
            seen.update(kw, t0=time.monotonic())
        return real(argv, **kw)
    monkeypatch.setattr(gcevm, "stream", spy)
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    took = time.monotonic() - seen["t0"]
    assert rc == 2, out
    assert re.search(r"the bundle transfer stalled at \d+ of \d+ bytes \(no byte moved for \d+ s, 8x the probe\)", err)
    assert took < seen["bound_s"] and took < seen["stall_s"] + 5
    assert "checkout" not in _state()


def test_a_stalled_results_download_is_refused_and_nothing_is_kept(fake, capsys, tmp_path, monkeypatch):
    _up(fake, capsys, tmp_path)
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "true")
    assert rc == 0, err
    n = _ssh_calls(fake)
    # fetch's ssh calls: the pack (n+1), the round trip (n+2), the download probe (n+3), the archive (n+4)
    monkeypatch.setenv("FAKE_STREAM_STALL", f"{n + 4}:0")
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 2 and re.search(r"the results transfer stalled at 0 of \d+ bytes", err)
    assert not (testvm.state_dir(RUN) / "results").exists() and _state()["runs"][0]["fetched"] is False
    monkeypatch.delenv("FAKE_STREAM_STALL")
    rc, out, err = _run(capsys, "fetch", "--run", RUN)                  # a retry starts clean, and completes
    assert rc == 0 and "verified" in out


@pytest.mark.serial  # #1166/#1174: asserts the refusal `< 10` s of wall clock
def test_a_transfer_that_completes_passes_and_one_slower_than_its_bound_is_refused(tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.write_bytes(os.urandom(1 << 20))
    dst = tmp_path / "dst"
    p = tmp_path / "g"
    p.mkdir()
    (p / "gcloud").write_text("#!/bin/sh\nexec cat \"$1\"\n")
    (p / "gcloud").chmod(0o755)
    monkeypatch.setenv("PATH", f"{p}{os.pathsep}{os.environ['PATH']}")
    rc, _o, _e = gcevm.stream([str(src), "--project", "p"], what="the copy", nbytes=1 << 20, bound_s=60, stall_s=60, dst=str(dst))
    assert rc == 0 and dst.read_bytes() == src.read_bytes()
    # a trickle: bytes keep moving (no stall), slower than the bound allows
    (p / "gcloud").write_text("#!/bin/sh\nwhile :; do head -c 1024 \"$1\"; sleep 0.2; done\n")
    t0 = time.monotonic()
    with pytest.raises(gcevm.Refused, match=r"the copy ran past its bound of 2 s at \d+ of 1048576 bytes"):
        gcevm.stream([str(src), "--project", "p"], what="the copy", nbytes=1 << 20, bound_s=2, stall_s=60, dst=str(dst))
    assert time.monotonic() - t0 < 10


def test_the_bound_and_the_stall_window_scale_with_the_measured_rate():
    fast, slow = gcevm.Rate(4 << 20, 1.0), gcevm.Rate(4 << 20, 10.0)
    assert slow.bound_s(100 << 20) == 10 * fast.bound_s(100 << 20)
    assert fast.bound_s(100 << 20) == gcevm.SLACK * 1.0 * (1 + 25)
    assert slow.stall_s() == 10 * fast.stall_s() == gcevm.SLACK * 10.0


# ─── down: the whole VM, verified ───────────────────────────────────────────

def test_down_deletes_the_whole_vm_its_disk_and_rules_and_verifies(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "true")
    rc, _o, err = _run(capsys, "down", "--run", RUN, "--yes")
    assert rc == 2 and "not fetched" in err                                # results are not lost silently
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched")
    assert rc == 0, err + out
    assert not (fake / "instances" / f"{VM}.json").exists() and not (fake / "disks" / f"{VM}.json").exists()
    assert not list((fake / "firewalls").glob("*.json")) and not (fake / "vm" / VM).exists()
    assert "gone and verified" in out and _state()["deleted_at"]
    delete = next(c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:3] == ["compute", "instances", "delete"])
    assert delete[delete.index("--delete-disks") + 1] == "all"


def test_down_deletes_what_drifted_and_reports_it(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    p = fake / "instances" / f"{VM}.json"
    inst = json.loads(p.read_text())
    inst["metadata"]["items"].append({"key": "ssh-keys", "value": "someone:ssh-ed25519 AAAA"})
    p.write_text(json.dumps(inst))
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "true")
    assert rc == 2 and "not as up made it" in err and "ssh-keys" in err      # trusted nowhere else
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes")
    assert rc == 0, err + out
    assert "WARNING: drifted since up, deleted all the same: instance testvm-oasgen1 metadata: ssh-keys" in out
    assert _state()["down_drift"] and not p.exists()


@pytest.mark.parametrize("lost, why", [("FAKE_INSTANCE_DELETE_LOST", "still answers"),
                                       ("FAKE_FW_DELETE_LOST", "remain after their delete"),
                                       ("FAKE_KEEP_DISKS", "remain: delete them by hand")])
def test_down_verifies_each_delete_and_refuses_one_that_did_not_happen(fake, capsys, tmp_path, monkeypatch, lost, why):
    _up(fake, capsys, tmp_path)
    monkeypatch.setenv(lost, "1")
    rc, _o, err = _run(capsys, "down", "--run", RUN, "--yes")
    assert rc == 2 and why in err
    assert "deleted_at" not in _state()


# ─── a disposable GKE cluster: a scoped token, revoked at down ──────────────

def _gke(fake, name="snowplow-bench-oasgen", **labels):
    (fake / "gke").mkdir(exist_ok=True)
    rl = {**{"purpose": "snowplow-bench", "issue": "606", "created-by": "bench-gke", "ttl-expires": "2000000000"},
          **labels}
    (fake / "gke" / f"{name}.json").write_text(json.dumps({
        "name": name, "location": "europe-west3", "endpoint": "34.1.2.3", "resourceLabels": rl,
        "masterAuth": {"clusterCaCertificate": base64.b64encode(b"CA").decode()}}))


def test_run_cluster_hands_the_suite_a_scoped_kubeconfig_and_down_revokes_it(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    _gke(fake)
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--cluster", "snowplow-bench-oasgen",
                        "--cluster-location", "europe-west3", "--", "bash", "-c", 'echo "KC=$KUBECONFIG"')
    assert rc == 0, err + out
    kc = _rundir(fake) / "kube" / "snowplow-bench-oasgen.json"
    assert stat.S_IMODE(kc.stat().st_mode) == 0o600
    cfg = json.loads(kc.read_text())
    assert cfg["clusters"][0]["cluster"]["server"] == "https://34.1.2.3" and SENTINEL in cfg["users"][0]["user"]["token"]
    assert f"KC={testvm.VM_ROOT}/{RUN}/kube/snowplow-bench-oasgen.json" in (_rundir(fake) / "runs" / "1" /
                                                                            "stdout.log").read_text().replace(
        str(_srv(fake)), testvm.VM_ROOT)
    log = [json.loads(x) for x in (fake / "kubectl.log").read_text().splitlines()]
    applied = json.loads(log[0]["stdin"])["items"]
    assert [i["kind"] for i in applied] == ["Namespace", "ServiceAccount", "ClusterRoleBinding"]
    assert log[1]["argv"][-3:-1] == ["token", f"testvm-{RUN}"]
    want = gcevm.epoch(_state()["terminates_at"]) - time.time()
    assert abs(int(log[1]["argv"][-1].split("=")[1][:-1]) - want) < 30            # expires with the VM
    # the laptop's own kubeconfig is never written; the token lives on the VM only
    assert not (Path(os.environ["HOME"]) / ".kube" / "config").exists()
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched")
    assert rc == 0, err + out
    log = [json.loads(x)["argv"] for x in (fake / "kubectl.log").read_text().splitlines()]
    assert ["delete", "clusterrolebinding", f"testvm-{RUN}"] == log[-2][2:5]
    assert ["delete", "serviceaccount", f"testvm-{RUN}"] == log[-1][4:7]
    assert "token revoked" in out


def test_run_cluster_refuses_a_cluster_that_is_not_a_disposable_bench_cluster(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    _gke(fake, name="snowplow-bench-shared", **{"created-by": "someone"})
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--cluster", "snowplow-bench-shared",
                       "--cluster-location", "europe-west3", "--", "true")
    assert rc == 2 and "not a disposable bench cluster" in err
    assert not (fake / "kubectl.log").exists() and _state()["runs"] == []


class _FakeAPI(http.server.BaseHTTPRequestHandler):
    """The Deployment / ReplicaSet endpoints the probe calls: the ReplicaSet appears at the create and goes
    `gc_s` after the Deployment's delete, as the garbage collector would."""
    rs: dict = {}
    gc_s = 0.3

    def _send(self, body):
        b = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_POST(self):
        doc = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        _FakeAPI.rs[doc["metadata"]["name"]] = None
        self._send(doc)

    def do_GET(self):
        name = self.path.split("testvm-probe%3D", 1)[1]
        gone = name in _FakeAPI.rs and _FakeAPI.rs[name] is not None and time.monotonic() >= _FakeAPI.rs[name]
        self._send({"items": [] if gone or name not in _FakeAPI.rs else [{"metadata": {"name": name + "-abc"}}]})

    def do_DELETE(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        _FakeAPI.rs[self.path.rsplit("/", 1)[1]] = time.monotonic() + _FakeAPI.gc_s
        self._send({})

    def log_message(self, *a):
        pass


def test_the_cluster_probe_times_how_long_a_replicaset_outlives_its_deployment(tmp_path):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FakeAPI)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        kc = tmp_path / "kc.json"
        kc.write_text(json.dumps({"clusters": [{"cluster": {"server": f"http://127.0.0.1:{srv.server_address[1]}"}}],
                                  "users": [{"user": {"token": "t"}}]}))
        (tmp_path / "probe.py").write_text(testvm.PROBE_PY)
        p = subprocess.run([sys.executable, str(tmp_path / "probe.py"), str(kc), "testvm-probe-1-start",
                            str(time.time() + 10)], capture_output=True, text=True, timeout=60)
        got = json.loads(p.stdout)
        assert "error" not in got, got
        assert 0.3 <= got["replicaset_survived_s"] < 5 and got["replicaset_appeared_s"] < 5
        ok, line = testvm._probe_line(got)
        assert ok and "survived its Deployment by" in line
        _FakeAPI.gc_s = 60
        p = subprocess.run([sys.executable, str(tmp_path / "probe.py"), str(kc), "testvm-probe-1-end",
                            str(time.time() + 1)], capture_output=True, text=True, timeout=60)
        err = json.loads(p.stdout)["error"]
        assert "the ReplicaSet outlived its Deployment by more than" in err and "budget" in err
        p = subprocess.run([sys.executable, str(tmp_path / "probe.py"), str(kc), "testvm-probe-1-x",
                            str(time.time() - 1)], capture_output=True, text=True, timeout=60)
        assert "the run's budget is spent" in json.loads(p.stdout)["error"]     # none left: NOT RUN, said
    finally:
        srv.shutdown()


# ─── the shared code is vm606's ─────────────────────────────────────────────

def test_testvm_and_vm606_share_one_implementation_of_the_gce_rules():
    from bench import vm606
    for shared in ("gcloud", "ssh_stage", "iap_code", "firewall_create_argv", "firewall_view", "Refused"):
        assert getattr(vm606, shared) is getattr(gcevm, shared)
    assert vm606.IAP_CODES is gcevm.IAP_CODES and vm606._get is gcevm.get and vm606._diff is gcevm.diff
    assert testvm.firewall_rules(RUN)[f"{VM}-deny-ssh"]["priority"] == 1000
    assert testvm.firewall_rules(RUN)[f"{VM}-iap-ssh"]["sourceRanges"] == [gcevm.IAP_RANGE]
    assert {f for f in gcevm.firewall_create_argv("x", testvm.firewall_rules(RUN)[f"{VM}-iap-ssh"], PROJECT)
            if f.startswith("--")} == {f for fl in gcevm.FIREWALL_FIELDS.values() for f in fl if f.startswith("--")}
    # plan-iam does not scan the operator-side modules, and refuses an orchestrator module that imports one
    assert not vm606.scan()["uncovered"]


# ─── #1340 review: a test per safety site ───────────────────────────────────

def _instance_doc(fake) -> Path:
    return fake / "instances" / f"{VM}.json"


def test_down_refuses_a_rule_of_the_runs_name_that_someone_else_made(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    p = fake / "firewalls" / f"{VM}-deny-ssh.json"
    doc = json.loads(p.read_text())
    doc["description"] = "someone else's rule"
    p.write_text(json.dumps(doc))
    rc, _o, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched")
    assert rc == 2 and f"firewall rule '{VM}-deny-ssh' is not one testvm made for run {RUN}" in err
    assert _instance_doc(fake).exists() and p.exists()                    # nothing was changed
    assert "compute instances delete" not in _verbs(fake)


def test_down_refuses_while_another_instance_claims_the_run(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    fake_vm606.put_instance(fake, "another-vm", {"run": RUN}, "2030-01-01T00:00:00Z", zone="europe-west1-b")
    rc, _o, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched")
    assert rc == 2 and "another-vm (europe-west1-b) claim(s) run" in err
    assert _instance_doc(fake).exists() and "compute instances delete" not in _verbs(fake)


def test_up_refuses_a_run_name_whose_firewall_rule_is_left_over(fake, capsys, tmp_path):
    clone, sha = _repo(tmp_path)
    r = testvm.firewall_rules(RUN)[f"{VM}-deny-ssh"]
    (fake / "firewalls").mkdir(parents=True, exist_ok=True)
    (fake / "firewalls" / f"{VM}-deny-ssh.json").write_text(json.dumps(fake_vm606.firewall_doc(
        f"{VM}-deny-ssh", PROJECT, "default", "INGRESS", r["action"], "tcp:22", r["sourceRanges"], r["targetTags"],
        r["priority"], r["description"])))
    rc, _o, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and f"run {RUN} is in use: firewall rule {VM}-deny-ssh" in err
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]


def test_a_sha_on_none_of_origins_refs_is_refused_at_bundle_time(fake, capsys, tmp_path):
    """A commit only another repository has (a twin's, fetched into the clone from elsewhere) is not bundled."""
    clone, _sha = _repo(tmp_path)
    (clone / "pkg" / "twin.go").write_text("package pkg\n")
    _git(clone, "add", "-A")
    _git(clone, "commit", "-q", "-m", "only on a twin")
    twin = _git(clone, "rev-parse", "HEAD")                               # origin's refs do not hold it
    rc, _o, err = _run(capsys, *_up_args(clone, twin, "--yes"))
    assert rc == 2 and f"{twin} is on none of origin's refs" in err
    assert fake_vm606.calls(fake) == []


def _vm_push(fake, sha: str, tree: str):
    tc = {"go": None, "python": None, "requirements": []}
    return gcevm.ssh(VM, PROJECT, ZONE, testvm.push_script(RUN, sha, tree, tc), timeout=120)


def test_the_vm_refuses_a_bundle_whose_head_is_not_the_sha(fake, capsys, tmp_path):
    clone, sha1, _ = _up(fake, capsys, tmp_path)
    sha2 = _commit(clone, {"pkg/b.go": "package pkg\n"})
    sha3 = _commit(clone, {"pkg/c.go": "package pkg\n"})
    # the bundle of sha2 where the VM expects sha3's
    testvm.make_bundle(str(clone), sha2, [sha1], _rundir(fake) / "incoming" / f"{sha3}.bundle")
    rc, out, _e = _vm_push(fake, sha3, _git(clone, "rev-parse", f"{sha3}^{{tree}}"))
    assert rc == 3 and f"the bundle's heads are not exactly {sha3}" in out
    assert _git(_rundir(fake) / "src", "rev-parse", "HEAD") == sha1        # the checkout did not move


def test_the_vm_refuses_a_checkout_whose_tree_is_not_the_one_the_laptop_read(fake, capsys, tmp_path):
    clone, sha1, _ = _up(fake, capsys, tmp_path)
    sha2 = _commit(clone, {"pkg/b.go": "package pkg\n"})
    testvm.make_bundle(str(clone), sha2, [sha1], _rundir(fake) / "incoming" / f"{sha2}.bundle")
    rc, out, _e = _vm_push(fake, sha2, "0" * 40)
    assert rc == 3 and f"the checkout's tree is {_git(clone, 'rev-parse', f'{sha2}^{{tree}}')}, not {'0' * 40}" in out


def test_the_laptop_refuses_a_vm_that_reports_another_tree(fake, capsys, tmp_path, monkeypatch):
    """The laptop checks what the VM reports, whatever the VM's own check said."""
    clone, sha1, _ = _up(fake, capsys, tmp_path)
    sha2 = _commit(clone, {"pkg/b.go": "package pkg\n"})
    monkeypatch.setattr(testvm, "push_script", lambda run, sha, tree, tc: testvm.remote(
        run, f"echo TESTVM_HEAD={sha}\necho TESTVM_TREE={'0' * 40}\n"))
    rc, _o, err = _run(capsys, "push", "--run", RUN, "--repo", REPO, "--clone", str(clone), "--sha", sha2)
    assert rc == 2 and f"the VM reports its checkout at {sha2} (tree {'0' * 40}), not {sha2}" in err
    assert _state()["checkout"]["sha"] == sha1


def test_nothing_a_command_started_outlives_its_normal_exit(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "bash", "-c",
                        "sleep 600 & echo $! > child.pid")
    assert rc == 0 and "RUN: command: exit 0" in out, err + out
    child = int((_rundir(fake) / "src" / "child.pid").read_text())
    end = time.monotonic() + 30
    while time.monotonic() < end:
        try:
            os.kill(child, 0)
        except ProcessLookupError:
            break
        time.sleep(0.1)
    with pytest.raises(ProcessLookupError):
        os.kill(child, 0)                                               # its group was killed at the exit


def test_a_hung_probe_is_refused_as_a_stall_derived_from_a_measured_round_trip(fake, capsys, tmp_path, monkeypatch):
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_STREAM_STALL", "4:0")                        # the upload probe's tunnel never moves
    trips, stalls = [], {}
    real_trip, real_stream = gcevm.round_trip, gcevm.stream

    def trip(*a, **kw):
        trips.append(real_trip(*a, **kw))
        return trips[-1]

    def stream(argv, **kw):
        stalls[kw["what"]] = kw["stall_s"]
        return real_stream(argv, **kw)
    monkeypatch.setattr(gcevm, "round_trip", trip)
    monkeypatch.setattr(gcevm, "stream", stream)
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and re.search(r"the upload probe stalled at \d+ of 4194304 bytes \(no byte moved for \d+ s", err)
    # exactly SLACK x the round trip measured just before it: neither the session's bound nor any widening of it
    assert len(trips) == 1 and stalls["the upload probe"] == gcevm.SLACK * trips[0]


def _trickle_gcloud(tmp_path, monkeypatch, body: str) -> None:
    d = tmp_path / "trickle-bin"
    d.mkdir()
    (d / "gcloud").write_text(f"#!{sys.executable}\n" + body)
    (d / "gcloud").chmod(0o755)
    monkeypatch.setenv("PATH", f"{d}{os.pathsep}{os.environ['PATH']}")


@pytest.mark.serial  # #1166/#1174: a transfer paced on the wall clock against its stall window
def test_a_slow_but_moving_download_is_not_a_stall(tmp_path, monkeypatch):
    """Each byte resets the stall clock: a transfer that keeps moving, slower than one stall window in total, passes;
    a clock timed from the start would refuse it."""
    _trickle_gcloud(tmp_path, monkeypatch, "import sys, time\nfor _ in range(20):\n"
                    "    sys.stdout.buffer.write(b'x' * 1024); sys.stdout.buffer.flush(); time.sleep(0.15)\n")
    dst = tmp_path / "dst"
    t0 = time.monotonic()
    rc, _o, _e = gcevm.stream(["x", "--project", "p"], what="the trickle", nbytes=20 * 1024, bound_s=60, stall_s=1.0, dst=str(dst))
    assert rc == 0 and dst.stat().st_size == 20 * 1024
    assert time.monotonic() - t0 > 2 * 1.0                               # longer than the stall window, in total


@pytest.mark.serial  # #1166/#1174: a transfer paced on the wall clock against its stall window
def test_a_slow_but_moving_upload_is_not_a_stall(tmp_path, monkeypatch):
    """The far end takes the bytes slowly (a pipe's worth at a time): each write it accepts resets the stall clock."""
    _trickle_gcloud(tmp_path, monkeypatch, "import sys, time\nn = 0\nwhile True:\n"
                    "    b = sys.stdin.buffer.read(65536)\n    if not b:\n        break\n    n += len(b)\n"
                    "    time.sleep(0.15)\nprint('GOT=%d' % n)\n")
    src = tmp_path / "src"
    src.write_bytes(os.urandom(2 << 20))                                 # 32 reads of 64 KiB, ~5 s in all
    t0 = time.monotonic()
    rc, out, _e = gcevm.stream(["x", "--project", "p"], what="the trickle", nbytes=2 << 20, bound_s=60, stall_s=1.0, src=str(src))
    assert rc == 0 and f"GOT={2 << 20}" in out
    assert time.monotonic() - t0 > 2 * 1.0


@pytest.mark.parametrize("marker, why", [
    ("TESTVM_PYTHON=Python 3.11.9", "python: Python 3.11.9, the repo wants 3.12"),
    ("TESTVM_GO=go version go1.24.0 linux/amd64", f"go: go version go1.24.0 linux/amd64, the repo wants go{GO}"),
])
def test_the_laptop_refuses_a_vm_whose_toolchain_is_not_the_repos(fake, capsys, tmp_path, monkeypatch, marker, why):
    """The laptop checks the versions the VM reports against what the repo declares, whatever the VM said."""
    clone, sha1, _ = _up(fake, capsys, tmp_path)
    sha2 = _commit(clone, PY_FILES)
    tree2 = _git(clone, "rev-parse", f"{sha2}^{{tree}}")
    good = {"TESTVM_GO": f"go version go{GO} linux/amd64", "TESTVM_PYTHON": f"Python {PY}"}
    good.update([marker.split("=", 1)])
    lines = "".join(f"echo {shlex.quote(f'{k}={v}')}\n" for k, v in good.items())
    monkeypatch.setattr(testvm, "push_script", lambda run, sha, tree, tc: testvm.remote(
        run, f"echo TESTVM_HEAD={sha}\necho TESTVM_TREE={tree2}\n{lines}"))
    rc, _o, err = _run(capsys, "push", "--run", RUN, "--repo", REPO, "--clone", str(clone), "--sha", sha2)
    assert rc == 2 and f"the VM's toolchain is not the repo's: {why}" in err
    assert _state()["checkout"]["sha"] == sha1


def test_fetch_refuses_an_archive_holding_anything_but_the_runs_that_ended(fake, capsys, tmp_path, monkeypatch):
    _up(fake, capsys, tmp_path)
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "true")
    assert rc == 0, err
    (_rundir(fake) / "home" / "planted").write_text("not a result")
    real = testvm.fetch_script

    def planted(run, ns):                                                # the VM packs one more member than it says
        return real(run, ns).replace('tar -czf "$R/fetch.tgz" $have', 'tar -czf "$R/fetch.tgz" $have home/planted')
    monkeypatch.setattr(testvm, "fetch_script", planted)
    rc, _o, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 2 and "the results archive holds 'home/planted', outside runs [1]: nothing was kept" in err
    assert not (testvm.state_dir(RUN) / "results").exists() and _state()["runs"][0]["fetched"] is False


def test_a_cluster_token_never_outlives_the_vm(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    _gke(fake)
    soon = gcevm.rfc3339(time.time() + 300)                              # under the API's 10 min floor
    inst = json.loads(_instance_doc(fake).read_text())
    inst["scheduling"]["terminationTime"] = soon
    _instance_doc(fake).write_text(json.dumps(inst))
    st = _state()
    st["made"]["instance"]["terminationTime"] = soon
    testvm._save_state(RUN, made=st["made"], terminates_at=soon)
    rc, _o, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "1", "--cluster", "snowplow-bench-oasgen",
                       "--cluster-location", "europe-west3", "--", "true")
    assert rc == 2 and "under the TokenRequest API's 600 s floor: a token would outlive the VM" in err
    log = (fake / "kubectl.log").read_text() if (fake / "kubectl.log").exists() else ""
    assert "token" not in log


def test_a_later_run_of_the_cluster_reuses_its_token_while_it_outlives_the_runs_budget(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    _gke(fake)
    for _ in range(2):
        rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "1", "--cluster", "snowplow-bench-oasgen",
                            "--cluster-location", "europe-west3", "--", "true")
        assert rc == 0, err + out
    tokens = [x for x in (fake / "kubectl.log").read_text().splitlines() if '"token"' in x]
    assert len(tokens) == 1


def test_report_says_not_run_for_a_host_reading_that_is_not_there(capsys):
    code = testvm.report(1, {"command": {"rc": 0, "ended": "exited", "elapsed_s": 1.0, "budget_s": 60.0},
                             "host": {"start": {"error": "OSError"}, "end": {}}, "junit": 0}, False)
    out = capsys.readouterr().out
    assert code == 0
    code = testvm.report(1, {"command": {"rc": 0, "ended": "exited", "elapsed_s": 1.0, "budget_s": 60.0},
                             "host": {"error": "FileNotFoundError"}, "junit": 0}, False)
    out += capsys.readouterr().out
    assert "NOT RUN: host health at start: no reading on the VM" in out
    assert "NOT RUN: host health at end: no reading on the VM" in out
    assert "RUN: host health" not in out.replace("NOT RUN: host health", "")


def test_run_says_how_much_of_the_vm_is_left_for_the_fetch(fake, capsys, tmp_path):
    _up(fake, capsys, tmp_path)
    rc, out, err = _run(capsys, "run", "--run", RUN, "--budget-minutes", "5", "--", "true")
    assert rc == 0, err + out
    assert re.search(r"after this run's 5 min budget, \d+ min remain for its fetch \(testvm reserves none", out)


def test_every_gcloud_call_is_bounded_by_its_tool_never_by_a_constant_here():
    with pytest.raises(gcevm.Refused, match="a gcloud call with no bound"):
        gcevm.gcloud(["version"])
    import inspect
    assert inspect.signature(gcevm.gcloud).parameters["timeout"].default is None
    assert inspect.signature(gcevm.ssh).parameters["timeout"].default is None


# ─── #1361: a refused create says its cause; the project's FIREWALLS first; a resource not ready ─────────

# what each of the fake's refusals (fake_vm606.GCLOUD_FAILURES, gcloud 561's forms) must still say in testvm's refusal
CAUSES = {
    "QUOTA_EXCEEDED": ("Quota 'FIREWALLS' exceeded", "QUOTA_EXCEEDED"),
    "RESOURCE_EXHAUSTED": ("RESOURCE_EXHAUSTED", "429"),
    "ZONE_RESOURCE_POOL_EXHAUSTED": ("ZONE_RESOURCE_POOL_EXHAUSTED", "does not have enough resources"),
    "Invalid value": ("Invalid value for field 'resource.scheduling.terminationTime'",),
    "unrecognized arguments": ("unrecognized arguments: --no-such-flag",),
    "the account": ("Required 'compute.instances.create' permission",),
    "the account in brackets": ("does not have permission to access projects instance",),
    # #1361 review B1: identities that are no e-mail (an external IdP's account through workforce federation)
    "a workforce account without credentials": ("does not have any valid credentials", "gcloud auth login"),
    "a workforce principal without access": ("does not have compute.instances.create access",),
    "a workforce principal quoted": ("Required 'compute.firewalls.create' permission",),
    "a wrapped authenticated-as sentence": ("HTTPError 404", "networks/nope' was not found."),
}


def _no_identity(text: str) -> None:
    """No account of the fake's, whatever its shape: an e-mail, a workforce pool, a subject, a principal URI."""
    for leak in ("PLACEHOLDER", "@example.invalid", "authenticated as", "principal://", "workforcePools/P"):
        assert leak not in text, (leak, text)


@pytest.mark.parametrize("which", ["FAKE_FW_CREATE_FAIL", "FAKE_CREATE_FAIL"])
@pytest.mark.parametrize("cause", sorted(CAUSES))
def test_a_refused_create_names_its_cause_and_never_the_account(fake, capsys, tmp_path, monkeypatch, which, cause):
    """Run tvsmoke1 refused with "no error code; the error text is withheld" while GCE had said QUOTA_EXCEEDED:
    the refusal keeps gcloud's cause and drops only the identity."""
    assert set(CAUSES) == set(fake_vm606.GCLOUD_FAILURES)
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv(which, cause)
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    what = f"firewall rule {VM}-deny-ssh could not be created" if which == "FAKE_FW_CREATE_FAIL" \
        else "instances create failed"
    assert rc == 2 and f"refusing: {what} (rc=1; ERROR: (gcloud.compute." in err, err
    for word in CAUSES[cause]:
        assert word in err, (word, err)
    assert "no error code" not in err and "withheld" not in err
    _no_identity(out + err)
    assert f"down --run {RUN}" in err                                  # what was made is left to down, by name


def test_up_refuses_before_creating_anything_when_the_projects_firewalls_do_not_fit(fake, capsys, tmp_path,
                                                                                     monkeypatch):
    """The issue's falsifier: FIREWALLS at 99 of 100 refuses before any create (tvsmoke1 made the deny rule as the
    100th, then failed the allow rule)."""
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_PROJECT_USAGE_FIREWALLS", "99")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2, err
    assert ("FIREWALLS in operations-dev-krateo-io: 99 of 100 used, 1 free; the VM needs 2: its 2 IAP-only SSH rules "
            f"({VM}-deny-ssh, {VM}-iap-ssh)") in err
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]
    assert not (testvm.state_dir(RUN) / "state.json").exists()
    # 98 of 100: the two rules fit, said in the same form as the regional lines
    monkeypatch.setenv("FAKE_PROJECT_USAGE_FIREWALLS", "98")
    rc, out, err = _run(capsys, *_up_args(clone, sha))
    assert rc == 0, err
    assert re.search(r"^FIREWALLS in operations-dev-krateo-io: 98 of 100 used, 2 free; the VM needs 2: ", out, re.M)
    assert re.search(r"^E2_CPUS in europe-west3: .* used, .* free; the VM needs 4: ", out, re.M)


def test_up_refuses_when_the_projects_quotas_cannot_be_read(fake, capsys, tmp_path, monkeypatch):
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_PROJECT_INFO_FAIL", "1")
    rc, _o, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and ("the quotas of project operations-dev-krateo-io could not be read (rc=1; ERROR: "
                        "(gcloud.compute.project-info.describe) Could not fetch resource: | - Required "
                        "'compute.projects.get' permission") in err, err
    assert not [v for v in _verbs(fake) if re.search(r"\b(create|delete)\b", v)]


def test_a_subnetwork_not_ready_is_waited_for_by_its_operation_then_created(fake, capsys, tmp_path, monkeypatch):
    """Run tvsmoke2: GCE refused the insert at once ("subnetworks/default is not ready") while another tenant's GKE
    create patched the subnetwork. up waits for that operation to end and creates again."""
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_NOT_READY", "3")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 0, err + out
    sub = f"projects/{PROJECT}/regions/europe-west3/subnetworks/default"
    assert (f"instance {VM}: GCE answers {sub} is not ready; waiting for its operation "
            f"operation-1794441048556-subnet-patch (compute.subnetworks.patch, since ") in out
    assert f"instance {VM}: operation operation-1794441048556-subnet-patch on {sub} ended; creating again" in out
    verbs = _verbs(fake)
    assert verbs.count("compute instances create") == 2 and verbs.count("compute operations describe") == 3
    lists = [c for c in fake_vm606.calls(fake) if c["argv"][:3] == ["compute", "operations", "list"]]
    assert lists and all(c["partial_error"] == "false" and "--regions" in c["argv"] for c in lists)
    # the list also held an earlier patch of the subnetwork that had ENDED: it is never waited for
    assert "operation-1794436860115-subnet-patch-ended" not in out
    describes = [c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:3] == ["compute", "operations", "describe"]]
    assert {d[3] for d in describes} == {"operation-1794441048556-subnet-patch"}
    assert all(d[d.index("--region") + 1] == "europe-west3" for d in describes)     # describe's own scope flag


def test_a_resource_not_ready_with_no_operation_to_wait_for_refuses_naming_it(fake, capsys, tmp_path, monkeypatch):
    """The list holds only an operation of the subnetwork that ended: nothing to wait for, so the not-ready answer
    is the refusal, its cause named; the create is not made again."""
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_NOT_READY", "never")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and (f"instances create failed (rc=1; ERROR: (gcloud.compute.instances.create) Could not fetch "
                        f"resource: | - The resource 'projects/{PROJECT}/regions/europe-west3/subnetworks/default' is "
                        f"not ready)") in err, err
    assert _verbs(fake).count("compute instances create") == 1
    assert "compute operations describe" not in _verbs(fake)


def test_an_operation_already_waited_for_is_not_waited_for_again(fake, capsys, tmp_path, monkeypatch):
    """The list and describe disagree: describe says the patch is DONE, the list still says RUNNING and GCE still
    says not ready. The operation is waited for once; the next not-ready answer, naming only it, is the refusal."""
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_NOT_READY", "stale")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and "subnetworks/default' is not ready)" in err and f"down --run {RUN}" in err, err
    verbs = _verbs(fake)
    assert verbs.count("compute instances create") == 2 and verbs.count("compute operations describe") == 1
    assert out.count("waiting for its operation operation-1794441048556-subnet-patch") == 1


def test_a_refusal_inside_the_not_ready_wait_names_down(fake, capsys, tmp_path, monkeypatch):
    """The SSH rules exist by then: an operation that cannot be read refuses with the hint that removes them."""
    clone, sha = _repo(tmp_path)
    monkeypatch.setenv("FAKE_NOT_READY", "3")
    monkeypatch.setenv("FAKE_OP_DESCRIBE_FAIL", "1")
    rc, out, err = _run(capsys, *_up_args(clone, sha, "--yes"))
    assert rc == 2 and (f"instance {VM}: operation operation-1794441048556-subnet-patch on projects/{PROJECT}/regions/"
                        f"europe-west3/subnetworks/default could not be read (rc=1; ERROR: (gcloud.compute.operations."
                        f"describe) Could not fetch resource: | - The service is currently unavailable. code=503): "
                        f"nothing was created by this call; `python3 -m bench.testvm down --run {RUN} --yes`") in err, err
    assert {f.stem for f in (fake / "firewalls").glob("*.json")} == set(testvm.firewall_rules(RUN))
    monkeypatch.delenv("FAKE_OP_DESCRIBE_FAIL")
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes")
    assert rc == 0, err
    assert not list((fake / "firewalls").glob("*.json"))
