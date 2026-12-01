"""#1656: the candidate arm's private registry, made by `vm606 up`, deleted and verified absent by `down`, swept by `reap`.

Through the fake gcloud of tests/fake_vm606.py (no GCP, no money): the repository is Docker, labelled for the run and its expiry,
in the bench region; IAM is REPOSITORY-level only (the orchestrator SA pushes, the node SA reads), under the run's expiring
condition; a run with no candidate arm makes and deletes nothing; a repository left behind refuses `down`.
"""

from __future__ import annotations

import json
import shlex
import time
from pathlib import Path

import pytest

from bench import candidate, gcevm, vm606
from tests import fake_vm606
from tests.test_vm606 import (  # noqa: F401
    BOOT, ENV, NODE_SA, PROJECT, RUN, SA, VM, ZONE, _run, _state, _verbs, _vm, fake)

SHA = "a1" * 20
NAME = f"snowplow-bench-{RUN}"
REGION = "europe-west3"           # ZONE's region: the registry is in the bench cluster's region


def _env(**more) -> dict[str, str]:
    e = {k: v for k, v in ENV.items() if k != "EXPECTED_IMAGE_DIGEST_N2"}
    rec = {"kind": "candidate_arm/1", "run": RUN, "commit": SHA, "prs": [1648, 1654]}
    e.update(SNOWPLOW_TAG_N2=SHA, CANDIDATE_PRS_N2="1648 1654", CANDIDATE_COMMIT_N2=SHA,
             CANDIDATE_RECORD_N2=candidate.compact(rec))
    e.update(more)
    return e


def _file(tmp: Path, env: dict[str, str]) -> str:
    p = tmp / "cand.env"
    p.write_text("".join(f"{k}={shlex.quote(v)}\n" for k, v in env.items()))
    return str(p)


TOOLS_BOOT = {**BOOT, "podman": "podman version 5.4.2", "iptables": "iptables v1.8.11 (nf_tables)",
              "ip6tables": "ip6tables v1.8.11 (nf_tables)", "nft": "nftables v1.1.3 (Commodore Bullmoose #4)",
              "aardvark-dns": "1.14.0-1", "container_start": "ok"}


def _up(capsys, monkeypatch, env=None, *extra, yes=True, boot=None):
    monkeypatch.setenv("FAKE_BOOTSTRAP", json.dumps(boot or TOOLS_BOOT))
    path = _file(Path(__import__("os").environ["HOME"]), env or _env())
    return _run(capsys, "up", "--env-file", path, "--run", RUN, "--ttl-hours", "15", *(["--yes"] if yes else []),
                "--poll-s", "0", "--zone", ZONE, *extra)


def _repo_file(fake) -> Path:
    return fake / "repos" / f"{NAME}.json"


def _ar_changes(fake) -> list[str]:
    return [" ".join(c["argv"][:4]) for c in fake_vm606.calls(fake)
            if c["argv"][:1] == ["artifacts"] and any(w in c["argv"] for w in ("create", "delete", "add-iam-policy-binding"))]


def test_up_makes_the_runs_registry_with_repository_level_bindings_before_the_vm(fake, capsys, monkeypatch):
    rc, out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    doc = json.loads(_repo_file(fake).read_text())
    assert doc["format"] == "DOCKER" and doc["name"] == f"projects/{PROJECT}/locations/{REGION}/repositories/{NAME}"
    assert doc["labels"]["owner"] == "snowplow-bench" and doc["labels"]["run"] == RUN and doc["labels"]["ttl-hours"] == "15"
    tt = _state()["terminates_at"]
    import datetime as dt
    assert int(doc["labels"]["expires-at"]) == int(dt.datetime.fromisoformat(tt.replace("Z", "+00:00")).timestamp())
    pol = fake_vm606.policy(fake, f"repo-{NAME}")["bindings"]
    # UNCONDITIONAL: a repository takes no IAM condition (run 34's probe); the repository's lifetime bounds the bindings
    assert sorted((b["role"], tuple(b["members"]), "condition" in b) for b in pol) == sorted([
        ("roles/artifactregistry.writer", (SA,), False),
        ("roles/artifactregistry.reader", (f"serviceAccount:{NODE_SA}",), False)])
    # no Artifact Registry role anywhere on the project: repository-level only
    proj = fake_vm606.policy(fake, f"project-{PROJECT}")["bindings"]
    assert not [b for b in proj if "artifactregistry" in b["role"]]
    calls = [c["argv"] for c in fake_vm606.calls(fake)]
    create_repo = next(i for i, c in enumerate(calls) if c[:3] == ["artifacts", "repositories", "create"])
    create_vm = next(i for i, c in enumerate(calls) if c[:3] == ["compute", "instances", "create"])
    last_grant = max(i for i, c in enumerate(calls) if "add-iam-policy-binding" in c and c[0] == "projects")
    assert last_grant < create_repo < create_vm
    assert _state()["registry"] == f"{REGION}-docker.pkg.dev/{PROJECT}/{NAME}" and _state()["registry_arms"] == ["N2"]
    assert f"registry {REGION}-docker.pkg.dev/{PROJECT}/{NAME} made and read back" in out


def _policy_calls(fake) -> list[list[str]]:
    return [c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:3] == ["artifacts", "repositories", "set-cleanup-policies"]]


def test_the_cleanup_policy_is_set_by_its_own_command_after_the_create_never_a_create_flag(fake, capsys, monkeypatch):
    """#1676: run 34's `up` refused at 16:24Z, "unrecognized arguments: --cleanup-policies" (SDK 561.0.0: `repositories create` has no
    cleanup flag). The policy is `set-cleanup-policies REPO --project P --location L --policy FILE --no-dry-run`, after the create."""
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    calls = [c["argv"] for c in fake_vm606.calls(fake)]
    create = next(c for c in calls if c[:3] == ["artifacts", "repositories", "create"])
    assert not [t for t in create if "cleanup" in t]
    pol = _policy_calls(fake)
    assert len(pol) == 1 and pol[0][:4] == ["artifacts", "repositories", "set-cleanup-policies", NAME]
    assert "--no-dry-run" in pol[0] and "--dry-run" not in pol[0] and pol[0][pol[0].index("--project") + 1] == PROJECT
    assert pol[0][pol[0].index("--location") + 1] == REGION
    i_create = calls.index(create)
    i_pol = calls.index(pol[0])
    i_bind = next(i for i, c in enumerate(calls) if c[:3] == ["artifacts", "repositories", "add-iam-policy-binding"])
    i_list = next(i for i, c in enumerate(calls) if c[:3] == ["artifacts", "repositories", "list-cleanup-policies"])
    assert i_create < i_pol < i_list < i_bind                    # set, then read back, before the bindings
    doc = json.loads(_repo_file(fake).read_text())
    assert doc["cleanupPolicies"] == {"delete-after-the-run": {"id": "delete-after-the-run", "action": "DELETE",
                                                              "condition": {"olderThan": f"{15 * 3600}s", "tagState": "ANY"}}}
    # the policy FILE the bench wrote is what the SDK's --policy parser reads: a list, name, action.type the enum NAME, one condition
    pf = pol[0][pol[0].index("--policy") + 1]
    assert json.loads(Path(pf).read_text()) == [{"name": "delete-after-the-run", "action": {"type": "DELETE"},
                                                 "condition": {"tagState": "ANY", "olderThan": f"{15 * 3600}s"}}]
    assert doc["cleanupPolicyDryRun"] is False


def test_a_policy_that_cannot_be_set_refuses_up_and_deletes_the_repository_just_made(fake, capsys, monkeypatch):
    monkeypatch.setenv("FAKE_AR_SETPOLICY_FAIL", "1")
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "was created but its cleanup policy could not be set" in err and "PERMISSION_DENIED" in err, err
    assert not _repo_file(fake).exists()                          # no leak: the repository is gone
    calls = [c["argv"] for c in fake_vm606.calls(fake)]
    assert any(c[:3] == ["artifacts", "repositories", "delete"] for c in calls)
    assert not [c for c in calls if c[:3] == ["compute", "instances", "create"]]     # nothing after it was made


@pytest.mark.parametrize("bad, says", [
    ('[{"name": "delete-after-the-run", "action": {"type": "KEEP"}, "condition": {"olderThan": "54000s", "tagState": "ANY"}}]', "cleanup policies are"),
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "1s", "tagState": "ANY"}}]', "cleanup policies are"),
    # run 34 attempt 3: the server stored a tagState the file did not name
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s", "tagState": "TAG_STATE_UNSPECIFIED"}}]',
     '"tagState": "TAG_STATE_UNSPECIFIED"'),
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s", "tagState": "UNTAGGED"}}]',
     '"tagState": "UNTAGGED"'),
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s"}}]', '"olderThan": "54000s"}'),
    ('[{"name": "other", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s"}}]', "cleanup policies are"),
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s", "tagState": "ANY", "tagPrefixes": ["v"]}}]',
     "cleanup policies are"),
    ('[{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s", "tagState": "ANY"}, "mostRecentVersions": {}}]',
     "cleanup policies are"),
    ('[]', "cleanup policies are []"),
    ('{"delete-after-the-run": {"id": "delete-after-the-run", "action": "DELETE", "condition": {"olderThan": "54000s", "tagState": "ANY"}}}',
     "not the list `list-cleanup-policies --format json` prints"),                       # a map is NOT the SDK's output: refused
    ('[{"id": "delete-after-the-run", "action": "DELETE", "condition": {"olderThan": "54000s", "tagState": "ANY"}}]',
     "not the list `list-cleanup-policies --format json` prints"),                       # the API's raw shape: not what the command prints
    ('"not a list"', "not the list `list-cleanup-policies --format json` prints"),
])
def test_a_policy_that_does_not_read_back_as_written_refuses_up_and_deletes_the_repository(fake, capsys, monkeypatch, bad, says):
    monkeypatch.setenv("FAKE_AR_LISTPOLICY_BAD", bad)
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "was created but" in err and says in err, err
    assert not _repo_file(fake).exists()


def test_mutant_a_policy_file_without_tagstate_is_read_back_with_the_servers_value_and_refused(fake, capsys, monkeypatch):
    """Run 34, attempt 3 (19:36Z): the file named no tagState and the live API stored one; the read-back refused, and its message hid the value.
    The file now names tagState ANY; a file that does not is refused, and the refusal prints the FULL condition, keys and values."""
    monkeypatch.setattr(vm606, "registry_cleanup_policies",
                        lambda ttl: [{"name": vm606.CLEANUP_POLICY_NAME, "action": {"type": "DELETE"},
                                      "condition": {"olderThan": f"{ttl * 3600}s"}}])
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "was created but" in err, err
    assert '"tagState": "TAG_STATE_UNSPECIFIED"' in err and '"olderThan": "54000s"' in err and '"tagState": "ANY"' in err, err
    assert not _repo_file(fake).exists()                    # no leak


def test_a_policy_left_in_dry_run_is_not_a_policy(fake, capsys, monkeypatch):
    """SDK 561.0.0 prints "Dry run is enabled." on stderr when the policies are only logged (cleanup_policy_util.py:120-123): up refuses."""
    real = vm606.make_registry.__globals__["gcloud"]

    def dry(args, **kw):
        if args[:3] == ["artifacts", "repositories", "set-cleanup-policies"]:
            args = [a for a in args if a != "--no-dry-run"] + ["--dry-run"]
        return real(args, **kw)
    monkeypatch.setitem(vm606.make_registry.__globals__, "gcloud", dry)
    monkeypatch.setitem(vm606.registry_policy_off.__globals__, "gcloud", dry)
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "not enforced" in err and "Dry run is disabled." in err, err
    assert not _repo_file(fake).exists()


def test_the_read_back_accepts_exactly_the_shape_the_sdk_prints():
    """SDK 561.0.0 cleanup_policy_util.py:118-132: a list sorted by id; name = id; action {"type": <enum name>}; camelCase API fields."""
    ok = [{"name": "delete-after-the-run", "action": {"type": "DELETE"}, "condition": {"olderThan": "54000s", "tagState": "ANY"}}]
    assert vm606._policy_rows(ok) == [{"name": "delete-after-the-run", "action": "DELETE",
                                       "condition": {"olderThan": "54000s", "tagState": "ANY"}, "other": []}]
    ok2 = [dict(ok[0], condition={"olderThan": "54000.0s", "tagState": "ANY"})]          # the same duration, spelled as the SDK sends it
    assert vm606._policy_rows(ok2) == vm606._policy_rows(ok)
    assert vm606._policy_rows([]) == []
    for bad in ({"a": {}}, "x", None, [1], [{"name": "n", "action": "DELETE"}], [{"id": "n", "name": "n", "action": {"type": "DELETE"}}],
                [{"name": "n", "action": {"type": 1}}]):
        assert vm606._policy_rows(bad) is None, bad


def test_the_policy_file_the_bench_writes_is_what_the_sdks_parser_takes(tmp_path):
    """cleanup_policy_util.ParseCleanupPolicy (SDK 561.0.0, :29-109): a list; name; action a dict with `type` (an ENUM NAME: DELETE/KEEP
    of artifactregistry_v1_messages.py:1490-1496; DELETE is the canonical spelling); condition XOR mostRecentVersions."""
    rows = vm606.registry_cleanup_policies(15)
    assert isinstance(rows, list) and len(rows) == 1
    r = rows[0]
    assert r["name"] == vm606.CLEANUP_POLICY_NAME and r["action"] == {"type": "DELETE"}
    assert "condition" in r and "mostRecentVersions" not in r and set(r["condition"]) == {"olderThan", "tagState"}
    assert r["condition"]["olderThan"] == f"{15 * 3600}s"          # the parser reads a duration like "54000s"
    assert r["action"]["type"] in ("DELETE", "KEEP")
    assert r["condition"]["tagState"] == "ANY"                       # every version, tagged or not (#1678)


# ─── the argv shapes the bench passes to gcloud, against the flags gcloud 561.0.0 accepts (checked-in excerpt) ────────────────

HELP = json.loads((Path(__file__).resolve().parent / "gcloud_artifacts_help_excerpt.json").read_text())


def _accepted(verb: str, argv: list[str]) -> list[str]:
    known = set(HELP["commands"][verb]["flags"])
    booleans = set(HELP["commands"][verb]["booleans"])        # gcloud gives --no-<flag> only for a boolean flag
    return [t for t in argv if t.startswith("--") and t.split("=", 1)[0] not in known
            and not (t.startswith("--no-") and "--" + t[5:].split("=", 1)[0] in booleans)]


def test_the_excerpt_is_gcloud_561_help_and_create_has_no_cleanup_flag():
    assert HELP["sdk"] == "Google Cloud SDK 561.0.0"
    assert not [f for f in HELP["commands"]["create"]["flags"] if "cleanup" in f]
    assert {"--policy", "--dry-run"} <= set(HELP["commands"]["set-cleanup-policies"]["flags"])
    assert "--dry-run --policy" in HELP["commands"]["set-cleanup-policies"]["synopsis"].replace("[", "").replace("]", "")
    # the create synopsis is kept WHOLE (an earlier extraction cut it at the word DESCRIPTION inside "--description=DESCRIPTION")
    syn = HELP["commands"]["create"]["synopsis"]
    assert syn.endswith("[GCLOUD_WIDE_FLAG ...]") and "--description=DESCRIPTION" in syn and "--repository-format=REPOSITORY_FORMAT" in syn
    assert len(syn) > 600


def test_every_artifact_registry_argv_the_bench_builds_uses_only_flags_gcloud_has(tmp_path):
    pol = str(tmp_path / "p.json")
    argvs = {
        "set-cleanup-policies": vm606.registry_set_policy_argv(NAME, PROJECT, ZONE, pol),
        "list-cleanup-policies": vm606.registry_list_policies_argv(NAME, PROJECT, ZONE),
    }
    for verb, argv in argvs.items():
        assert argv[:3] == ["artifacts", "repositories", verb]
        assert _accepted(verb, argv) == [], (verb, _accepted(verb, argv))
    # the create argv, as make_registry passes it (captured through the fake: it now rejects what gcloud rejects)
    assert _accepted("create", ["--repository-format", "docker", "--project", PROJECT, "--location", REGION, "--labels", "a=b",
                                "--description", "d"]) == []
    # the flag that failed run 34, and the mutant of this fix (the create flag put back), are what the test catches
    assert _accepted("create", ["--cleanup-policies", pol]) == ["--cleanup-policies"]
    assert _accepted("set-cleanup-policies", ["--policy", pol, "--no-dry-run"]) == []


def test_no_x_is_accepted_only_for_a_boolean_flag():
    """gcloud takes --no-<flag> for a boolean --<flag> only (the earlier fake took any --no-X whose positive form exists)."""
    assert _accepted("set-cleanup-policies", ["--policy", "p.json", "--no-dry-run"]) == []             # --dry-run is a boolean
    assert _accepted("create", ["--no-async"]) == []                                                    # --async is a boolean
    assert _accepted("create", ["--no-repository-format"]) == ["--no-repository-format"]                # valued: no --no- form
    assert _accepted("set-cleanup-policies", ["--no-policy"]) == ["--no-policy"]
    assert "--dry-run" in HELP["commands"]["set-cleanup-policies"]["booleans"]
    assert "--repository-format" not in HELP["commands"]["create"]["booleans"]


def test_the_fake_refuses_no_x_of_a_valued_flag_as_gcloud_does(fake, capsys, monkeypatch):
    real = vm606.make_registry.__globals__["gcloud"]

    def odd(args, **kw):
        if args[:3] == ["artifacts", "repositories", "set-cleanup-policies"]:
            args = [*args, "--no-policy"]
        return real(args, **kw)
    monkeypatch.setitem(vm606.make_registry.__globals__, "gcloud", odd)
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "unrecognized arguments" in err and "--no-policy" in err, err


# ─── the bootstrap script's own Python is held to the error-text rule too (#1690 follow-up): a bare tail inside a string literal is
# invisible to the AST guard of tests/test_1690_errtail.py ───────────────────────────────────────────────────────────────────

_BARE_TAIL = __import__("re").compile(r"\[-\s*\d+\s*:\s*\]")


def test_the_bootstrap_script_has_no_bare_tail_of_an_error_text():
    script = vm606.startup_script()
    py = script.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    assert not _BARE_TAIL.search(py), _BARE_TAIL.search(py).group(0)
    assert 'startswith("Error:")' in py and '"FAILED: " + why(err)' in py


def test_mutant_the_bare_tail_back_in_the_bootstrap_is_caught():
    script = vm606.startup_script().replace('"FAILED: " + why(err)', '"FAILED: " + err[-1500:]')
    py = script.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    assert _BARE_TAIL.search(py)


def test_the_bootstrap_why_keeps_the_error_line_whole():
    script = vm606.startup_script()
    py = script.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    start = py.index("def why(t):")
    end = py.index("def container_start():")
    ns: dict = {}
    exec(py[start:end], ns)                                       # the function as the VM runs it
    today = ('time="2026-12-01T06:36:11Z" level=warning msg="aardvark-dns binary not found, container dns will not be enabled"\n'
             "Error: netavark: nftables error: unable to execute nft: No such file or directory (os error 2)\n")
    got = ns["why"]("podman run rc=126: " + today)
    assert "unable to execute nft: No such file or directory" in got and "level=warning" in got
    assert ns["why"]("short") == "short"
    long = "a" * 100 + "b" * 2000 + "z" * 100
    assert ns["why"](long).startswith("a" * 100) and ns["why"](long).endswith("z" * 100) and len(ns["why"](long)) < 500


def test_mutant_the_create_flag_put_back_is_refused_by_the_fake_as_by_gcloud(fake, capsys, monkeypatch):
    real = vm606.make_registry.__globals__["gcloud"]

    def with_flag(args, **kw):
        if args[:3] == ["artifacts", "repositories", "create"]:
            args = [*args, "--cleanup-policies", "/x.json"]
        return real(args, **kw)
    monkeypatch.setitem(vm606.make_registry.__globals__, "gcloud", with_flag)
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "unrecognized arguments" in err and "--cleanup-policies" in err, err


def test_a_conditional_binding_on_a_repository_is_refused_by_the_api_and_the_repository_is_deleted(fake, capsys, monkeypatch):
    """MUTANT of this fix: the condition put back. Run 34's probe (2026-11-30 20:30Z): `repositories add-iam-policy-binding ...
    --condition-from-file` answered INVALID_ARGUMENT "Can't set conditional policy on this resource"; the registry was left behind."""
    real = vm606.make_registry.__globals__["gcloud"]

    def with_condition(args, **kw):
        if args[:3] == ["artifacts", "repositories", "add-iam-policy-binding"]:
            args = [*args, "--condition-from-file", str(Path(__import__("os").environ["HOME"]) / "cond.json")]
        return real(args, **kw)
    (Path(__import__("os").environ["HOME"]) / "cond.json").write_text(json.dumps({"title": "t", "expression": "true"}))
    monkeypatch.setitem(vm606.make_registry.__globals__, "gcloud", with_condition)
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "Can't set conditional policy on this resource" in err and "was created but granting" in err, err
    assert not _repo_file(fake).exists() and "deleted and verified absent" in err


def test_no_binding_up_adds_to_a_repository_carries_a_condition(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    adds = [c["argv"] for c in fake_vm606.calls(fake) if c["argv"][:3] == ["artifacts", "repositories", "add-iam-policy-binding"]]
    assert len(adds) == 2 and not [a for a in adds if any("condition" in x for x in a)]


def test_a_binding_that_cannot_be_granted_deletes_the_repository(fake, capsys, monkeypatch):
    monkeypatch.setenv("FAKE_AR_BINDING_FAIL", "1")
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 2 and "was created but granting" in err and "PERMISSION_DENIED" in err, err
    assert not _repo_file(fake).exists() and "deleted and verified absent" in err
    calls = [c["argv"] for c in fake_vm606.calls(fake)]
    assert not [c for c in calls if c[:3] == ["compute", "instances", "create"]]


def test_every_other_conditional_binding_the_bench_makes_is_on_a_resource_that_takes_one():
    """The three places the bench passes a condition: _binding_argv (project, service account, bucket: made live with a condition) and
    the node SA's project bindings; a repository is not among them (vm606 `up`'s repository bindings have none)."""
    import inspect
    src = inspect.getsource(vm606)
    conds = [ln.strip() for ln in src.splitlines() if "--condition-from-file" in ln and not ln.strip().startswith("#")]
    assert len(conds) == 2, conds                               # _binding_argv and node_binding_argv: not the repository's add
    assert "artifacts" not in inspect.getsource(vm606._binding_argv)


def test_a_run_with_no_candidate_arm_makes_no_registry(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch, env=dict(ENV))
    assert rc == 0, err
    assert _ar_changes(fake) == []
    assert not (fake / "repos").exists() or not list((fake / "repos").glob("*.json"))
    assert "registry" not in _state()


def test_up_dry_creates_nothing(fake, capsys, monkeypatch):
    rc, out, err = _up(capsys, monkeypatch, yes=False)
    assert rc == 0, err
    assert f"DRY-RUN: gcloud artifacts repositories create {NAME}" in out and _ar_changes(fake) == []
    assert not _repo_file(fake).exists()


def test_up_refuses_before_anything_when_the_artifact_registry_api_is_not_enabled(fake, capsys, monkeypatch):
    monkeypatch.setenv("FAKE_SERVICES_DISABLED", "artifactregistry.googleapis.com")
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc != 0 and "artifactregistry.googleapis.com is not enabled" in err and "Nothing was created" in err
    assert not [v for v in _verbs(fake) if "create" in v or "add-iam-policy-binding" in v]


def test_up_refuses_a_registry_of_the_runs_name_that_already_exists(fake, capsys, monkeypatch):
    (fake / "repos").mkdir()
    _repo_file(fake).write_text(json.dumps({"name": f"projects/{PROJECT}/locations/{REGION}/repositories/{NAME}",
                                            "format": "DOCKER", "labels": {}}))
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc != 0 and f"the registry {NAME} already exists" in err
    assert not [v for v in _verbs(fake) if "instances create" in v]


def test_up_reads_the_registry_back_and_refuses_one_that_is_not_as_made(fake, capsys, monkeypatch):
    monkeypatch.setenv("FAKE_AR_ON_CREATE", json.dumps({"format": "MAVEN"}))
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc != 0 and "is not as up makes it" in err and "its format is 'MAVEN'" in err
    assert not _repo_file(fake).exists() and "deleted and verified absent" in err          # no leak
    monkeypatch.delenv("FAKE_AR_ON_CREATE")


def test_up_reads_the_bindings_back_and_refuses_a_lost_one(fake, capsys, monkeypatch):
    monkeypatch.setenv("FAKE_IAM_LOST_WRITE", "roles/artifactregistry.reader")
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc != 0 and "roles/artifactregistry.reader" in err and "is not held" in err
    assert not _repo_file(fake).exists() and "deleted and verified absent" in err          # no leak


def test_the_bindings_check_names_an_extra_one(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    with gcevm.call_bound(60):
        assert vm606.registry_bindings_off(RUN, PROJECT, ZONE) == []
    pol = fake_vm606.policy(fake, f"repo-{NAME}")
    pol["bindings"].append({"role": "roles/artifactregistry.repoAdmin", "members": ["user:x@example.invalid"]})
    (fake / "policies" / f"repo-{NAME}.json").write_text(json.dumps(pol))
    with gcevm.call_bound(60):
        off = vm606.registry_bindings_off(RUN, PROJECT, ZONE)
    assert any("repoAdmin" in x and "which up does not grant" in x for x in off)
    # a binding that carries a condition is not what up grants either
    pol["bindings"] = [b for b in pol["bindings"] if "repoAdmin" not in b["role"]]
    pol["bindings"][0]["condition"] = {"title": "x", "expression": "true"}
    (fake / "policies" / f"repo-{NAME}.json").write_text(json.dumps(pol))
    with gcevm.call_bound(60):
        off = vm606.registry_bindings_off(RUN, PROJECT, ZONE)
    assert any("under a condition" in x for x in off)


def test_down_deletes_the_registry_and_verifies_it_absent(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched", "--skip-launcher-check")
    assert rc == 0, err
    assert f"registry {NAME} deleted and verified absent" in out
    assert not _repo_file(fake).exists() and not (fake / "policies" / f"repo-{NAME}.json").exists()


def test_down_refuses_and_names_a_registry_that_is_left_behind(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch)
    assert rc == 0, err
    monkeypatch.setenv("FAKE_AR_DELETE_LOST", "1")
    rc, _out, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched", "--skip-launcher-check")
    assert rc != 0 and f"the registry {NAME} still answers after its delete" in err


def test_down_of_a_run_that_made_no_registry_says_so(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch, env=dict(ENV))
    assert rc == 0, err
    rc, out, err = _run(capsys, "down", "--run", RUN, "--yes", "--discard-unfetched", "--skip-launcher-check")
    assert rc == 0, err
    assert f"registry {NAME}: none" in out


def _repo(fake, name, labels):
    (fake / "repos").mkdir(exist_ok=True)
    (fake / "repos" / f"{name}.json").write_text(json.dumps({
        "name": f"projects/{PROJECT}/locations/{vm606.registry_location(vm606.DEFAULT_ZONE)}/repositories/{name}",
        "format": "DOCKER", "labels": labels}))


def test_reap_deletes_an_expired_registry_and_leaves_the_rest(fake, capsys):
    now = int(time.time())
    _repo(fake, "snowplow-bench-old", {"owner": "snowplow-bench", "run": "old", "expires-at": str(now - 60)})
    _repo(fake, "snowplow-bench-live", {"owner": "snowplow-bench", "run": "live", "expires-at": str(now + 3600)})
    _repo(fake, "snowplow-bench-nolabel", {"owner": "snowplow-bench", "run": "x"})
    _repo(fake, "snowplow-bench-theirs", {"owner": "someone-else", "expires-at": str(now - 60)})
    _repo(fake, "unrelated-repo", {"owner": "snowplow-bench", "expires-at": str(now - 60)})
    rc, out, err = _run(capsys, "reap", "--yes")
    assert rc == 0, err
    left = sorted(p.stem for p in (fake / "repos").glob("*.json"))
    assert left == ["snowplow-bench-live", "snowplow-bench-nolabel", "snowplow-bench-theirs", "unrelated-repo"]
    assert "registry snowplow-bench-old: expired" in out and "in use until its expiry" in out
    assert "LEFT: no readable expiry" in out and "not vm606's" in out


def test_reap_dry_deletes_nothing(fake, capsys):
    _repo(fake, "snowplow-bench-old", {"owner": "snowplow-bench", "run": "old", "expires-at": str(int(time.time()) - 60)})
    rc, out, err = _run(capsys, "reap")
    assert rc == 0, err
    assert (fake / "repos" / "snowplow-bench-old.json").exists() and "would be deleted" in out


def test_the_registrys_names_are_the_runs_own():
    assert vm606.registry_name("run34") == "snowplow-bench-run34" == candidate.REPO_PREFIX + "run34"
    assert vm606.registry_path("p", "run34", "europe-west4-a") == "europe-west4-docker.pkg.dev/p/snowplow-bench-run34"
    assert vm606.registry_labels("run34", 15, "2026-11-29T12:00:00Z").endswith(",expires-at=1795953600")


def test_plan_iam_says_the_registry_is_repository_level_and_the_vm_gets_podman(fake, capsys):
    rc, out, err = _run(capsys, "plan-iam")
    assert rc == 0, err
    assert "REPOSITORY-level bindings only" in out and "roles/artifactregistry.writer" in out and "roles/artifactregistry.reader" in out
    assert "no Artifact Registry role on the project" in out
    assert "artifactregistry.repositories.create" in out
    assert " podman" in vm606.startup_script() and '"podman": out("podman", "--version")' in vm606.startup_script()
    # the required APIs of a release run do not include Artifact Registry (only a candidate run calls it)
    from bench import gcp_apis
    assert gcp_apis.CANDIDATE_API not in gcp_apis.required()["apis"]


def test_the_startup_script_installs_what_the_build_needs_and_the_readiness_checks_it():
    script = vm606.startup_script()
    assert "podman iptables nftables aardvark-dns" in script and '"iptables": out("iptables", "--version")' in script
    assert '"ip6tables": out("ip6tables", "--version")' in script
    assert vm606.bootstrap_mismatch(BOOT) == []                     # a release run's readiness is unchanged
    assert vm606.bootstrap_mismatch(BOOT, vm606.CANDIDATE_TOOLS)[:5] == [
        "podman missing (a candidate arm's build needs it)", "iptables missing (a candidate arm's build needs it)",
        "ip6tables missing (a candidate arm's build needs it)", "nft missing (a candidate arm's build needs it)",
        "aardvark-dns missing (a candidate arm's build needs it)"]
    assert vm606.bootstrap_mismatch(TOOLS_BOOT, vm606.CANDIDATE_TOOLS) == []


def test_up_for_a_candidate_run_refuses_a_vm_that_bootstrapped_without_podman_or_iptables(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch, boot=BOOT)
    assert rc != 0 and "podman missing" in err and "iptables missing" in err and "ip6tables missing" in err


# ─── #1690: run 34's launch refused at the build's network control: netavark needs `nft` (the bootstrap installed podman and iptables with
# --no-install-recommends, so nftables and aardvark-dns were never there) ───────────────────────────────────────────────────────────

def test_the_apt_list_names_every_package_the_build_network_needs_explicitly_and_keeps_no_install_recommends():
    script = vm606.startup_script()
    line = next(ln for ln in script.splitlines() if ln.startswith("apt-get install") and "podman" in ln)
    assert "--no-install-recommends" in line
    for pkg in ("podman", "iptables", "nftables", "aardvark-dns"):
        assert f" {pkg}" in line, pkg
    assert vm606.BOOT_APT_PACKAGES == "podman iptables nftables aardvark-dns"
    assert {"nft", "aardvark-dns"} <= set(vm606.CANDIDATE_TOOLS)


def test_the_bootstrap_starts_one_container_on_a_throwaway_network_and_records_the_result():
    script = vm606.startup_script()
    assert 'subprocess.run(["podman", "network", "create", net]' in script
    assert '"podman", "run", "--rm", "--network", net, "golang:1.25.11-trixie", "true"' in script
    assert 'subprocess.run(["podman", "network", "rm", "-f", net]' in script                    # removed in every case (finally)
    assert '"container_start": container_start()' in script and '"nft": out("nft", "--version")' in script
    assert 'dpkg-query", "-W", "-f=${Version}", "aardvark-dns"' in script


def test_the_probe_image_is_the_dockerfiles_first_stage():
    """`up` must prove exactly what launch needs: the image the build's probe runs (candidate.probe_block: the Dockerfile's FROM)."""
    dockerfile = Path(__file__).resolve().parents[3] / "Dockerfile"
    assert candidate._FROM.search(dockerfile.read_text()).group(1) == vm606.PROBE_IMAGE, (
        "go/snowplow/Dockerfile's first stage changed: the bootstrap's probe image (vm606.PROBE_IMAGE) must follow it")


def test_the_bootstrap_script_is_valid_bash_and_its_python_compiles(tmp_path):
    import subprocess
    script = vm606.startup_script()
    f = tmp_path / "boot.sh"
    f.write_text(script)
    assert subprocess.run(["bash", "-n", str(f)]).returncode == 0
    py = script.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    compile(py, "bootstrap", "exec")


def test_up_refuses_a_bootstrap_with_no_container_start_result(fake, capsys, monkeypatch):
    boot = {k: v for k, v in TOOLS_BOOT.items() if k != "container_start"}
    rc, _out, err = _up(capsys, monkeypatch, boot=boot)
    assert rc != 0 and "container start is not recorded" in err, err


def test_up_refuses_a_failed_container_start_with_its_real_error(fake, capsys, monkeypatch):
    real = ("podman run rc=126: 2026-12-01T06:36:11Z\" level=warning msg=\"aardvark-dns binary not found, container dns will not be "
            "enabled\"\nError: netavark: nftables error: unable to execute nft: No such file or directory (os error 2)")
    rc, _out, err = _up(capsys, monkeypatch, boot={**TOOLS_BOOT, "container_start": "FAILED: " + real})
    assert rc != 0 and "unable to execute nft" in err and "container start is 'FAILED:" in err, err


def test_mutant_a_missing_nft_is_refused_for_a_candidate_run_and_not_for_a_release_run(fake, capsys, monkeypatch):
    boot = {k: v for k, v in TOOLS_BOOT.items() if k != "nft"}
    rc, _out, err = _up(capsys, monkeypatch, boot=boot)
    assert rc != 0 and "nft missing" in err, err


def test_a_release_run_does_not_need_the_container_start(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch, env=dict(ENV), boot={**BOOT, "container_start": "FAILED: x"})
    assert rc == 0, err


def test_up_for_a_release_run_does_not_need_them(fake, capsys, monkeypatch):
    rc, _out, err = _up(capsys, monkeypatch, env=dict(ENV), boot=BOOT)
    assert rc == 0, err
