"""#1656 part B: the CANDIDATE arm (bench/candidate.py).

A paired run may measure a reviewed, unmerged PR build. Images are built from main only, so the bench builds the candidate image
itself, on the run's VM, into the run's private registry. An arm declared as a candidate names its PR(s) and commit; the kit's
live conditions are `candidate.verify` (C1 PR open and same-repo, C2 PASS at the live head, C3 the commit is the head or a clean
merge of main and exactly the PASS heads with no code of its own); `candidate.build` builds the verified commit and reads the
PUSHED image back (digest, revision label = the commit); every launcher checks the declaration offline.

Everything here uses a real scratch git repository (the merge arms and the build's clone), a fake GitHub, and shims for
podman and the registry read-back: no network, no gcloud, no cluster, no credential, no paid resource.
"""

from __future__ import annotations

import json
import os
import sys
import subprocess
import tempfile
from pathlib import Path

import pytest
import yaml

from bench import candidate, custlat, installer_values, vm606
from tests.test_606 import _run606
from tests.test_run15_customer_latency import (  # noqa: F401
    DIG_A, DIG_B, NA, NB, _calls as _pair_calls, _launch, pairbed, va)
from tests.test_run15_customer_latency import _ab

BENCH = Path(__file__).resolve().parents[1]
DIG = "sha256:" + "cd" * 32
REGISTRY = "europe-west4-docker.pkg.dev/operations-dev-krateo-io/snowplow-bench-run34"
REPO = "operations-dev-krateo-io/snowplow-bench-run34/snowplow"
HOST = "europe-west4-docker.pkg.dev"
NUMBERS = [1648, 1654]


# ─── a scratch repository and a fake GitHub ─────────────────────────────────


def git(repo, *args, **kw):
    e = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
    r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, env=e)
    assert r.returncode == 0 or kw.get("ok"), (args, r.stdout, r.stderr)
    return r.stdout.strip()


def commit_file(repo, name, text, msg):
    Path(repo, name).write_text(text)
    git(repo, "add", name)
    git(repo, "commit", "-q", "-m", msg)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path):
    r = tmp_path / "scratch"
    r.mkdir()
    git(r, "init", "-q", "-b", "main")
    commit_file(r, "a.txt", "a\n", "base a")
    (r / "go" / "snowplow").mkdir(parents=True)
    commit_file(r, "go/snowplow/Dockerfile", "FROM scratch\n", "the Dockerfile")
    m0 = commit_file(r, "b.txt", "b\n", "base b")
    out = {"dir": str(r), "main": m0}
    for name, (f, text) in {"pr1": ("a.txt", "a1\n"), "pr2": ("b.txt", "b2\n"), "pr3": ("a.txt", "conflicting\n")}.items():
        git(r, "checkout", "-q", "-b", name, m0)
        out[name] = commit_file(r, f, text, name)
    git(r, "checkout", "-q", "--detach", m0)
    return out


def octopus(repo, heads, extra=None, message="combined"):
    """The merge commit of main and `heads` (one commit, parents main + heads); `extra`: a file change of its own."""
    r = repo["dir"]
    git(r, "checkout", "-q", "--detach", repo["main"])
    git(r, "merge", "-q", "--no-ff", "--no-commit", *heads)
    if extra:
        Path(r, extra).write_text("extra code\n")
        git(r, "add", extra)
    git(r, "commit", "-q", "-m", message)
    return git(r, "rev-parse", "HEAD")


class FakeGithub:
    """gh api, from the scratch repository: PRs, comments, commits and compare, each a plain dict a test edits."""

    def __init__(self, repo, prs):
        self.repo = repo
        self.pulls = {n: {"state": "open", "head": {"sha": sha, "repo": {"full_name": candidate.REPO, "fork": False}},
                          "base": {"ref": "main"}} for n, sha in prs.items()}
        self.comments = {n: [self.review(n, sha)] for n, sha in prs.items()}

    @staticmethod
    def review(n, sha, body=None, assoc="MEMBER"):
        return {"body": body or f"PASS at {sha}\nlooks right", "author_association": assoc,
                "user": {"login": "reviewer"}, "html_url": f"https://example.invalid/{n}#{sha[:8]}"}

    def __call__(self, path, paginate=False):
        p = path.removeprefix(f"repos/{candidate.REPO}/")
        d = self.repo["dir"]
        if p.startswith("pulls/"):
            return self.pulls.get(int(p.split("/")[1]))
        if p.startswith("issues/"):
            return self.comments.get(int(p.split("/")[1]))
        if p.startswith("commits/"):
            sha = p.split("/")[1]
            parents = git(d, "rev-list", "--parents", "-n", "1", sha).split()[1:]
            return {"parents": [{"sha": x} for x in parents], "commit": {"tree": {"sha": git(d, "rev-parse", f"{sha}^{{tree}}")}}}
        if p.startswith("compare/"):
            a = p.removeprefix("compare/").split("...")[0]
            if a == self.repo["main"]:
                return {"status": "identical"}
            anc = subprocess.run(["git", "-C", d, "merge-base", "--is-ancestor", a, self.repo["main"]]).returncode == 0
            return {"status": "ahead" if anc else "diverged"}
        return None


def run_verify(repo, gh, prs, commit):
    return candidate.verify(prs, commit, repo["dir"], api=gh)


def failed(res):
    return [x["line"] for x in res["checks"] if not x["ok"]]


# ─── the dry pass: a valid candidate ────────────────────────────────────────


def test_a_single_pr_candidate_is_its_head(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = run_verify(repo, gh, [1648], repo["pr1"])
    assert res["ok"], failed(res)
    c = res["candidate"]
    assert c["kind"] == "candidate_arm/1" and "digest" not in c and "package" not in c   # the image is the build's
    assert c["tag"] == c["commit"] == repo["pr1"] and c["prs"] == [1648]
    assert c["tree"] == git(repo["dir"], "rev-parse", f"{repo['pr1']}^{{tree}}") or c["tree"] is None
    assert c["pull_requests"][0]["pass"]["login"] == "reviewer"


def test_a_combined_candidate_is_main_plus_exactly_the_pass_heads_with_no_code_of_its_own(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    combined = octopus(repo, [repo["pr1"], repo["pr2"]])
    res = run_verify(repo, gh, NUMBERS, combined)
    assert res["ok"], failed(res)
    assert res["candidate"]["merge_parents"] == [repo["main"], repo["pr1"], repo["pr2"]]
    assert any("has no code of its own" in x["line"] for x in res["checks"])


def test_a_code_pass_line_stands_for_a_pr_held_open_only_for_the_measurement(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], body=f"held open for run 34\ncode: PASS at {repo['pr1']}\n")]
    assert run_verify(repo, gh, [1648], repo["pr1"])["ok"]


# ─── one refusal each ───────────────────────────────────────────────────────


def test_refuses_a_fork_pr(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.pulls[1648]["head"]["repo"] = {"full_name": "someone/snowplow", "fork": True}
    res = run_verify(repo, gh, [1648], repo["pr1"])
    assert not res["ok"] and any("NOT a branch of" in x for x in failed(res))


def test_refuses_a_pr_that_is_not_open(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.pulls[1648]["state"] = "closed"
    assert any("must be open" in x for x in failed(run_verify(repo, gh, [1648], repo["pr1"])))


def test_refuses_a_head_that_moved_after_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    git(repo["dir"], "checkout", "-q", "pr1")
    moved = commit_file(repo["dir"], "a.txt", "a1\nmore\n", "after the review")
    gh.pulls[1648]["head"]["sha"] = moved
    res = run_verify(repo, gh, [1648], moved)
    assert not res["ok"] and any("MOVED after PASS" in x for x in failed(res))


def test_refuses_a_missing_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], body="looks fine to me, no verdict")]
    res = run_verify(repo, gh, [1648], repo["pr1"])
    assert not res["ok"] and any("NO reviewer PASS" in x for x in failed(res))


def test_a_pass_by_a_stranger_is_no_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], assoc="NONE")]
    assert any("NO reviewer PASS" in x for x in failed(run_verify(repo, gh, [1648], repo["pr1"])))


def test_a_pass_must_be_a_full_sha_at_the_start_of_the_comment(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    for body in (f"PASS at {repo['pr1'][:12]}", f"I think PASS at {repo['pr1']}", f"FAIL at {repo['pr1']}"):
        gh.comments[1648] = [gh.review(1648, repo["pr1"], body=body)]
        assert not run_verify(repo, gh, [1648], repo["pr1"])["ok"], body


def test_refuses_a_combined_commit_with_extra_changes(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    combined = octopus(repo, [repo["pr1"], repo["pr2"]], extra="sneaky.txt")
    res = run_verify(repo, gh, NUMBERS, combined)
    assert not res["ok"] and any("tree" in x and "no code of its own" in x for x in failed(res))


def test_refuses_a_combined_commit_missing_or_adding_a_parent(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    # missing: the merge of main and pr1 alone names two PRs' worth of heads wrongly
    only_one = octopus(repo, [repo["pr1"]])
    assert any("merge parents" in x for x in failed(run_verify(repo, gh, NUMBERS, only_one)))
    # one PASS head alone cannot stand for two PRs
    assert any("ONE merge commit" in x for x in failed(run_verify(repo, gh, NUMBERS, repo["pr1"])))
    # adding: a commit with a third parent (the unreviewed pr3) beside the two PASS heads
    d = repo["dir"]
    tree = git(d, "rev-parse", f"{octopus(repo, [repo['pr1'], repo['pr2']])}^{{tree}}")
    extra = git(d, "commit-tree", tree, "-p", repo["main"], "-p", repo["pr1"], "-p", repo["pr2"], "-p", repo["pr3"], "-m", "x")
    assert any("merge parents" in x for x in failed(run_verify(repo, gh, NUMBERS, extra)))


def test_refuses_a_combined_commit_whose_first_parent_is_not_main(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    d = repo["dir"]
    tree = git(d, "rev-parse", f"{octopus(repo, [repo['pr1'], repo['pr2']])}^{{tree}}")
    # parents (pr1's head, main, pr2's head): the set is right, the first parent is not main
    off = git(d, "commit-tree", tree, "-p", repo["pr1"], "-p", repo["main"], "-p", repo["pr2"], "-m", "x")
    res = run_verify(repo, gh, NUMBERS, off)
    assert not res["ok"] and any("merge parents" in x or "is on main" in x for x in failed(res))


def test_refuses_two_prs_that_do_not_merge_cleanly(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr3"]})
    d = repo["dir"]
    git(d, "checkout", "-q", "--detach", repo["main"])
    # build a commit with the right parents but a tree taken from one side (no clean merge exists)
    tree = git(d, "rev-parse", f"{repo['pr1']}^{{tree}}")
    fake = git(d, "commit-tree", tree, "-p", repo["main"], "-p", repo["pr1"], "-p", repo["pr3"], "-m", "conflict")
    res = run_verify(repo, gh, NUMBERS, fake)
    assert not res["ok"] and any("is not clean" in x for x in failed(res))


def test_an_unread_fact_is_a_failure_never_a_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    del gh.pulls[1648]
    assert not run_verify(repo, gh, [1648], repo["pr1"])["ok"]
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    del gh.comments[1648]
    assert not run_verify(repo, gh, [1648], repo["pr1"])["ok"]
    assert not run_verify(repo, gh, [1648], "abc")["ok"]
    assert not candidate.verify([], repo["pr1"], repo["dir"], api=gh)["ok"]


# ─── the declaration, offline ───────────────────────────────────────────────

SHA = "a1" * 20


def decl(**o):
    v = dict(label="N2", tag=SHA, digest="", registry="", repository="", prs="1648 1654", commit=SHA)
    v.update(o)
    return candidate.check_declaration(**v)


BUILT = dict(digest=DIG, registry=HOST, repository=REPO)


def test_a_release_arm_declares_nothing_and_a_whole_declaration_is_named():
    assert decl(prs="", commit="") is None
    d = decl()
    assert d["prs"] == [1648, 1654] and not d["built"] and "#1648, #1654 at a1a1a1a1a1a1" in candidate.name(d)
    b = decl(**BUILT)
    assert b["built"] and f"from {HOST}/{REPO}" in candidate.name(b)


@pytest.mark.parametrize("over,words", [
    ({"prs": ""}, "CANDIDATE_PRS not set"),
    ({"commit": ""}, "CANDIDATE_COMMIT not set"),
    ({"tag": "1.12.77"}, "is not the candidate commit"),
    ({"tag": "latest", "commit": "latest"}, "not a full 40-hex"),
    ({"prs": "1648 x"}, "not a PR number"),
    ({"prs": "1648 1648"}, "names a PR twice"),
    ({"digest": DIG}, "never typed"),                                    # an unbuilt arm has no digest of its own
    ({**BUILT, "registry": ""}, "set together or not at all"),
    ({**BUILT, "registry": "ghcr.io"}, "not an Artifact Registry host"),
    ({**BUILT, "repository": "krateo-platformops/snowplow"}, "is not <project>/snowplow-bench-"),
    ({**BUILT, "digest": "sha256:abc"}, "not the build's sha256"),
])
def test_an_inconsistent_declaration_is_refused_by_name(over, words):
    with pytest.raises(candidate.Refused, match=words):
        decl(**over)


# ─── the build (shims for podman and the registry read-back) ────────────────


class Shim:
    """`run` for candidate.build: git is real (against the scratch repository), sudo podman is recorded and its push writes the
    digest file; `sudo -n podman login` receives the token on stdin and must never see it in argv."""

    def __init__(self, repo, digest=DIG, fail=None, head=None):
        self.repo, self.digest, self.fail, self.head, self.calls, self.stdin = repo, digest, fail, head, [], []

    def __call__(self, argv, **kw):
        self.calls.append(argv)
        if argv[:3] == ["sudo", "-n", "podman"]:
            verb = argv[3]
            if verb == self.fail:
                return subprocess.CompletedProcess(argv, 125, "", f"{verb}: boom")
            if verb == "login":
                self.stdin.append(kw.get("input"))
            if verb == "push":
                Path(argv[argv.index("--digestfile") + 1]).write_text(self.digest)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["git", "-C"] and argv[3:] == ["rev-parse", "HEAD"] and self.head:
            return subprocess.CompletedProcess(argv, 0, self.head + "\n", "")
        return candidate._run(argv, **kw)


def run_build(repo, tmp_path, commit=None, shim=None, read_back=None):
    commit = commit or repo["pr1"]
    shim = shim or Shim(repo)
    work = Path(tempfile.mkdtemp(dir=tmp_path))
    rb = read_back or (lambda tag, package, host, bearer: (shim.digest, commit, ""))
    rec = candidate.build(commit, REGISTRY, str(work), repo_url=repo["dir"], run=shim, token=lambda run: "TOKEN-sentinel",
                          read_back=rb)
    return rec, shim, work


def test_a_valid_build_pushes_the_verified_commit_and_records_the_read_back_digest(repo, tmp_path):
    rec, shim, work = run_build(repo, tmp_path)
    c = repo["pr1"]
    assert rec["kind"] == "candidate_build/1" and rec["digest"] == DIG and rec["commit"] == c
    assert rec["registry"] == HOST and rec["repository"] == REPO and rec["ref"] == f"{HOST}/{REPO}:{c}@{DIG}"
    build = next(x for x in shim.calls if x[3:4] == ["build"])
    assert f"COMMIT_HASH={c}" in build and f"org.opencontainers.image.revision={c}" in build
    assert build[build.index("--file") + 1].endswith("/src/go/snowplow/Dockerfile") and build[-1].endswith("/src/go/snowplow")
    assert build[build.index("--tag") + 1] == f"{HOST}/{REPO}:{c}"
    # the token goes in on stdin only, and the auth file that held it is gone
    assert shim.stdin == ["TOKEN-sentinel"] and not any("TOKEN-sentinel" in " ".join(x) for x in shim.calls)
    assert not (work / "registry-auth.json").exists()
    assert set(rec) >= {"revision_label", "built_at"}


@pytest.mark.parametrize("fail,words", [("build", "podman build failed"), ("login", "podman login failed"),
                                        ("push", "podman push failed")])
def test_a_failed_podman_step_stops_the_build(repo, tmp_path, fail, words):
    with pytest.raises(candidate.Refused, match=words):
        run_build(repo, tmp_path, shim=Shim(repo, fail=fail))


def test_the_build_refuses_a_checkout_whose_head_is_not_the_commit(repo, tmp_path):
    with pytest.raises(candidate.Refused, match="is not the candidate commit"):
        run_build(repo, tmp_path, shim=Shim(repo, head=repo["main"]))


def test_the_build_refuses_a_commit_the_repository_does_not_have(repo, tmp_path):
    with pytest.raises(candidate.Refused, match="git (fetch|checkout)"):
        run_build(repo, tmp_path, commit="ab" * 20)


def test_the_build_refuses_a_pushed_image_that_reads_back_as_another_digest(repo, tmp_path):
    other = "sha256:" + "ee" * 32
    with pytest.raises(candidate.Refused, match="read back as"):
        run_build(repo, tmp_path, read_back=lambda *a: (other, repo["pr1"], ""))


def test_the_build_refuses_a_revision_label_that_is_not_the_commit(repo, tmp_path):
    with pytest.raises(candidate.Refused, match="revision label"):
        run_build(repo, tmp_path, read_back=lambda *a: (DIG, repo["main"], ""))
    with pytest.raises(candidate.Refused, match="revision label"):
        run_build(repo, tmp_path, read_back=lambda *a: (DIG, None, "the image could not be read"))


def test_the_build_refuses_a_registry_that_is_not_the_runs_private_one(repo, tmp_path):
    with pytest.raises(candidate.Refused, match="is not <location>-docker.pkg.dev"):
        candidate.build(repo["pr1"], "ghcr.io/krateo-platformops", str(tmp_path), repo_url=repo["dir"])


def test_the_read_back_goes_through_the_registry_api_with_the_vm_token_by_the_commit_tag():
    seen = []

    class R:
        def __init__(self, body, headers=None):
            self.body, self.headers = json.dumps(body).encode(), headers or {}

        def read(self):
            return self.body

    def opener(req, timeout=0):
        seen.append((req.full_url, req.headers.get("Authorization")))
        if "/manifests/" in req.full_url:
            return R({"config": {"digest": "sha256:cfg"}}, {"Docker-Content-Digest": DIG})
        return R({"config": {"Labels": {"org.opencontainers.image.revision": "c" * 40}}})

    got = candidate.registry("c" * 40, REPO, HOST, lambda: "T", urlopen=opener)
    assert got == (DIG, "c" * 40, "")
    assert seen[0] == (f"https://{HOST}/v2/{REPO}/manifests/{'c' * 40}", "Bearer T")


def test_the_access_token_is_the_vm_identitys_and_an_empty_one_refuses():
    ok = candidate.access_token(lambda argv: subprocess.CompletedProcess(argv, 0, "tok\n", ""))
    assert ok == "tok"
    with pytest.raises(candidate.Refused):
        candidate.access_token(lambda argv: subprocess.CompletedProcess(argv, 0, "", ""))


# ─── the installer's values ─────────────────────────────────────────────────


def test_the_values_point_the_arms_image_registry_repository_and_tag_at_the_runs_build():
    release = yaml.safe_load(installer_values.document("1.12.77"))
    cand = yaml.safe_load(installer_values.document(SHA, "", None, REPO, HOST))
    assert "repository" not in release["componentValues"]["snowplow"]["image"]
    assert cand["componentValues"]["snowplow"]["image"] == {"tag": SHA, "repository": REPO, "registry": HOST}
    # a release arm's document is byte-identical to what it was before the candidate arm existed
    assert installer_values.document("1.12.77") == installer_values.document("1.12.77", "", None, "", "")


def _cand_env_file():
    env = {"RUNS": "N1 N2", "INSTALLER_VERSION": "0.3.714"}
    for x, tag in (("N1", "1.12.77"), ("N2", SHA)):
        env.update({f"RUN_NAME_{x}": f"n-{x}", f"SNOWPLOW_TAG_{x}": tag, f"BENCH_606_GO_{x}": "20261129-x"})
    env["EXPECTED_IMAGE_DIGEST_N1"] = DIG
    env.update(CANDIDATE_PRS_N2="1648", CANDIDATE_COMMIT_N2=SHA)
    return env


def test_the_laptop_check_takes_a_candidate_arm_with_no_digest_and_refuses_what_the_build_gives():
    env = _cand_env_file()
    assert vm606.check_env(env) == ["N1", "N2"]
    for k, v, words in (("EXPECTED_IMAGE_DIGEST_N2", DIG, "never typed"),
                        ("SNOWPLOW_IMAGE_REGISTRY_N2", HOST, "built into the run's own registry"),
                        ("SNOWPLOW_IMAGE_REPOSITORY_N2", REPO, "built into the run's own registry"),
                        ("CANDIDATE_REGISTRY", REGISTRY, "given by `launch`"),
                        ("SNOWPLOW_TAG_N2", "1.12.78", "not the candidate commit")):
        with pytest.raises(vm606.Refused, match=words):
            vm606.check_env({**env, k: v})
    # a release arm still needs its digest
    with pytest.raises(vm606.Refused, match="EXPECTED_IMAGE_DIGEST_N1"):
        vm606.check_env({k: v for k, v in env.items() if k != "EXPECTED_IMAGE_DIGEST_N1"})


# ─── run606.sh and the launchers ────────────────────────────────────────────


def _cand_env(**o):
    e = dict(SNOWPLOW_TAG=SHA, EXPECTED_IMAGE_DIGEST=DIG, SNOWPLOW_IMAGE_REGISTRY=HOST, SNOWPLOW_IMAGE_REPOSITORY=REPO,
             CANDIDATE_PRS="1648 1654", CANDIDATE_COMMIT=SHA, BENCH_606_DRY_RUN="1", FAKE_FRONTEND_PIN="1.8.40")
    e.update(o)
    return e


def test_run606_dry_pass_writes_the_runs_registry_repository_and_tag_and_names_the_candidate(tmp_path):
    p = _run606(tmp_path, **_cand_env())
    assert p.returncode == 0, p.stderr[-3000:]
    vals = yaml.safe_load((tmp_path / "out" / "installer-values.yaml").read_text())
    assert vals["componentValues"]["snowplow"]["image"] == {"tag": SHA, "repository": REPO, "registry": HOST}
    assert "CANDIDATE ARM (#1656)" in p.stderr and "#1648, #1654" in p.stderr and f"{HOST}/{REPO}:{SHA}" in p.stderr
    assert f"DRY: snowplow pods imageID == {DIG} (else VOID)" in p.stderr


def test_run606_refuses_a_half_declared_or_inconsistent_candidate_before_anything(tmp_path):
    for over, words in (({"CANDIDATE_PRS": ""}, "CANDIDATE_PRS not set"), ({"SNOWPLOW_TAG": "1.12.77"}, "not the candidate commit"),
                        ({"SNOWPLOW_IMAGE_REGISTRY": ""}, "set together or not at all"),
                        ({"SNOWPLOW_IMAGE_REGISTRY": "", "SNOWPLOW_IMAGE_REPOSITORY": ""}, "never typed")):
        p = _run606(tmp_path, **_cand_env(**over))
        assert p.returncode == 2 and words in p.stderr, (over, p.stderr[-500:])
        assert not (tmp_path / "out" / "installer-values.yaml").exists()


def test_run606_release_arm_is_unchanged(tmp_path):
    p = _run606(tmp_path, BENCH_606_DRY_RUN="1")
    assert p.returncode == 0 and "CANDIDATE ARM" not in p.stderr
    vals = yaml.safe_load((tmp_path / "out" / "installer-values.yaml").read_text())
    assert "repository" not in vals["componentValues"]["snowplow"]["image"]


def _cand_pair(env, **o):
    """The pair bed with B a candidate: no digest in the env file, the commit as its tag, the run's registry from vm606."""
    e = {k: v for k, v in env.items() if k != "EXPECTED_IMAGE_DIGEST_B"}
    e.update(SNOWPLOW_TAG_B=SHA, CANDIDATE_PRS_B="1648 1654", CANDIDATE_COMMIT_B=SHA, CANDIDATE_REGISTRY=REGISTRY)
    e.update(o)
    return {k: v for k, v in e.items() if v is not None}


def test_pair_dry_pass_builds_nothing_and_a_candidate_arm_has_a_placeholder_digest(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    p = _launch(repo, _cand_pair(env), BENCH_606_DRY_RUN="1")
    assert p.returncode == 0, p.stderr[-3000:]
    log = (tmp / "pair" / "pair.log").read_text()
    assert f"DRY: run B (candidate): would build {SHA} from github.com/krateo-platformops/snowplow into {REGISTRY}/snowplow" in log
    assert f"B={NB} ({SHA}, CANDIDATE PRs 1648 1654 at {SHA} built into {REPO})" in log
    calls = [c for c in _pair_calls(fake) if " dry=1" in c and NB in c]
    assert calls and all(f"tag={SHA} digest=sha256:{'0' * 64}" in c for c in calls)


def test_the_pair_record_and_the_paired_verdict_name_the_candidate_arm(pairbed, va, tmp_path):  # noqa: F811
    """The launcher annotates pair.json after the build (the build itself needs a VM: its steps are held above); here the
    annotation and the verdict, through the same CLIs the launcher and run606_stats.sh call."""
    a, b = _ab(va)
    pj = tmp_path / "pair.json"
    pj.write_text(json.dumps({"kind": "pair", "runs": {"A": {"tag": "1.12.77", "digest": DIG_A},
                                                     "B": {"tag": SHA, "digest": DIG_B}}}))
    for k, f in (("a", a), ("b", b)):
        (tmp_path / f"{k}.json").write_text(json.dumps(f))
    out = subprocess.run([sys.executable, "-m", "bench.candidate", "check-env", "--label", "B", "--tag", SHA, "--digest", DIG_B,
                          "--registry", HOST, "--repository", REPO, "--prs", "1648 1654", "--commit", SHA,
                          "--annotate", str(pj)], capture_output=True, text=True, cwd=BENCH)
    assert out.returncode == 0, out.stderr
    rec = json.loads(pj.read_text())
    assert rec["runs"]["B"]["candidate"] == {"prs": [1648, 1654], "commit": SHA, "registry": HOST, "repository": REPO}
    assert "candidate" not in rec["runs"]["A"]
    r = subprocess.run([sys.executable, "-m", "bench.custlat", "pair", "--a", str(tmp_path / "a.json"), "--b",
                        str(tmp_path / "b.json"), "--a-label", "A", "--b-label", "B", "--record", str(pj),
                        "--expect-a", DIG_A, "--expect-b", DIG_B], capture_output=True, text=True, cwd=BENCH)
    v = json.loads(r.stdout)
    arms = v["candidate_arms"]
    assert arms["arms"]["B"]["candidate"]["commit"] == SHA and arms["arms"]["B"]["role"] == "candidate"
    assert "INFO arm A (baseline) is a release arm" in arms["lines"][0]
    assert f"INFO arm B (candidate) is a CANDIDATE ARM: PRs #1648, #1654, commit {SHA}" in arms["lines"][1]
    assert f"{HOST}/{REPO}" in arms["lines"][1]
    # an unreadable record says UNKNOWN, never "release arm"
    bad = candidate.pair_report(str(tmp_path / "nope.json"), ("A", "B"))
    assert "UNKNOWN" in bad["lines"][0]


def test_pair_refuses_each_inconsistent_candidate_before_any_run(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    for over, words in (({"CANDIDATE_PRS_B": None}, "CANDIDATE_PRS not set"),
                        ({"SNOWPLOW_TAG_B": "1.12.77"}, "not the candidate commit"),
                        ({"EXPECTED_IMAGE_DIGEST_B": DIG_B}, "never typed"),
                        ({"CANDIDATE_REGISTRY": None}, "CANDIDATE_REGISTRY is not set"),
                        ({"CANDIDATE_PRS": "1648"}, "is per run"),
                        ({"SNOWPLOW_IMAGE_REGISTRY": HOST}, "is per run")):
        p = _launch(repo, _cand_pair(env, **over), BENCH_606_DRY_RUN="1")
        assert p.returncode == 2 and words in p.stderr, (over, p.stderr[-500:])
        assert not [c for c in _pair_calls(fake) if " dry=" in c]


def test_a_candidate_arm_never_stands_in_the_replica_pair(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    e = _cand_pair(env, RUNS="A B C", PAIRS="A:B A:C", REPLICA_PAIR="A:B", RUN_NAME_C="snowplow-bench-r15c",
                   SNOWPLOW_TAG_C="1.12.56", EXPECTED_IMAGE_DIGEST_C="sha256:" + "d" * 64,
                   BENCH_606_GO_C=env["BENCH_606_GO_A"].replace(NA, "snowplow-bench-r15c"), OUT_C=str(tmp / "C"))
    p = _launch(repo, e)
    assert p.returncode == 2 and "run B is a candidate arm" in p.stderr, p.stderr[-800:]
    assert not _pair_calls(fake)


def test_two_candidate_arms_of_one_commit_compare_nothing(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    other = "b2" * 20
    e = _cand_pair({**env, "SNOWPLOW_TAG_A": other, "CANDIDATE_PRS_A": "1648", "CANDIDATE_COMMIT_A": other,
                    "EXPECTED_IMAGE_DIGEST_A": ""}, SNOWPLOW_TAG_B=other, CANDIDATE_COMMIT_B=other)
    p = _launch(repo, e, BENCH_606_DRY_RUN="1")
    assert p.returncode == 2 and "nothing to compare" in p.stderr, p.stderr[-800:]
