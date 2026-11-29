"""#1656 part B: the CANDIDATE arm (bench/candidate.py).

A paired run may measure a reviewed, unmerged PR build. An arm declared as a candidate names its PR(s) and commit; the
kit's live conditions are `candidate.verify` (C1 PR open and same-repo, C2 PASS at the live head, C3 the commit is the head
or a clean merge of main and exactly the PASS heads with no code of its own, C4 the digest from the candidate package and
a revision label equal to the commit); every launcher checks the declaration offline.

Everything here uses a real scratch git repository (the merge arms), a fake GitHub and a fake registry: no network, no
gcloud, no cluster, no credential, no paid resource.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest
import yaml

from bench import candidate, installer_values, vm606
from tests.test_606 import _run606
from tests.test_run15_customer_latency import (  # noqa: F401
    DIG_A, DIG_B, NA, NB, _calls as _pair_calls, _launch, pairbed, va)
from tests.test_run15_customer_latency import _ab

BENCH = Path(__file__).resolve().parents[1]
DIG = "sha256:" + "cd" * 32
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


def registry_for(commit, digest=DIG, revision=None, why=""):
    def reg(tag):
        assert tag == commit
        return (digest, revision if revision is not None else commit, why) if digest else (None, None, why)
    return reg


def run_verify(repo, gh, prs, commit, reg=None):
    return candidate.verify(prs, commit, repo["dir"], api=gh, reg=reg or registry_for(commit))


def failed(res):
    return [x["line"] for x in res["checks"] if not x["ok"]]


# ─── the dry pass: a valid candidate ────────────────────────────────────────


def test_a_single_pr_candidate_is_its_head(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = run_verify(repo, gh, [1648], repo["pr1"])
    assert res["ok"], failed(res)
    c = res["candidate"]
    assert c["kind"] == "candidate_arm/1" and c["package"] == candidate.PACKAGE == "krateo-platformops/snowplow-candidate"
    assert c["tag"] == c["commit"] == repo["pr1"] and c["digest"] == DIG and c["prs"] == [1648]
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


def test_refuses_a_revision_label_that_is_not_the_commit(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = run_verify(repo, gh, [1648], repo["pr1"], registry_for(repo["pr1"], revision=repo["main"]))
    assert not res["ok"] and any("revision label" in x for x in failed(res))
    res = run_verify(repo, gh, [1648], repo["pr1"], registry_for(repo["pr1"], revision=""))
    assert any("revision label" in x for x in failed(res))


def test_refuses_an_image_that_does_not_resolve(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = run_verify(repo, gh, [1648], repo["pr1"], registry_for(repo["pr1"], digest=None, why="the tag does not resolve"))
    assert not res["ok"] and any("resolves to None" in x for x in failed(res))


def test_an_unread_fact_is_a_failure_never_a_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    del gh.pulls[1648]
    assert not run_verify(repo, gh, [1648], repo["pr1"])["ok"]
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    del gh.comments[1648]
    assert not run_verify(repo, gh, [1648], repo["pr1"])["ok"]
    assert not run_verify(repo, gh, [1648], "abc")["ok"]
    assert not candidate.verify([], repo["pr1"], repo["dir"], api=gh, reg=registry_for(repo["pr1"]))["ok"]


def test_the_registry_reader_reads_the_candidate_package_by_the_commit_tag():
    seen = []

    class R:
        def __init__(self, body, headers=None):
            self.body, self.headers = json.dumps(body).encode(), headers or {}

        def read(self):
            return self.body

    def opener(req, timeout=0):
        url = req if isinstance(req, str) else req.full_url
        seen.append(url)
        if "/token" in url:
            return R({"token": "t"})
        if "/manifests/" in url:
            return R({"config": {"digest": "sha256:cfg"}}, {"Docker-Content-Digest": DIG})
        return R({"config": {"Labels": {"org.opencontainers.image.revision": "c" * 40}}})

    digest, rev, why = candidate.registry("c" * 40, urlopen=opener)
    assert (digest, rev, why) == (DIG, "c" * 40, "")
    assert all(candidate.PACKAGE in u for u in seen) and f"manifests/{'c' * 40}" in " ".join(seen)


# ─── the declaration, offline ───────────────────────────────────────────────

SHA = "a1" * 20


def decl(**o):
    v = dict(label="N2", tag=SHA, digest=DIG, repository=candidate.PACKAGE, prs="1648 1654", commit=SHA)
    v.update(o)
    return candidate.check_declaration(**v)


def test_a_release_arm_declares_nothing_and_a_whole_declaration_is_named():
    assert decl(repository="", prs="", commit="") is None
    d = decl()
    assert d["prs"] == [1648, 1654] and "#1648, #1654 at a1a1a1a1a1a1" in candidate.name(d)


@pytest.mark.parametrize("over,words", [
    ({"repository": ""}, "SNOWPLOW_IMAGE_REPOSITORY not set"),
    ({"prs": ""}, "CANDIDATE_PRS not set"),
    ({"commit": ""}, "CANDIDATE_COMMIT not set"),
    ({"repository": "krateo-platformops/snowplow"}, "the candidate package"),
    ({"tag": "1.12.77"}, "is not the candidate commit"),
    ({"tag": "latest", "commit": "latest"}, "not a full 40-hex"),
    ({"digest": "sha256:abc"}, "EXPECTED_IMAGE_DIGEST"),
    ({"prs": "1648 x"}, "not a PR number"),
    ({"prs": "1648 1648"}, "names a PR twice"),
])
def test_an_inconsistent_declaration_is_refused_by_name(over, words):
    with pytest.raises(candidate.Refused, match=words):
        decl(**over)


# ─── the installer's values ─────────────────────────────────────────────────


def test_the_values_point_the_arms_image_repository_and_tag_at_the_candidate():
    release = yaml.safe_load(installer_values.document("1.12.77"))
    cand = yaml.safe_load(installer_values.document(SHA, "", None, candidate.PACKAGE))
    assert "repository" not in release["componentValues"]["snowplow"]["image"]
    assert cand["componentValues"]["snowplow"]["image"] == {"tag": SHA, "repository": candidate.PACKAGE}
    # a release arm's document is byte-identical to what it was before the candidate arm existed
    assert installer_values.document("1.12.77") == installer_values.document("1.12.77", "", None, "")


def test_the_laptop_chart_check_reads_the_same_environment_as_the_launch():
    env = {"RUNS": "N1 N2", "INSTALLER_VERSION": "0.3.714"}
    for x, tag in (("N1", "1.12.77"), ("N2", SHA)):
        env.update({f"RUN_NAME_{x}": f"n-{x}", f"SNOWPLOW_TAG_{x}": tag, f"EXPECTED_IMAGE_DIGEST_{x}": DIG,
                    f"BENCH_606_GO_{x}": "20261129-x"})
    env.update(SNOWPLOW_IMAGE_REPOSITORY_N2=candidate.PACKAGE, CANDIDATE_PRS_N2="1648", CANDIDATE_COMMIT_N2=SHA)
    assert vm606.check_env(env) == ["N1", "N2"]
    with pytest.raises(vm606.Refused, match="not the candidate commit"):
        vm606.check_env(dict(env, SNOWPLOW_TAG_N2="1.12.78"))


# ─── run606.sh and the launchers ────────────────────────────────────────────


def _cand_env(**o):
    e = dict(SNOWPLOW_TAG=SHA, EXPECTED_IMAGE_DIGEST=DIG, SNOWPLOW_IMAGE_REPOSITORY=candidate.PACKAGE,
             CANDIDATE_PRS="1648 1654", CANDIDATE_COMMIT=SHA, BENCH_606_DRY_RUN="1", FAKE_FRONTEND_PIN="1.8.40")
    e.update(o)
    return e


def test_run606_dry_pass_writes_the_candidates_repository_and_tag_and_names_it(tmp_path):
    p = _run606(tmp_path, **_cand_env())
    assert p.returncode == 0, p.stderr[-3000:]
    vals = yaml.safe_load((tmp_path / "out" / "installer-values.yaml").read_text())
    assert vals["componentValues"]["snowplow"]["image"] == {"tag": SHA, "repository": candidate.PACKAGE}
    assert f"CANDIDATE ARM (#1656)" in p.stderr and "#1648, #1654" in p.stderr
    assert f"DRY: snowplow pods imageID == {DIG} (else VOID)" in p.stderr


def test_run606_refuses_a_half_declared_or_inconsistent_candidate_before_anything(tmp_path):
    for over, words in (({"CANDIDATE_PRS": ""}, "CANDIDATE_PRS not set"), ({"SNOWPLOW_TAG": "1.12.77"}, "not the candidate commit"),
                        ({"SNOWPLOW_IMAGE_REPOSITORY": "krateo-platformops/snowplow"}, "the candidate package")):
        p = _run606(tmp_path, **_cand_env(**over))
        assert p.returncode == 2 and words in p.stderr, (over, p.stderr[-500:])
        assert not (tmp_path / "out" / "installer-values.yaml").exists()


def test_run606_release_arm_is_unchanged(tmp_path):
    p = _run606(tmp_path, BENCH_606_DRY_RUN="1")
    assert p.returncode == 0 and "CANDIDATE ARM" not in p.stderr
    vals = yaml.safe_load((tmp_path / "out" / "installer-values.yaml").read_text())
    assert "repository" not in vals["componentValues"]["snowplow"]["image"]


def _cand_pair(env, **o):
    e = dict(env, SNOWPLOW_TAG_B=SHA, SNOWPLOW_IMAGE_REPOSITORY_B=candidate.PACKAGE, CANDIDATE_PRS_B="1648 1654",
             CANDIDATE_COMMIT_B=SHA)
    e.update(o)
    return e


def test_pair_dry_pass_with_a_candidate_arm_passes_the_arm_its_declaration(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    p = _launch(repo, _cand_pair(env), BENCH_606_DRY_RUN="1")
    assert p.returncode == 0, p.stderr[-3000:]
    assert f"B={NB} ({SHA}, CANDIDATE PRs 1648 1654 at {SHA} from {candidate.PACKAGE})" in (tmp / "pair" / "pair.log").read_text()


def test_pair_names_the_candidate_in_its_record_and_in_the_paired_verdict(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    a, b = _ab(va)
    (fake / f"{NA}.verdict.json").write_text(json.dumps(a))
    (fake / f"{NB}.verdict.json").write_text(json.dumps(b))
    p = _launch(repo, _cand_pair(env))
    assert p.returncode == 0, p.stderr[-3000:]
    pj = json.loads((tmp / "pair" / "pair.json").read_text())
    assert pj["runs"]["B"]["candidate"] == {"prs": [1648, 1654], "commit": SHA, "package": candidate.PACKAGE}
    assert pj["runs"]["B"]["image_repository"] == candidate.PACKAGE and "candidate" not in pj["runs"]["A"]
    v = json.loads((tmp / "pair" / "paired-verdict-A-B.json").read_text())
    assert v["candidate_arms"]["arms"]["B"]["candidate"]["commit"] == SHA
    assert f"INFO arm B (candidate) is a CANDIDATE ARM: PRs #1648, #1654, commit {SHA}" in v["candidate_arms"]["lines"][1]
    assert "INFO arm A (baseline) is a release arm" in v["candidate_arms"]["lines"][0]
    log = (tmp / "pair" / "pair.log").read_text()
    assert "A vs B: INFO arm B (candidate) is a CANDIDATE ARM" in log
    # the stand-in run606 saw the declaration through the per-run variables
    assert any(f"tag={SHA} digest={DIG_B}" in c for c in _pair_calls(fake))


def test_pair_refuses_each_inconsistent_candidate_before_any_run(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    for over, words in (({"CANDIDATE_PRS_B": None}, "CANDIDATE_PRS not set"),
                        ({"SNOWPLOW_TAG_B": "1.12.77"}, "not the candidate commit"),
                        ({"SNOWPLOW_IMAGE_REPOSITORY_B": "krateo-platformops/snowplow"}, "the candidate package"),
                        ({"CANDIDATE_PRS": "1648"}, "is per run")):
        p = _launch(repo, _cand_pair(env), **over)
        assert p.returncode == 2 and words in p.stderr, (over, p.stderr[-500:])
        assert not (fake / "calls").exists()


def test_a_candidate_arm_never_stands_in_the_replica_pair(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    e = _cand_pair(env, RUNS="A B C", PAIRS="A:B A:C", REPLICA_PAIR="A:B", RUN_NAME_C="snowplow-bench-r15c",
                   SNOWPLOW_TAG_C="1.12.56", EXPECTED_IMAGE_DIGEST_C="sha256:" + "d" * 64,
                   BENCH_606_GO_C=env["BENCH_606_GO_A"].replace(NA, "snowplow-bench-r15c"), OUT_C=str(tmp / "C"))
    p = _launch(repo, e)
    assert p.returncode == 2 and "run B is a candidate arm" in p.stderr, p.stderr[-800:]
    assert not (fake / "calls").exists()
