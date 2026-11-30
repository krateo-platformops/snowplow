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
import re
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
BASELINE_TAG = "1.12.85"
RUN = "run34"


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
    commit_file(r, "go/snowplow/Dockerfile", "FROM golang:1.27.3-trixie AS builder\nRUN true\n", "the Dockerfile")
    m0 = commit_file(r, "b.txt", "b\n", "base b")
    out = {"dir": str(r), "main": m0}
    for name, (f, text) in {"pr1": ("a.txt", "a1\n"), "pr2": ("b.txt", "b2\n"), "pr3": ("a.txt", "conflicting\n")}.items():
        git(r, "checkout", "-q", "-b", name, m0)
        out[name] = commit_file(r, f, text, name)
    git(r, "checkout", "-q", "--detach", m0)
    return out


def octopus(repo, heads, extra=None, message="combined", base=None):
    """The merge commit of `base` (default: the baseline, main's commit) and `heads` (one commit, parents base + heads); `extra`: a
    file change of its own."""
    r = repo["dir"]
    git(r, "checkout", "-q", "--detach", base or repo["main"])
    git(r, "merge", "-q", "--no-ff", "--no-commit", *heads)
    if extra:
        Path(r, extra).write_text("extra code\n")
        git(r, "add", extra)
    git(r, "commit", "-q", "-m", message)
    return git(r, "rev-parse", "HEAD")


class FakeGithub:
    """gh api, from the scratch repository: PRs, comments, commits, tags and compare, each a plain dict a test edits."""

    def __init__(self, repo, prs):
        self.repo = repo
        self.tags = {BASELINE_TAG: repo["main"]}
        self.pulls = {n: {"state": "open", "head": {"sha": sha, "repo": {"full_name": candidate.REPO, "fork": False}},
                          "base": {"ref": "main"}} for n, sha in prs.items()}
        self.comments = {n: [self.review(n, sha)] for n, sha in prs.items()}

    @staticmethod
    def review(n, sha, body=None, assoc="MEMBER"):
        return {"body": body or f"PASS at {sha}\nlooks right", "author_association": assoc,
                "user": {"login": "reviewer"}, "html_url": f"https://example.invalid/{n}#{sha[:8]}"}

    def _rev(self, name):
        return git(self.repo["dir"], "rev-parse", name)

    def __call__(self, path, paginate=False):
        p = path.removeprefix(f"repos/{candidate.REPO}/")
        d = self.repo["dir"]
        if p.startswith("pulls/"):
            return self.pulls.get(int(p.split("/")[1]))
        if p.startswith("issues/"):
            return self.comments.get(int(p.split("/")[1]))
        if p.startswith("git/ref/tags/"):
            sha = self.tags.get(p.removeprefix("git/ref/tags/"))
            return {"object": {"type": "commit", "sha": sha}} if sha else None
        if p.startswith("commits/"):
            sha = p.split("/")[1]
            parents = git(d, "rev-list", "--parents", "-n", "1", sha).split()[1:]
            return {"parents": [{"sha": x} for x in parents], "commit": {"tree": {"sha": git(d, "rev-parse", f"{sha}^{{tree}}")}}}
        if p.startswith("compare/"):
            a, b = (self._rev(x) for x in p.removeprefix("compare/").split("..."))
            anc = lambda x, y: subprocess.run(["git", "-C", d, "merge-base", "--is-ancestor", x, y]).returncode == 0  # noqa: E731
            status = "identical" if a == b else "ahead" if anc(a, b) else "behind" if anc(b, a) else "diverged"
            return {"status": status, "merge_base_commit": {"sha": git(d, "merge-base", a, b)}}
        return None


def run_verify(repo, gh, prs, commit):
    return candidate.verify(prs, commit, repo["dir"], run=RUN, baseline_tag=BASELINE_TAG, api=gh)


def merged(repo, *names):
    """The candidate for these PRs: the merge of the baseline and their heads."""
    return octopus(repo, [repo[n] for n in names])


def failed(res):
    return [x["line"] for x in res["checks"] if not x["ok"]]


# ─── the dry pass: a valid candidate ────────────────────────────────────────


def test_a_single_pr_candidate_is_the_merge_of_the_baseline_and_its_head(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    c1 = merged(repo, "pr1")
    res = run_verify(repo, gh, [1648], c1)
    assert res["ok"], failed(res)
    c = res["candidate"]
    assert c["kind"] == "candidate_arm/1" and c["run"] == RUN and "digest" not in c and "package" not in c
    assert c["tag"] == c["commit"] == c1 and c["prs"] == [1648] and c["tree"] == git(repo["dir"], "rev-parse", f"{c1}^{{tree}}")
    assert c["baseline"] == {"tag": BASELINE_TAG, "commit": repo["main"]} and c["merge_parents"] == [repo["main"], repo["pr1"]]
    assert c["pull_requests"][0]["pass"]["form"] == "PASS at" and c["pull_requests"][0]["base"] == "main"


def test_a_bare_pr_head_is_never_the_candidate(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = run_verify(repo, gh, [1648], repo["pr1"])
    assert not res["ok"] and any("the candidate is ALWAYS the merge" in x for x in failed(res))


def test_a_combined_candidate_is_the_baseline_plus_exactly_the_pass_heads_with_no_code_of_its_own(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    combined = merged(repo, "pr1", "pr2")
    res = run_verify(repo, gh, NUMBERS, combined)
    assert res["ok"], failed(res)
    assert res["candidate"]["merge_parents"] == [repo["main"], repo["pr1"], repo["pr2"]]
    assert any("has no code of its own" in x["line"] for x in res["checks"])


def test_a_code_pass_line_is_accepted_and_each_prs_form_is_recorded(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"], 1654: repo["pr2"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], body=f"code review\ncode: PASS at {repo['pr1']}\n")]
    res = run_verify(repo, gh, NUMBERS, merged(repo, "pr1", "pr2"))
    assert res["ok"], failed(res)
    assert [p["pass"]["form"] for p in res["candidate"]["pull_requests"]] == ["code: PASS", "PASS at"]


def test_the_latest_verdict_at_a_sha_decides_in_both_orders(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    c1 = merged(repo, "pr1")
    sha = repo["pr1"]
    gh.comments[1648] = [gh.review(1648, sha, body=f"PASS at {sha}"), gh.review(1648, sha, body=f"BLOCKED at {sha}\nnot yet")]
    res = run_verify(repo, gh, [1648], c1)
    assert not res["ok"] and any("WITHDRAWN" in x for x in failed(res))
    gh.comments[1648] = [gh.review(1648, sha, body=f"BLOCKED at {sha}"), gh.review(1648, sha, body=f"PASS at {sha}\nfixed")]
    assert run_verify(repo, gh, [1648], c1)["ok"]
    # a later BLOCKED that carries a `code: PASS` line is still a code pass
    gh.comments[1648] = [gh.review(1648, sha, body=f"PASS at {sha}"),
                         gh.review(1648, sha, body=f"BLOCKED at {sha}\ncode: PASS at {sha}\nthe doc is wrong")]
    res = run_verify(repo, gh, [1648], c1)
    assert res["ok"] and res["candidate"]["pull_requests"][0]["pass"]["form"] == "code: PASS"
    # a later comment with no verdict at this sha changes nothing; a verdict at ANOTHER sha neither
    gh.comments[1648] = [gh.review(1648, sha, body=f"PASS at {sha}"), gh.review(1648, sha, body="thanks"),
                         gh.review(1648, sha, body=f"BLOCKED at {repo['pr2']}")]
    assert run_verify(repo, gh, [1648], c1)["ok"]


def test_a_blocked_by_a_stranger_does_not_withdraw_a_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    sha = repo["pr1"]
    gh.comments[1648] = [gh.review(1648, sha, body=f"PASS at {sha}"), gh.review(1648, sha, body=f"BLOCKED at {sha}", assoc="NONE")]
    assert run_verify(repo, gh, [1648], merged(repo, "pr1"))["ok"]


# ─── one refusal each ───────────────────────────────────────────────────────


def test_refuses_a_stacked_pr_whose_base_is_not_main(repo):
    for prs, names in (({1648: repo["pr1"]}, ("pr1",)), ({1648: repo["pr1"], 1654: repo["pr2"]}, ("pr1", "pr2"))):
        gh = FakeGithub(repo, prs)
        gh.pulls[1648]["base"]["ref"] = "feature/another-pr"
        res = run_verify(repo, gh, list(prs), merged(repo, *names))
        assert not res["ok"] and any("#1648 base is 'feature/another-pr'" in x and "NOT main" in x for x in failed(res))


def test_refuses_a_pr_head_that_carries_main_commits_the_baseline_lacks(repo):
    d = repo["dir"]
    git(d, "checkout", "-q", "main")
    m1 = commit_file(d, "c.txt", "newer main\n", "main moved after the baseline")
    git(d, "checkout", "-q", "-b", "pr4", m1)
    pr4 = commit_file(d, "a.txt", "a4\n", "pr4 on the newer main")
    gh = FakeGithub(repo, {1648: pr4})
    res = run_verify(repo, gh, [1648], octopus({**repo, "pr4": pr4}, [pr4]))
    assert not res["ok"] and any("NEWER than the baseline" in x for x in failed(res))


def test_the_merges_first_parent_must_equal_the_baseline_not_merely_be_on_main(repo):
    d = repo["dir"]
    git(d, "checkout", "-q", "main")
    m1 = commit_file(d, "c.txt", "newer main\n", "main moved after the baseline")
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    off = octopus(repo, [repo["pr1"]], base=m1)          # a clean merge, onto a main commit that is not the baseline
    res = run_verify(repo, gh, [1648], off)
    assert not res["ok"] and any("EQUAL to it" in x for x in failed(res))


def test_refuses_a_fork_pr(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.pulls[1648]["head"]["repo"] = {"full_name": "someone/snowplow", "fork": True}
    res = run_verify(repo, gh, [1648], merged(repo, "pr1"))
    assert not res["ok"] and any("NOT a branch of" in x for x in failed(res))


def test_refuses_a_pr_that_is_not_open(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.pulls[1648]["state"] = "closed"
    assert any("must be open" in x for x in failed(run_verify(repo, gh, [1648], merged(repo, "pr1"))))


def test_refuses_a_baseline_tag_that_does_not_peel(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    res = candidate.verify([1648], merged(repo, "pr1"), repo["dir"], run=RUN, baseline_tag="9.9.9", api=gh)
    assert not res["ok"] and any("could not be peeled" in x for x in failed(res))


def test_refuses_a_head_that_moved_after_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    git(repo["dir"], "checkout", "-q", "pr1")
    moved = commit_file(repo["dir"], "a.txt", "a1\nmore\n", "after the review")
    gh.pulls[1648]["head"]["sha"] = moved
    res = run_verify(repo, gh, [1648], octopus({**repo, "pr1": moved}, [moved]))
    assert not res["ok"] and any("MOVED after a verdict" in x for x in failed(res))


def test_refuses_a_missing_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], body="looks fine to me, no verdict")]
    res = run_verify(repo, gh, [1648], merged(repo, "pr1"))
    assert not res["ok"] and any("NO reviewer verdict" in x for x in failed(res))


def test_a_pass_by_a_stranger_is_no_pass(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    gh.comments[1648] = [gh.review(1648, repo["pr1"], assoc="NONE")]
    assert any("NO reviewer verdict" in x for x in failed(run_verify(repo, gh, [1648], merged(repo, "pr1"))))


def test_a_pass_must_be_a_full_sha_at_the_start_of_the_comment(repo):
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    for body in (f"PASS at {repo['pr1'][:12]}", f"I think PASS at {repo['pr1']}", f"FAIL at {repo['pr1']}"):
        gh.comments[1648] = [gh.review(1648, repo["pr1"], body=body)]
        assert not run_verify(repo, gh, [1648], merged(repo, "pr1"))["ok"], body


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
    # one PASS head alone cannot stand for two PRs (nor for one)
    assert any("the candidate is ALWAYS the merge" in x for x in failed(run_verify(repo, gh, NUMBERS, repo["pr1"])))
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
    assert not res["ok"] and any("merge parents" in x for x in failed(res))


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
    c1 = merged(repo, "pr1")
    assert not run_verify(repo, gh, [1648], c1)["ok"]
    gh = FakeGithub(repo, {1648: repo["pr1"]})
    del gh.comments[1648]
    assert not run_verify(repo, gh, [1648], c1)["ok"]
    assert not run_verify(repo, gh, [1648], "abc")["ok"]
    assert not candidate.verify([], c1, repo["dir"], run=RUN, baseline_tag=BASELINE_TAG, api=gh)["ok"]


# ─── the declaration, offline ───────────────────────────────────────────────

SHA = "a1" * 20


def record(**o):
    r = {"kind": "candidate_arm/1", "run": RUN, "commit": SHA, "tag": SHA, "prs": [1648, 1654], "tree": "t" * 40,
         "baseline": {"tag": BASELINE_TAG, "commit": "b1" * 20},
         "pull_requests": [{"number": 1648, "head": "c1" * 20, "base": "main", "pass": {"form": "PASS at"}},
                           {"number": 1654, "head": "c2" * 20, "base": "main", "pass": {"form": "code: PASS"}}]}
    r.update(o)
    return r


REC = candidate.compact(record())


def decl(**o):
    v = dict(label="N2", tag=SHA, digest="", registry="", repository="", prs="1648 1654", commit=SHA, record=REC)
    v.update(o)
    return candidate.check_declaration(**v)


BUILT = dict(digest=DIG, registry=HOST, repository=REPO)


def test_a_release_arm_declares_nothing_and_a_whole_declaration_is_named():
    assert decl(prs="", commit="", record="") is None
    d = decl()
    assert d["prs"] == [1648, 1654] and not d["built"] and "#1648, #1654 at a1a1a1a1a1a1" in candidate.name(d)
    b = decl(**BUILT)
    assert b["built"] and f"from {HOST}/{REPO}" in candidate.name(b) and b["record"]["run"] == RUN


@pytest.mark.parametrize("over,words", [
    ({"prs": ""}, "CANDIDATE_PRS not set"),
    ({"commit": ""}, "CANDIDATE_COMMIT not set"),
    ({"tag": "1.12.77"}, "is not the candidate commit"),
    ({"tag": "latest", "commit": "latest"}, "not a full 40-hex"),
    ({"prs": "1648 x"}, "not a PR number"),
    ({"prs": "1648 1648"}, "names a PR twice"),
    ({"record": ""}, "is not verify's record"),
    ({"record": "{not json"}, "is not verify's record"),
    ({"record": candidate.compact(record(kind="other/1"))}, "is not verify's record"),
    ({"record": candidate.compact(record(commit="b2" * 20))}, "one path from verify to build"),
    ({"record": candidate.compact(record(prs=[1648]))}, "one path from verify to build"),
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
    """`run` for candidate.build: git is real (against the scratch repository), sudo podman and sudo iptables are recorded and
    podman push writes the digest file; `sudo -n podman login` receives the token on stdin and must never see it in argv."""

    def __init__(self, repo, digest=DIG, fail=None, head=None, control_rc=0, metadata_rc=7, ipv6_rc=7):
        self.repo, self.digest, self.fail, self.head, self.calls, self.stdin = repo, digest, fail, head, [], []
        self.control_rc, self.metadata_rc, self.ipv6_rc = control_rc, metadata_rc, ipv6_rc   # the probe container's curl exits

    def __call__(self, argv, **kw):
        self.calls.append(argv)
        if argv[:3] in (["sudo", "-n", "iptables"], ["sudo", "-n", "ip6tables"]):
            if self.fail == argv[2] and "-I" in argv:
                return subprocess.CompletedProcess(argv, 1, "", "iptables: no permission")
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:3] == ["sudo", "-n", "podman"]:
            verb = argv[3]
            if verb == "run":     # the probe container: curl to the control URL, or to the metadata server
                line = " ".join(argv)
                rc = (self.metadata_rc if "169.254.169.254" in line else self.ipv6_rc if "fd20:ce::254" in line
                      else self.control_rc)
                return subprocess.CompletedProcess(argv, rc, "", "curl: (7) Failed to connect" if rc else "")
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


def run_build(repo, tmp_path, commit=None, shim=None, read_back=None, rec=None):
    commit = commit or repo["pr1"]
    shim = shim or Shim(repo)
    work = Path(tempfile.mkdtemp(dir=tmp_path))
    rb = read_back or (lambda tag, package, host, bearer: (shim.digest, commit, ""))
    rec = rec if rec is not None else {"kind": "candidate_arm/1", "run": RUN, "commit": commit}

    def token(run):
        shim.calls.append(["<token read>"])
        return "TOKEN-sentinel"
    out = candidate.build(rec, REGISTRY, str(work), repo_url=repo["dir"], run=shim, token=token, read_back=rb)
    return out, shim, work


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
    assert set(rec) >= {"revision_label", "built_at"} and rec["run"] == RUN


def test_the_build_runs_with_the_metadata_server_unreachable_and_reads_its_credential_after_it(repo, tmp_path):
    rec, shim, _work = run_build(repo, tmp_path)
    seq = [" ".join(x) if x[:1] != ["<token read>"] else "token" for x in shim.calls if x[:1] in (["sudo"], ["<token read>"])]
    block = "sudo -n iptables -I FORWARD -d 169.254.169.254"
    unblock = "sudo -n iptables -D FORWARD -d 169.254.169.254"
    i_block = next(i for i, x in enumerate(seq) if x.startswith(block))
    i_build = next(i for i, x in enumerate(seq) if x.startswith("sudo -n podman build"))
    i_token = seq.index("token")
    i_unblock = next(i for i, x in enumerate(seq) if x.startswith(unblock))
    assert i_block < i_build < i_token < i_unblock                      # blocked before the build, token after it
    assert ["sudo", "-n", "iptables", "-I", "FORWARD", "-d", "169.254.169.254", "-j", "REJECT"] in shim.calls
    build = next(x for x in shim.calls if x[3:4] == ["build"])
    assert ["--add-host", "metadata.google.internal:192.0.2.1"] == build[build.index("--add-host"):build.index("--add-host") + 2]
    assert "metadata:192.0.2.1" in build
    assert rec["metadata_server_blocked_during_build"] is True
    # the flag is the probe's result: its network, image, the control and the metadata exit codes
    assert rec["block_probe"] == {"network": "snowplow-bench-build-run34", "image": "golang:1.27.3-trixie",
                                  "control_url": "https://proxy.golang.org/", "control_rc": 0, "metadata_ip": "169.254.169.254",
                                  "metadata_rc": 7, "metadata_ipv6": "fd20:ce::254", "metadata_ipv6_rc": 7,
                                  "blocked_exit_codes": [7, 28], "metadata_blocked": True}
    assert ["sudo", "-n", "ip6tables", "-I", "FORWARD", "-d", "fd20:ce::254", "-j", "REJECT"] in shim.calls
    assert ["sudo", "-n", "ip6tables", "-D", "FORWARD", "-d", "fd20:ce::254", "-j", "REJECT"] in shim.calls
    # the probe ran on the SAME named network the build uses, after the block and before the build
    net = "snowplow-bench-build-run34"
    assert ["sudo", "-n", "podman", "network", "create", net] in shim.calls
    assert build[build.index("--network") + 1] == net
    runs = [i for i, x in enumerate(shim.calls) if x[3:4] == ["run"]]
    i_rule = shim.calls.index(["sudo", "-n", "iptables", "-I", "FORWARD", "-d", "169.254.169.254", "-j", "REJECT"])
    i_build_call = next(i for i, x in enumerate(shim.calls) if x[3:4] == ["build"])
    i_rule6 = shim.calls.index(["sudo", "-n", "ip6tables", "-I", "FORWARD", "-d", "fd20:ce::254", "-j", "REJECT"])
    assert len(runs) == 3 and max(i_rule, i_rule6) < min(runs) and max(runs) < i_build_call
    assert all(shim.calls[i][shim.calls[i].index("--network") + 1] == net for i in runs)
    assert any("https://proxy.golang.org/" in shim.calls[i] for i in runs) and any("http://169.254.169.254/" in shim.calls[i] for i in runs)
    assert any("http://[fd20:ce::254]/" in shim.calls[i] and "--ipv6" in shim.calls[i] and "--globoff" in shim.calls[i] for i in runs)
    # the control has 10 s, the metadata probes 3 s
    limit = lambda i: shim.calls[i][shim.calls[i].index("--max-time") + 1]  # noqa: E731
    assert [limit(i) for i in runs if "proxy.golang.org" in " ".join(shim.calls[i])] == ["10"]
    assert [limit(i) for i in runs if "proxy.golang.org" not in " ".join(shim.calls[i])] == ["3", "3"]
    assert ["sudo", "-n", "podman", "network", "rm", "--force", net] in shim.calls


def _refused_before_the_build(repo, tmp_path, words, **kw):
    shim = Shim(repo, **kw)
    with pytest.raises(candidate.Refused, match=words):
        run_build(repo, tmp_path, shim=shim)
    assert not [x for x in shim.calls if x[3:4] == ["build"]] and not [x for x in shim.calls if "<token read>" in x]
    assert [x for x in shim.calls if x[3:5] == ["network", "rm"]]       # the network is cleaned up
    assert ["sudo", "-n", "iptables", "-D", "FORWARD", "-d", "169.254.169.254", "-j", "REJECT"] in shim.calls
    assert ["sudo", "-n", "ip6tables", "-D", "FORWARD", "-d", "fd20:ce::254", "-j", "REJECT"] in shim.calls


def test_the_build_refuses_when_the_probe_reaches_the_ipv6_metadata_server(repo, tmp_path):
    _refused_before_the_build(repo, tmp_path, r"REACHES the metadata server \(fd20:ce::254\)", ipv6_rc=0)


def test_the_ipv6_probe_accepts_exit_7_no_route_or_refused_and_28_timeout_and_nothing_else(repo, tmp_path):
    for rc in (7, 28):
        rec, _shim, _w = run_build(repo, tmp_path, shim=Shim(repo, ipv6_rc=rc))
        assert rec["block_probe"]["metadata_ipv6_rc"] == rc and rec["block_probe"]["blocked_exit_codes"] == [7, 28]
    _refused_before_the_build(repo, tmp_path, r"metadata probe \(fd20:ce::254\) could not run \(exit 6; blocked is curl exit 7 or 28\)",
                              ipv6_rc=6)


def test_no_build_starts_when_the_ipv6_block_cannot_be_put_in_place(repo, tmp_path):
    shim = Shim(repo, fail="ip6tables")
    with pytest.raises(candidate.Refused, match="metadata-server block"):
        run_build(repo, tmp_path, shim=shim)
    assert not [x for x in shim.calls if x[3:4] == ["build"]]
    assert ["sudo", "-n", "iptables", "-D", "FORWARD", "-d", "169.254.169.254", "-j", "REJECT"] in shim.calls   # the v4 rule goes too


@pytest.mark.parametrize("line,image", [
    ("FROM golang:1.27.3-trixie AS builder", "golang:1.27.3-trixie"),
    ("FROM --platform=linux/amd64 golang:1.27.3-trixie AS builder", "golang:1.27.3-trixie"),
    ("from --platform=$BUILDPLATFORM --other=x registry.example/go:1 as b", "registry.example/go:1"),
    ("  FROM golang@sha256:" + "ab" * 32, "golang@sha256:" + "ab" * 32),
])
def test_the_dockerfile_from_line_is_read_past_its_flags(line, image):
    assert candidate._FROM.search("# comment\n" + line + "\nRUN true\n").group(1) == image


def test_the_probe_uses_the_image_after_a_platform_flag(repo, tmp_path):
    d = repo["dir"]
    git(d, "checkout", "-q", "--detach", repo["pr1"])
    Path(d, "go/snowplow/Dockerfile").write_text("FROM --platform=linux/amd64 golang:1.27.3-trixie AS builder\nRUN true\n")
    git(d, "commit", "-aq", "-m", "platform flag")
    flagged = git(d, "rev-parse", "HEAD")
    rec, shim, _w = run_build(repo, tmp_path, commit=flagged)
    assert rec["block_probe"]["image"] == "golang:1.27.3-trixie"


def test_the_build_refuses_when_the_probe_reaches_the_metadata_server(repo, tmp_path):
    _refused_before_the_build(repo, tmp_path, "REACHES the metadata server", metadata_rc=0)


def test_the_build_refuses_when_the_positive_control_fails(repo, tmp_path):
    # no network at all would block the metadata server too: it must not read as "blocked"
    _refused_before_the_build(repo, tmp_path, "network control failed.*could not reach https://proxy.golang.org/", control_rc=6,
                              metadata_rc=7)


def test_the_build_refuses_when_the_probe_cannot_run(repo, tmp_path):
    _refused_before_the_build(repo, tmp_path, "network control failed: the probe container could not run", control_rc=125,
                              metadata_rc=125)
    _refused_before_the_build(repo, tmp_path, r"metadata probe \(169.254.169.254\) could not run .exit 126; blocked is curl exit 7 or 28.",
                              control_rc=0, metadata_rc=126)


def test_the_block_is_unproven_by_an_exit_that_is_neither_refused_nor_timed_out(repo, tmp_path):
    _refused_before_the_build(repo, tmp_path, "block is unproven", metadata_rc=6)


def test_the_probe_refuses_a_ten_second_control_that_is_cut_short_by_nothing_but_curl(repo, tmp_path):
    # a slow proxy that still answers within 10 s passes (curl exit 0); one that times out (28) is a failed control
    _refused_before_the_build(repo, tmp_path, "network control failed.*curl exit 28", control_rc=28)


def test_no_build_starts_when_the_metadata_block_cannot_be_put_in_place(repo, tmp_path):
    shim = Shim(repo, fail="iptables")
    with pytest.raises(candidate.Refused, match="metadata-server block"):
        run_build(repo, tmp_path, shim=shim)
    assert not [x for x in shim.calls if x[3:4] == ["build"]] and not [x for x in shim.calls if "<token read>" in x]


def test_the_block_is_removed_even_when_the_build_fails(repo, tmp_path):
    shim = Shim(repo, fail="build")
    with pytest.raises(candidate.Refused, match="podman build failed"):
        run_build(repo, tmp_path, shim=shim)
    assert ["sudo", "-n", "iptables", "-D", "FORWARD", "-d", "169.254.169.254", "-j", "REJECT"] in shim.calls


def test_the_build_takes_only_verifys_record_for_this_run(repo, tmp_path):
    with pytest.raises(candidate.Refused, match="takes verify's record"):
        run_build(repo, tmp_path, rec={"commit": repo["pr1"]})
    with pytest.raises(candidate.Refused, match="is for run 'run99'"):
        run_build(repo, tmp_path, rec={"kind": "candidate_arm/1", "run": "run99", "commit": repo["pr1"]})
    with pytest.raises(candidate.Refused, match="not a full 40-hex"):
        run_build(repo, tmp_path, rec={"kind": "candidate_arm/1", "run": RUN, "commit": "abc"})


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
        candidate.build({"kind": "candidate_arm/1", "run": RUN, "commit": repo["pr1"]}, "ghcr.io/krateo-platformops",
                        str(tmp_path), repo_url=repo["dir"])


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
    env.update(CANDIDATE_PRS_N2="1648", CANDIDATE_COMMIT_N2=SHA,
               CANDIDATE_RECORD_N2=candidate.compact(record(prs=[1648])))
    return env


def test_the_laptop_check_takes_a_candidate_arm_with_no_digest_and_refuses_what_the_build_gives():
    env = _cand_env_file()
    assert vm606.check_env(env) == ["N1", "N2"]
    for k, v, words in (("EXPECTED_IMAGE_DIGEST_N2", DIG, "never typed"),
                        ("SNOWPLOW_IMAGE_REGISTRY_N2", HOST, "built into the run's own registry"),
                        ("SNOWPLOW_IMAGE_REPOSITORY_N2", REPO, "built into the run's own registry"),
                        ("CANDIDATE_REGISTRY", REGISTRY, "given by `launch`"),
                        ("SNOWPLOW_TAG_N2", "1.12.78", "not the candidate commit"),
                        ("CANDIDATE_RECORD_N2", "", "is not verify's record")):
        with pytest.raises(vm606.Refused, match=words):
            vm606.check_env({**env, k: v})
    # a release arm still needs its digest
    with pytest.raises(vm606.Refused, match="EXPECTED_IMAGE_DIGEST_N1"):
        vm606.check_env({k: v for k, v in env.items() if k != "EXPECTED_IMAGE_DIGEST_N1"})


# ─── run606.sh and the launchers ────────────────────────────────────────────


def _cand_env(**o):
    e = dict(SNOWPLOW_TAG=SHA, EXPECTED_IMAGE_DIGEST=DIG, SNOWPLOW_IMAGE_REGISTRY=HOST, SNOWPLOW_IMAGE_REPOSITORY=REPO,
             CANDIDATE_PRS="1648 1654", CANDIDATE_COMMIT=SHA, CANDIDATE_RECORD=REC, BENCH_606_DRY_RUN="1",
             FAKE_FRONTEND_PIN="1.8.40")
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
                        ({"CANDIDATE_RECORD": ""}, "is not verify's record"),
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
    e.update(SNOWPLOW_TAG_B=SHA, CANDIDATE_PRS_B="1648 1654", CANDIDATE_COMMIT_B=SHA, CANDIDATE_REGISTRY=REGISTRY,
             CANDIDATE_RECORD_B=REC)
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
                          "--record", REC, "--annotate", str(pj)], capture_output=True, text=True, cwd=BENCH)
    assert out.returncode == 0, out.stderr
    rec = json.loads(pj.read_text())
    assert rec["runs"]["B"]["candidate"] == {
        "prs": [1648, 1654], "commit": SHA, "baseline": {"tag": BASELINE_TAG, "commit": "b1" * 20},
        "passes": [{"number": 1648, "head": "c1" * 20, "form": "PASS at"}, {"number": 1654, "head": "c2" * 20, "form": "code: PASS"}],
        "registry": HOST, "repository": REPO}
    assert "candidate" not in rec["runs"]["A"]
    r = subprocess.run([sys.executable, "-m", "bench.custlat", "pair", "--a", str(tmp_path / "a.json"), "--b",
                        str(tmp_path / "b.json"), "--a-label", "A", "--b-label", "B", "--record", str(pj),
                        "--expect-a", DIG_A, "--expect-b", DIG_B], capture_output=True, text=True, cwd=BENCH)
    v = json.loads(r.stdout)
    arms = v["candidate_arms"]
    assert arms["arms"]["B"]["candidate"]["commit"] == SHA and arms["arms"]["B"]["role"] == "candidate"
    assert "INFO arm A (baseline) is a release arm" in arms["lines"][0]
    assert f"INFO arm B (candidate) is a CANDIDATE ARM: PRs #1648, #1654, commit {SHA}" in arms["lines"][1]
    assert f"{HOST}/{REPO}" in arms["lines"][1] and f"baseline {BASELINE_TAG} " in arms["lines"][1]
    assert any("PR #1648" in x and "passed with PASS at" in x for x in arms["lines"])
    assert any("PR #1654" in x and "passed with code: PASS" in x for x in arms["lines"])
    # an unreadable record says UNKNOWN, never "release arm"
    bad = candidate.pair_report(str(tmp_path / "nope.json"), ("A", "B"))
    assert "UNKNOWN" in bad["lines"][0]


def test_pair_refuses_each_inconsistent_candidate_before_any_run(pairbed, va):  # noqa: F811
    repo, fake, env, tmp = pairbed
    for over, words in (({"CANDIDATE_PRS_B": None}, "CANDIDATE_PRS not set"),
                        ({"SNOWPLOW_TAG_B": "1.12.77"}, "not the candidate commit"),
                        ({"EXPECTED_IMAGE_DIGEST_B": DIG_B}, "never typed"),
                        ({"CANDIDATE_REGISTRY": None}, "CANDIDATE_REGISTRY is not set"),
                        ({"CANDIDATE_RECORD_B": None}, "CANDIDATE_PRS/CANDIDATE_COMMIT|is not verify's record"),
                        ({"CANDIDATE_RECORD": REC}, "is per run"),
                        ({"CANDIDATE_PRS": "1648"}, "is per run"),
                        ({"SNOWPLOW_IMAGE_REGISTRY": HOST}, "is per run")):
        p = _launch(repo, _cand_pair(env, **over), BENCH_606_DRY_RUN="1")
        assert p.returncode == 2 and re.search(words, p.stderr), (over, p.stderr[-500:])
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
    rec = candidate.compact(record(commit=other, prs=[1648, 1654]))
    e = _cand_pair({**env, "SNOWPLOW_TAG_A": other, "CANDIDATE_PRS_A": "1648 1654", "CANDIDATE_COMMIT_A": other,
                    "CANDIDATE_RECORD_A": rec, "EXPECTED_IMAGE_DIGEST_A": ""}, SNOWPLOW_TAG_B=other,
                   CANDIDATE_COMMIT_B=other, CANDIDATE_RECORD_B=rec)
    p = _launch(repo, e, BENCH_606_DRY_RUN="1")
    assert p.returncode == 2 and "nothing to compare" in p.stderr, p.stderr[-800:]


# ─── the reviewers' verdicts are markdown ───────────────────────────────────

FIXTURES = Path(__file__).parent / "fixtures"


def _real(name):
    d = json.loads((FIXTURES / name).read_text())
    return d["body"], d["author_association"]


def test_the_two_old_free_form_reviewer_comments_are_not_canonical_and_refuse():
    for name, sha in (("verdict_1654_7266528263.json", "225de821bce3e637ff372a84a38c9db8cbc26398"),
                      ("verdict_1648_7266599804.json", "b856a3c00e071bc835eff16a9edac9d5cafc364d")):
        body, assoc = _real(name)
        c = {"body": body, "author_association": assoc}
        # never a pass: the 1654 comment's first line has trailing words (no verdict); the 1648 comment's first line is a valid
        # BLOCKED, and its `**code: PASS.**` line has no SHA of its own, so there is no code pass
        assert [v for v, _, _ in candidate.reviewer_verdicts([c], sha)] in ([], ["withdrawn"])
        assert "pass" not in [v for v, _, _ in candidate.reviewer_verdicts([c], sha)]
        assert candidate.verdict_shas([c]) in (set(), {sha}) and (name.startswith("verdict_1654") == (not candidate.verdict_shas([c])))


def test_the_canonical_fixtures_are_read():
    body, assoc = _real("canonical_pass_1654.json")
    sha = "225de821bce3e637ff372a84a38c9db8cbc26398"
    c = {"body": body, "author_association": assoc}
    assert [(v, f) for v, f, _ in candidate.reviewer_verdicts([c], sha)] == [("pass", "PASS at")]
    assert candidate.reviewer_verdicts([c], "b856a3c00e071bc835eff16a9edac9d5cafc364d") == []
    body, assoc = _real("canonical_blocked_code_pass_1648.json")
    sha = "b856a3c00e071bc835eff16a9edac9d5cafc364d"
    c = {"body": body, "author_association": assoc}
    assert [(v, f) for v, f, _ in candidate.reviewer_verdicts([c], sha)] == [("pass", "code: PASS")]
    assert candidate.reviewer_verdicts([c], "225de821bce3e637ff372a84a38c9db8cbc26398") == []
    assert candidate.verdict_shas([c]) == {sha}


def test_a_markdown_verdict_passes_through_verify(repo):
    sha = repo["pr1"]
    for body in (f"**PASS at {sha}**\n\n(comment review) body", f"\n\n**PASS at {sha}**", f"PASS at {sha}   \nbody"):
        gh = FakeGithub(repo, {1648: sha})
        gh.comments[1648] = [gh.review(1648, sha, body=body)]
        res = run_verify(repo, gh, [1648], merged(repo, "pr1"))
        assert res["ok"], (body, failed(res))
        assert res["candidate"]["pull_requests"][0]["pass"]["form"] == "PASS at"


def test_a_blocked_comment_with_a_markdown_code_pass_line_is_a_code_pass(repo):
    sha = repo["pr1"]
    for tail in (f"**code: PASS at {sha}**", f"code: PASS at {sha}"):
        gh = FakeGithub(repo, {1648: sha})
        gh.comments[1648] = [gh.review(1648, sha, body=f"**BLOCKED at {sha}**\n\ntext\n{tail}\nmore")]
        res = run_verify(repo, gh, [1648], merged(repo, "pr1"))
        assert res["ok"], (tail, failed(res))
        assert res["candidate"]["pull_requests"][0]["pass"]["form"] == "code: PASS"


def test_markdown_does_not_weaken_the_verdict_rules(repo):
    sha, other = repo["pr1"], repo["pr2"]
    refused = (
        f"**PASS at {sha[:12]}**",                                  # a short SHA
        f"**PASS at {other}**",                                     # a PASS for another SHA
        f"**BLOCKED at {sha}**\ncode: PASS at {other}",             # a code pass for another SHA
        f"**BLOCKED at {other}**\n**code: PASS.**",                 # its own first-line SHA is another one
        f"**BLOCKED at {sha[:12]}**\n**code: PASS.**",              # a short first-line SHA gives a code pass no SHA
        f"**BLOCKED at {sha}**\nbut a line says code: PASSED?",     # not a code: PASS line
        f"I think **PASS at {sha}**",                               # not at the start
        f"thanks\n\n> PASS at {sha}\n\nquoted above",               # a quoted PASS later in the comment
        f"**FAIL at {sha}**",
        f"code: PASS\n**PASS at {other}**",                         # a bare code: PASS, first line is not a verdict at this sha
        f"**PASS at {sha}** (comment review)",                     # trailing words after a wrapper
        f"**BLOCKED at {sha}**\n**code: PASS** but tests fail",
        f"**BLOCKED at {sha}**\n**code: PASS.**",                   # no SHA on the code line, no borrowing
        f"**BLOCKED at {sha}**\ncode: PASS",
        f"__PASS at {sha}__", f"`PASS at {sha}`", f"*PASS at {sha}*",   # only ** wraps
        f"**BLOCKED at {sha}**\n`code: PASS at {sha}`",
        f"**BLOCKED at {sha}**\ncode: PASS at {sha}.",
        # the reviewer's reproductions of #1663
        f"> PASS at {sha}",                                         # a quoted verdict
        f"> **PASS at {sha}**",
        f"**BLOCKED at {sha}**\n> code: PASS",                      # a quoted code: PASS
        f"**BLOCKED at {sha}**\n> **code: PASS.**",
        f"**BLOCKED at {sha}**\ncode: PASS not",                    # trailing words on a bare code: PASS line
        f"**BLOCKED at {sha}**\ncode: PASS but tests fail",
        f"**BLOCKED at {sha}**\ncode: PASS is wrong",
        f"**BLOCKED at {sha}**\ncode: pass",                        # case-sensitive
        f"**BLOCKED at {sha}**\nCode: PASS",
        f"pass at {sha}", f"Pass at {sha}",
        f"PASS at {sha} but not really",                            # a bare verdict is the whole line
        f"PASS at {sha[:20]}_{sha[21:]}", f"PASS at {sha[:20]}*{sha[21:]}",   # nothing stripped inside the sha
        f"**PASS at {sha[:20]}**{sha[20:]}",
        f"**PASS at {sha}",                                         # an unbalanced wrapper
        f"**PASS at {sha}*",
        f"- **PASS at {sha}**", f"1. PASS at {sha}",                 # a list marker is not a wrapper
        f" PASS at {sha}",
    )
    for body in refused:
        gh = FakeGithub(repo, {1648: sha})
        gh.comments[1648] = [gh.review(1648, sha, body=body)]
        assert not run_verify(repo, gh, [1648], merged(repo, "pr1"))["ok"], body
    gh = FakeGithub(repo, {1648: sha})
    gh.comments[1648] = [gh.review(1648, sha, body=f"**PASS at {sha}**", assoc="NONE")]       # a non-member's markdown PASS
    assert not run_verify(repo, gh, [1648], merged(repo, "pr1"))["ok"]


def test_the_latest_markdown_verdict_wins(repo):
    sha = repo["pr1"]
    c1 = merged(repo, "pr1")
    gh = FakeGithub(repo, {1648: sha})
    gh.comments[1648] = [gh.review(1648, sha, body=f"**PASS at {sha}**"), gh.review(1648, sha, body=f"**BLOCKED at {sha}**\nno")]
    assert any("WITHDRAWN" in x for x in failed(run_verify(repo, gh, [1648], c1)))
    gh.comments[1648].append(gh.review(1648, sha, body=f"**PASS at {sha}**\nfixed"))
    assert run_verify(repo, gh, [1648], c1)["ok"]


def test_a_later_blocked_withdraws_an_older_pass_and_a_code_pass_survives_it(repo):
    sha = repo["pr1"]
    c1 = merged(repo, "pr1")
    gh = FakeGithub(repo, {1648: sha})
    gh.comments[1648] = [gh.review(1648, sha, body=f"**PASS at {sha}**"),
                         gh.review(1648, sha, body=f"**BLOCKED at {sha}**\n\nthe doc is wrong, code: PASS at {sha} but docs not")]
    assert any("WITHDRAWN" in x for x in failed(run_verify(repo, gh, [1648], c1)))
    gh.comments[1648][1] = gh.review(1648, sha, body=f"**BLOCKED at {sha}**\n\n**code: PASS at {sha}**\nthe doc is wrong")
    res = run_verify(repo, gh, [1648], c1)
    assert res["ok"] and res["candidate"]["pull_requests"][0]["pass"]["form"] == "code: PASS"


def test_ordering_is_comment_creation_order_never_updated_at(repo):
    """Comments are read in the order GitHub lists them (creation); an EDIT of an older comment (a later `updated_at`) does not
    move it after a newer one, so an old PASS edited after a newer BLOCKED is still the older verdict."""
    sha = repo["pr1"]
    old_pass = FakeGithub.review(1648, sha, body=f"**PASS at {sha}**")
    new_blocked = FakeGithub.review(1648, sha, body=f"**BLOCKED at {sha}**\nno")
    old_pass["created_at"], old_pass["updated_at"] = "2026-11-30T10:00:00Z", "2026-11-30T12:00:00Z"
    new_blocked["created_at"] = new_blocked["updated_at"] = "2026-11-30T11:00:00Z"
    vs = candidate.reviewer_verdicts([old_pass, new_blocked], sha)
    assert [v for v, _, _ in vs] == ["pass", "withdrawn"] and vs[-1][0] == "withdrawn"


def test_only_a_newline_splits_a_line_and_only_space_tab_cr_trail_it(repo):
    """GitHub renders only \\n (and \\r\\n) as a line break: U+2028, U+2029, U+0085, VT and FF stay inside the line, so a quoted
    line cannot smuggle a verdict or a code pass; a trailing NBSP (or other Unicode space) is trailing text, not whitespace."""
    sha = repo["pr1"]
    for sep in ("\u2028", "\u2029", "\u0085", "\x0b", "\x0c"):
        for body in (f"> x{sep}code: PASS at {sha}\nBLOCKED at {sha}",              # the reviewer's smuggle (code pass)
                     f"**BLOCKED at {sha}**\n> x{sep}code: PASS at {sha}",
                     f"> x{sep}**PASS at {sha}**",                                   # a quoted line smuggling a first line
                     f"{sep}PASS at {sha}", f"PASS at {sha}{sep}"):
            c = {"body": body, "author_association": "MEMBER"}
            assert not any(v == "pass" for v, _, _ in candidate.reviewer_verdicts([c], sha)), (sep, body)
    for body in (f"PASS at {sha}\u00a0", f"**PASS at {sha}**\u00a0", f"**BLOCKED at {sha}**\ncode: PASS at {sha}\u00a0",
                 f"\u00a0\nPASS at {sha}"):
        c = {"body": body, "author_association": "MEMBER"}
        assert not any(v == "pass" for v, _, _ in candidate.reviewer_verdicts([c], sha)), body
    # CRLF bodies (GitHub stores what the browser posts) are read as ordinary lines
    c = {"body": f"**BLOCKED at {sha}**\r\n\r\n**code: PASS at {sha}**\r\ntext", "author_association": "MEMBER"}
    assert [f for _, f, _ in candidate.reviewer_verdicts([c], sha)] == ["code: PASS"]
    c = {"body": f"\r\nPASS at {sha}  \r\n", "author_association": "MEMBER"}
    assert [f for _, f, _ in candidate.reviewer_verdicts([c], sha)] == ["PASS at"]
