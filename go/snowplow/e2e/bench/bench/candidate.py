"""#1656 part B: the CANDIDATE arm. A paired run may measure a reviewed, UNMERGED PR build, so a scheduling change gets its
paired throughput run before it merges. Images are built and tagged from main only, so the BENCH builds the candidate image
itself, privately, for the run: on the run's own orchestrator VM, into an Artifact Registry repository that lives and dies
with the run (bench/vm606.py makes and deletes it), from the verified commit, with the release Dockerfile and `COMMIT_HASH`.

Per candidate arm label L, the env file holds:
    CANDIDATE_PRS_L="1648 1654"   the PR numbers, in krateo-platformops/snowplow
    CANDIDATE_COMMIT_L=<40 hex>   the candidate commit; SNOWPLOW_TAG_L must be that same commit
and NOT EXPECTED_IMAGE_DIGEST_L, SNOWPLOW_IMAGE_REGISTRY_L or SNOWPLOW_IMAGE_REPOSITORY_L: the build makes the digest and the
run's registry gives the other two; the launcher sets all three after the build, and run606.sh receives the whole set.
An arm with none of the candidate variables is a release arm, unchanged.

THREE steps, never one, and ONE path from the first to the second (build takes only verify's record):
  verify     LIVE, before `up` (the kit's conditions call it in place of the release-tag condition 3 for that arm):
             GitHub through `gh`, the merge through local git. Anything unread is a failure. The baseline arm's release tag
             (--baseline-tag) is peeled to its commit; that commit must be on main.
               C1 each named PR is OPEN, its head is in THIS repo (never a fork), its base is main, and its head carries no
                  main commit beyond the baseline (it leaves main at the baseline or older (it carries no main commit the baseline lacks))
               C2 its live head SHA is passed by the LATEST reviewer verdict comment at that SHA (an OWNER / MEMBER /
                  COLLABORATOR comment, in COMMENT-CREATION order: an edit never moves a comment, `updated_at` is not read).
                  The contract (exact, case-sensitive, full 40-hex SHA; each line is the token and nothing else, optionally
                  wrapped in one balanced `**...**`): line 1 `PASS at <sha>` passes; line 1 `BLOCKED at <sha>` / `FAIL at
                  <sha>` withdraws an earlier pass unless the comment also has a separate line `code: PASS at <sha>` (a code
                  pass, for a PR held open only for the paired run; self-contained, no first-line fallback). Everything else
                  is free prose, never parsed. The form each PR passed with is recorded
               C3 the candidate commit is ALWAYS a merge commit whose parents are the BASELINE commit (first, equal to it, not
                  merely an ancestor of main) and EXACTLY the PASS heads, whose tree equals the clean merge of them: the pair
                  differs by exactly the named PRs, and the candidate has no code of its own. (One rule for one or many PRs:
                  a single PR's bare head could carry main commits the baseline lacks, and proving otherwise needs this same merge.)
             The record (candidate.json, kind candidate_arm/1) carries the run, commit, tree, baseline, PRs, heads and forms.
  build      on the VM, before any cluster, from the record ALONE (CANDIDATE_RECORD_<L>): its run must be the registry's run and
             its commit the arm's. Clone at exactly the commit, `podman build` with the commit's go/snowplow/Dockerfile,
             COMMIT_HASH and an OCI revision label equal to the commit, with the GCE metadata server UNREACHABLE from the build
             (a FORWARD rule on the VM drops 169.254.169.254 for the build's containers only, and the metadata names resolve to
             nothing: Dockerfile steps run as root and must not mint the orchestrator SA's token; the Go module download still
             has the network). The push credential is read AFTER the build, outside it. Push to the run's registry, then read the
             PUSHED image back through the registry API: its digest is the pushed one and its revision label is the commit. That
             digest is the arm's EXPECTED_IMAGE_DIGEST (digest_gate proves the pods run exactly it).
  check-env  OFFLINE, in every launcher, vm606 and run606.sh's dry pass: the declaration (and its record) is whole and consistent.
             It proves no live fact; candidate.json and candidate-build-L.json are their evidence.

    python3 -m bench.candidate verify --run run34 --baseline-tag 1.12.85 --prs "1648 1654" --commit <merge sha> --repo-dir <checkout> --out candidate.json
    python3 -m bench.candidate build --record-json "$CANDIDATE_RECORD_N2" --registry <host>/<project>/<repo> --workdir D --out candidate-build-N2.json
    python3 -m bench.candidate check-env --label N2 --tag T --digest D --registry H --repository R --prs P --commit C --record J
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import time
import urllib.request
from typing import Callable

REPO = "krateo-platformops/snowplow"
REPO_URL = f"https://github.com/{REPO}.git"
#: the image's name inside the run's registry repository: <host>/<project>/<REPO_PREFIX><run>/<IMAGE_NAME>:<commit>
IMAGE_NAME = "snowplow"
#: the run's registry repository is named like every bench resource: snowplow-bench-<run>
REPO_PREFIX = "snowplow-bench-"
DOCKERFILE = "go/snowplow/Dockerfile"
#: podman runs as root through sudo on the VM (OS Login's admin role): a rootless podman needs subuid ranges an OS Login user does
#: not have. The VM is the run's own, disposable, and its identity can push to the run's one registry repository only.
PODMAN = ["sudo", "-n", "podman"]
#: the GCE metadata server, which the build must not reach (Dockerfile steps run as root and could mint the orchestrator SA's
#: token): its address is dropped for the build's containers, and its names resolve to a dead address inside them
METADATA_IP = "169.254.169.254"
#: GCE also serves metadata on this IPv6 address to IPv6-enabled VMs
METADATA_IPV6 = "fd20:ce::254"
METADATA_HOSTS = ("metadata.google.internal", "metadata")
IPTABLES = ["sudo", "-n", "iptables"]
IP6TABLES = ["sudo", "-n", "ip6tables"]
_METADATA_RULE = ["FORWARD", "-d", METADATA_IP, "-j", "REJECT"]
_METADATA_RULE6 = ["FORWARD", "-d", METADATA_IPV6, "-j", "REJECT"]
#: the positive control: an endpoint the build needs anyway (the Go module proxy), which the probe container MUST reach, so that "no
#: network at all" can never read as "metadata blocked"
CONTROL_URL = "https://proxy.golang.org/"
PROBE_TIMEOUT_S = 3            # the metadata probes: a block answers at once, so a short limit
CONTROL_TIMEOUT_S = 10         # the control: a slow proxy must not refuse a build
#: curl's exit codes that count as "blocked", for the IPv4 and the IPv6 metadata probe alike: 7 (could not connect: refused by the
#: REJECT rule, and also "network is unreachable" when the network has no IPv6 route) and 28 (timed out). Nothing else: 125-127 are
#: podman or the shell failing to run the probe at all, and any other exit leaves the block unproven.
_CURL_BLOCKED = (7, 28)
#: the image of the Dockerfile's first stage: `FROM [--flag=value ...] image [AS name]`
_FROM = re.compile(r"^\s*FROM\s+(?:--\S+\s+)*(\S+)", re.M | re.I)
CONTEXT = "go/snowplow"
BUILD_KIND = "candidate_build/1"
#: the registry host and the repository path the build produces (the chart's image.registry and image.repository)
_HOST_RE = re.compile(r"^[a-z0-9-]+-docker\.pkg\.dev$")
_REPOSITORY_RE = re.compile(rf"^[a-z][a-z0-9-]*/{re.escape(REPO_PREFIX)}[a-z0-9-]+/{re.escape(IMAGE_NAME)}$")
MAIN = "main"
KIND = "candidate_arm/1"
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
#: whose PASS counts: the repository's own people, never an arbitrary commenter
REVIEWER_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
#: THE verdict contract (reviewers post exactly this; CANDIDATE_ARM.md states it), exact and case-sensitive:
#:   line 1 (the comment's first non-empty line)  `PASS at <40-hex>` | `BLOCKED at <40-hex>` | `FAIL at <40-hex>`
#:   code-pass line (any line)                    `code: PASS at <40-hex>`   (self-contained: its own full SHA, no fallback)
#: Each line is the token and NOTHING else, optionally wrapped in ONE balanced `**...**` that encloses the whole line. Quote
#: and list markers, leading whitespace, trailing words, other emphasis and any text inside the token make it no verdict at
#: all. Everything else in a comment is free prose and is never parsed.
_VERDICT_AT = re.compile(r"(?P<v>PASS|BLOCKED|FAIL) at (?P<sha>[0-9a-f]{40})")
_CODE_PASS = re.compile(r"code: PASS at (?P<sha>[0-9a-f]{40})")


def _lines(body: str) -> list[str]:
    """The body's lines as GitHub renders them: `\\r\\n` is one break, and ONLY `\\n` splits (str.splitlines also splits on U+2028,
    U+2029, U+0085, VT, FF, which GitHub does not render as breaks, so a quoted line could smuggle a verdict past the parser)."""
    return body.replace("\r\n", "\n").split("\n")


def _line_match(rx, line: str):
    """`rx` against the whole line (trailing whitespace aside), or against what ONE `**...**` pair around the whole line encloses."""
    line = line.rstrip(" \t\r")
    if len(line) > 4 and line.startswith("**") and line.endswith("**"):
        line = line[2:-2]
    return rx.fullmatch(line)


def _first_verdict(body: str):
    """(verdict, sha) of the comment's FIRST non-empty line when it is a verdict line, else None."""
    for line in _lines(body):
        if line.strip(" \t\r"):
            m = _line_match(_VERDICT_AT, line)
            return (m.group("v"), m.group("sha")) if m else None
    return None


def _code_pass_shas(body: str) -> set[str]:
    """SHAs the comment's `code: PASS at <sha>` lines name."""
    return {m.group("sha") for line in _lines(body) if (m := _line_match(_CODE_PASS, line))}


ACCEPT = ", ".join(("application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json",
                    "application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json"))


class Refused(Exception):
    pass


# ─── the declaration (offline) ──────────────────────────────────────────────


def parse_prs(text: str) -> list[int]:
    out = []
    for w in str(text or "").replace(",", " ").split():
        if not w.isdigit() or int(w) <= 0:
            raise Refused(f"PRs: '{w}' is not a PR number")
        out.append(int(w))
    if len(set(out)) != len(out):
        raise Refused(f"PRs: {text!r} names a PR twice")
    return out


def check_declaration(label: str, tag: str, digest: str, registry: str, repository: str, prs: str,
                      commit: str, record: str = "") -> dict | None:
    """The arm's declaration, whole and consistent, or None for a release arm (no candidate variable set). Two forms:
    UNBUILT (the env file's: PRs, commit, tag = commit, and no digest, registry or repository: the build makes them) and
    BUILT (run606.sh's: the registry and repository set too, and the digest the build recorded). Raises Refused naming the arm."""
    registry, repository, prs, commit = (registry or "").strip(), (repository or "").strip(), (prs or "").strip(), (commit or "").strip()
    digest = (digest or "").strip()
    record = (record or "").strip()
    if not (registry or repository or prs or commit or record):
        return None
    w = f"run {label}: candidate arm"
    missing = [n for n, v in (("CANDIDATE_PRS", prs), ("CANDIDATE_COMMIT", commit)) if not v]
    if missing:
        raise Refused(f"{w}: {', '.join(missing)} not set: a candidate declares its PRs and its commit together")
    if not SHA_RE.match(commit):
        raise Refused(f"{w}: CANDIDATE_COMMIT {commit!r} is not a full 40-hex commit")
    if tag != commit:
        raise Refused(f"{w}: SNOWPLOW_TAG {tag!r} is not the candidate commit {commit}: the candidate image is tagged by the "
                      f"full commit SHA only")
    try:
        numbers = parse_prs(prs)
    except Refused as e:
        raise Refused(f"{w}: {e}") from None
    if not numbers:
        raise Refused(f"{w}: CANDIDATE_PRS names no PR")
    rec = None
    try:
        rec = json.loads(record) if record else None
    except ValueError:
        pass
    if not (isinstance(rec, dict) and rec.get("kind") == KIND):
        raise Refused(f"{w}: CANDIDATE_RECORD is not verify's record ({KIND}): a candidate's evidence is the record `bench.candidate "
                      f"verify` wrote, and the build takes nothing else")
    if rec.get("commit") != commit or rec.get("prs") != numbers:
        raise Refused(f"{w}: CANDIDATE_PRS/CANDIDATE_COMMIT ({numbers}, {commit[:12]}) are not the record's "
                      f"({rec.get('prs')}, {str(rec.get('commit'))[:12]}): one path from verify to build")
    built = bool(registry or repository)
    if built:
        if not (registry and repository):
            raise Refused(f"{w}: SNOWPLOW_IMAGE_REGISTRY and SNOWPLOW_IMAGE_REPOSITORY are set together or not at all")
        if not _HOST_RE.match(registry):
            raise Refused(f"{w}: the image registry {registry!r} is not an Artifact Registry host (<location>-docker.pkg.dev)")
        if not _REPOSITORY_RE.match(repository):
            raise Refused(f"{w}: the image repository {repository!r} is not <project>/{REPO_PREFIX}<run>/{IMAGE_NAME}")
        if not DIGEST_RE.match(digest):
            raise Refused(f"{w}: EXPECTED_IMAGE_DIGEST {digest!r} is not the build's sha256:<64 hex>")
    elif digest:
        raise Refused(f"{w}: EXPECTED_IMAGE_DIGEST is set in the env file: a candidate's digest is the build's, never typed")
    return {"label": label, "built": built, "registry": registry, "repository": repository, "tag": tag, "digest": digest,
            "commit": commit, "prs": numbers, "record": rec}


def name(c: dict) -> str:
    """The arm named as a candidate, for every report line."""
    where = f" from {c['registry']}/{c['repository']}" if c.get("built") else ""
    return f"candidate {', '.join('#%d' % n for n in c['prs'])} at {c['commit'][:12]}{where}"


# ─── live reads (all injectable) ────────────────────────────────────────────


def gh_api(path: str, paginate: bool = False):
    """`gh api`: the parsed JSON, a list of every page's items when `paginate`, None when it could not be read."""
    cmd = ["gh", "api", path]
    if paginate:
        cmd = ["gh", "api", "--paginate", path, "--jq", ".[]"]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        return None
    try:
        if paginate:
            return [json.loads(ln) for ln in r.stdout.splitlines() if ln.strip()]
        return json.loads(r.stdout)
    except ValueError:
        return None


def registry(tag: str, package: str, host: str, bearer: Callable[[], str | None],
             urlopen=urllib.request.urlopen) -> tuple[str | None, str | None, str]:
    """(digest, OCI revision label, why-not) of <host>/<package>:<tag>, its linux/amd64 image, read through the registry API
    with the bearer `bearer()` gives (the build reads the run's private registry with the VM identity's access token)."""
    try:
        h = {"Authorization": f"Bearer {bearer()}", "Accept": ACCEPT}

        def get(path):
            return urlopen(urllib.request.Request(f"https://{host}/v2/{package}/{path}", headers=h), timeout=60)
        r = get(f"manifests/{tag}")
    except Exception as e:  # noqa: BLE001
        return None, None, f"the tag does not resolve ({type(e).__name__})"
    try:
        digest = r.headers.get("Docker-Content-Digest")
        m = json.load(r)
        if m.get("manifests"):
            sub = next((x for x in m["manifests"] if (x.get("platform") or {}).get("os") == "linux"
                        and (x.get("platform") or {}).get("architecture") == "amd64"), None)
            if sub is None:
                return digest, None, "the index has no linux/amd64 image"
            m = json.load(get(f"manifests/{sub['digest']}"))
        cfg = (m.get("config") or {}).get("digest")
        if not cfg:
            return digest, None, "the manifest names no config blob"
        c = json.load(get(f"blobs/{cfg}"))
    except Exception as e:  # noqa: BLE001
        return None, None, f"the image could not be read ({type(e).__name__})"
    return digest, ((c.get("config") or {}).get("Labels") or {}).get("org.opencontainers.image.revision"), ""


def _git(repo: str, *args: str, env: dict | None = None) -> subprocess.CompletedProcess:
    e = dict(os.environ, GIT_AUTHOR_NAME="bench", GIT_AUTHOR_EMAIL="bench@invalid", GIT_COMMITTER_NAME="bench",
             GIT_COMMITTER_EMAIL="bench@invalid", GIT_AUTHOR_DATE="2000-01-01T00:00:00Z",
             GIT_COMMITTER_DATE="2000-01-01T00:00:00Z", **(env or {}))
    return subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, env=e)


def clean_merge_tree(repo: str, base: str, heads: list[str]) -> tuple[str | None, str]:
    """The tree of the clean merge of `heads` into `base` (git merge-tree, chained; objects are written into `repo`, a
    scratch checkout): (tree, "") or (None, why). A conflict is no clean merge. Objects missing locally are fetched."""
    for c in [base, *heads]:
        if _git(repo, "cat-file", "-e", f"{c}^{{commit}}").returncode != 0:
            f = _git(repo, "fetch", "--quiet", "origin", c)
            if f.returncode != 0 or _git(repo, "cat-file", "-e", f"{c}^{{commit}}").returncode != 0:
                return None, f"commit {c} is not in the checkout and could not be fetched"
    cur, tree = base, None
    for h in heads:
        r = _git(repo, "merge-tree", "--write-tree", cur, h)
        if r.returncode != 0:
            return None, f"merging {h[:12]} into {cur[:12]} is not clean: {(r.stdout or r.stderr).strip()[:200]}"
        tree = r.stdout.splitlines()[0].strip()
        c = _git(repo, "commit-tree", tree, "-p", cur, "-p", h, "-m", "candidate merge check")
        if c.returncode != 0:
            return None, f"commit-tree failed: {c.stderr.strip()[:200]}"
        cur = c.stdout.strip()
    return tree, ""


# ─── the live verification ──────────────────────────────────────────────────


class Checks:
    def __init__(self) -> None:
        self.lines: list[dict] = []

    def add(self, ok: bool, what: str) -> bool:
        self.lines.append({"ok": bool(ok), "line": what})
        return bool(ok)

    @property
    def ok(self) -> bool:
        return bool(self.lines) and all(x["ok"] for x in self.lines)


def peel_tag(api, tag: str) -> str | None:
    """The commit a release tag peels to (lightweight or annotated), or None when it cannot be read."""
    obj = (api(f"repos/{REPO}/git/ref/tags/{tag}") or {}).get("object") or {}
    if obj.get("type") == "commit":
        return obj.get("sha")
    if obj.get("type") == "tag":
        o2 = (api(f"repos/{REPO}/git/tags/{obj.get('sha')}") or {}).get("object") or {}
        return o2.get("sha") if o2.get("type") == "commit" else None
    return None


def reviewer_verdicts(comments: list[dict], sha: str) -> list[tuple[str, str, dict]]:
    """(verdict, form, comment) of every reviewer comment (OWNER / MEMBER / COLLABORATOR) that gives a verdict AT `sha`, in
    comment order: `PASS at <sha>` / `BLOCKED at <sha>` / `FAIL at <sha>` at the start of the body, and/or a `code: PASS [at] <sha>`
    line. A comment's verdict is a pass when it opens `PASS at` (form "PASS at") or carries a `code: PASS` line (form "code: PASS");
    otherwise it is the withdrawal its opening word says."""
    out = []
    for c in comments:
        if (c.get("author_association") or "") not in REVIEWER_ASSOCIATIONS:
            continue
        body = c.get("body") or ""
        fv = _first_verdict(body)
        head = fv[0] if fv and fv[1] == sha else None
        code = sha in _code_pass_shas(body)
        if head == "PASS":
            out.append(("pass", "PASS at", c))
        elif code:
            out.append(("pass", "code: PASS", c))
        elif head:
            out.append(("withdrawn", head, c))
    return out


def verdict_shas(comments: list[dict]) -> set[str]:
    """Every SHA a reviewer verdict names (any verdict), for the head-moved message."""
    shas = set()
    for c in comments:
        if (c.get("author_association") or "") in REVIEWER_ASSOCIATIONS:
            body = c.get("body") or ""
            fv = _first_verdict(body)
            shas |= ({fv[1]} if fv else set()) | _code_pass_shas(body)
    return shas


def verify(prs: list[int], commit: str, repo_dir: str, *, run: str, baseline_tag: str, api=gh_api,
           tree_of=clean_merge_tree) -> dict:
    """Every live condition of the candidate commit (C1 to C3; the image is the build's). Returns {"ok", "checks", "candidate"};
    `candidate` (candidate_arm/1) only when every check holds. Nothing here raises for a live fact: a failure is a check line."""
    ck = Checks()
    heads: list[str] = []
    prs_rec = []
    if not prs:
        ck.add(False, "no PR named")
    if not SHA_RE.match(commit or ""):
        ck.add(False, f"the candidate commit {commit!r} is not a full 40-hex commit")
        return {"ok": False, "checks": ck.lines}
    baseline = peel_tag(api, baseline_tag)
    if not baseline:
        ck.add(False, f"C0 the baseline tag {baseline_tag!r} could not be peeled to a commit")
        return {"ok": False, "checks": ck.lines}
    on_main = (api(f"repos/{REPO}/compare/{baseline}...{MAIN}") or {}).get("status")
    ck.add(on_main in ("identical", "ahead"), f"C0 the baseline {baseline_tag} peels to {baseline}, on {MAIN} (compare: {on_main})")
    for n in prs:
        pr = api(f"repos/{REPO}/pulls/{n}")
        if not isinstance(pr, dict) or not pr:
            ck.add(False, f"C1 #{n}: the PR could not be read")
            continue
        head = ((pr.get("head") or {}).get("sha") or "")
        hrepo = (pr.get("head") or {}).get("repo") or {}
        base_ref = (pr.get("base") or {}).get("ref")
        same = hrepo.get("full_name") == REPO and hrepo.get("fork") is False
        ck.add(pr.get("state") == "open", f"C1 #{n} is {pr.get('state')!r} (must be open)")
        ck.add(same, f"C1 #{n} head repo {hrepo.get('full_name')!r} fork={hrepo.get('fork')!r}: "
                     f"{'this repository' if same else 'NOT a branch of ' + REPO + ' (a fork is refused)'}")
        ck.add(base_ref == MAIN, f"C1 #{n} base is {base_ref!r}: "
                                 f"{'main' if base_ref == MAIN else 'NOT main (a stacked PR carries another branch’s unreviewed commits)'}")
        cmp_ = api(f"repos/{REPO}/compare/{MAIN}...{head}") or {}
        mb = (cmp_.get("merge_base_commit") or {}).get("sha")
        st = (api(f"repos/{REPO}/compare/{mb}...{baseline}") or {}).get("status") if mb else None
        ck.add(bool(mb) and (mb == baseline or st in ("identical", "ahead")),
               f"C1 #{n} head {head[:12]} leaves {MAIN} at {(mb or '?')[:12]}: "
               f"{'the baseline or older' if mb and (mb == baseline or st in ('identical', 'ahead')) else 'NEWER than the baseline: the head carries main commits the baseline lacks'}")
        comments = api(f"repos/{REPO}/issues/{n}/comments?per_page=100", paginate=True)
        if comments is None:
            ck.add(False, f"C2 #{n}: the comments could not be read")
            continue
        vs = reviewer_verdicts(comments, head)
        who = None
        if vs and vs[-1][0] == "pass":
            _v, form, c = vs[-1]
            ck.add(True, f"C2 #{n} head {head} is passed by the latest reviewer verdict ({form}, "
                         f"{(c.get('user') or {}).get('login')}, {c.get('html_url')})")
            who = {"form": form, "login": (c.get("user") or {}).get("login"), "url": c.get("html_url")}
        elif vs:
            ck.add(False, f"C2 #{n} head {head} is WITHDRAWN: the latest reviewer verdict at it is {vs[-1][1]} "
                          f"({vs[-1][2].get('html_url')}), not a pass")
        else:
            moved = sorted(verdict_shas(comments))
            ck.add(False, f"C2 #{n} head {head or '?'} has NO reviewer verdict"
                          + (f": the head MOVED after a verdict at {', '.join(x[:12] for x in moved)}" if moved else ""))
        heads.append(head)
        prs_rec.append({"number": n, "head": head, "base": base_ref, "pass": who})
    if not ck.ok or len(heads) != len(prs):
        return {"ok": False, "checks": ck.lines}

    parents: list[str] = []
    tree = None
    if commit in heads:
        ck.add(False, f"C3 the candidate commit is a PASS head: the candidate is ALWAYS the merge of the baseline and the PASS "
                      f"heads (one rule, one or many PRs: it is what proves the pair differs by exactly the named PRs)")
    else:
        c = api(f"repos/{REPO}/commits/{commit}")
        parents = [p.get("sha") for p in ((c or {}).get("parents") or [])]
        tree = (((c or {}).get("commit") or {}).get("tree") or {}).get("sha")
        if not c or not tree or not parents:
            ck.add(False, f"C3 the candidate commit {commit} could not be read, or has no parent")
        else:
            rest = parents[1:]
            ck.add(parents[0] == baseline and len(parents) == len(prs) + 1 and len(set(rest)) == len(rest)
                   and set(rest) == set(heads),
                   f"C3 merge parents {[p[:12] for p in parents]}: [the baseline {baseline[:12]} (EQUAL to it), then exactly "
                   f"the PASS heads {[h[:12] for h in heads]}]")
            if ck.ok:
                want, why = tree_of(repo_dir, parents[0], rest)
                ck.add(bool(want) and want == tree,
                       f"C3 the candidate's tree {tree[:12]} equals the clean merge of the baseline and the PASS heads "
                       f"({(want or '?')[:12]}{'; ' + why if why else ''}): a combined candidate has no code of its own")
    out: dict = {"ok": ck.ok, "checks": ck.lines}
    if ck.ok:
        out["candidate"] = {"kind": KIND, "run": run, "tag": commit, "commit": commit, "tree": tree,
                            "baseline": {"tag": baseline_tag, "commit": baseline},
                            "prs": [p["number"] for p in prs_rec], "pull_requests": prs_rec, "merge_parents": parents}
    return out


def compact(record: dict) -> str:
    """The record as one JSON line: the value of CANDIDATE_RECORD_<L> in the env file (it travels to the VM in it)."""
    return json.dumps(record, sort_keys=True, separators=(",", ":"))


def annotate(record: str, label: str, d: dict, single: bool = False) -> None:
    """Name the candidate in a launch's record (pair.json: runs.<L>; single.json: run): its PRs, commit and where its image was built
    (only once built: an unbuilt declaration has no registry yet)."""
    with open(record) as fh:
        doc = json.load(fh)
    run = doc["run"] if single else doc["runs"][label]
    rec = d.get("record") or {}
    run["candidate"] = {"prs": d["prs"], "commit": d["commit"], "baseline": rec.get("baseline"),
                        "passes": [{"number": p["number"], "head": p["head"], "form": (p.get("pass") or {}).get("form")}
                                   for p in rec.get("pull_requests") or []],
                        **({"registry": d["registry"], "repository": d["repository"]} if d["built"] else {})}
    with open(record + ".part", "w") as fh:
        json.dump(doc, fh, indent=1)
    os.replace(record + ".part", record)


def record_candidates(doc: dict) -> dict[str, dict]:
    """label -> candidate (prs, commit, registry, repository) of a launch's record (pair.json, or single.json); {} for release arms."""
    runs = {doc["run"].get("label"): doc["run"]} if isinstance(doc.get("run"), dict) else (doc.get("runs") or {})
    return {k: v["candidate"] for k, v in runs.items() if isinstance(v, dict) and isinstance(v.get("candidate"), dict)}


def pair_report(record: str, labels: tuple[str, str]) -> dict:
    """The paired verdict's section naming each arm as a candidate (its PRs and commit) or a release arm, read from the launch's
    record (pair.json / single.json). Report only; a record that cannot be read says so, never "release"."""
    try:
        with open(record) as fh:
            cands = record_candidates(json.load(fh))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        return {"result": "INFO", "error": f"{type(e).__name__}: {e}",
                "lines": [f"INFO candidate arms: UNKNOWN: the launch's record could not be read ({type(e).__name__})"]}
    arms, lines = {}, []
    for role, lab in zip(("baseline", "candidate"), labels):
        c = cands.get(lab)
        arms[lab] = {"role": role, **({"candidate": c} if c else {})}
        if c:
            lines.append(f"INFO arm {lab} ({role}) is a CANDIDATE ARM: PRs {', '.join('#%d' % n for n in c['prs'])}, commit "
                         f"{c['commit']} (baseline {((c.get('baseline') or {}).get('tag'))} "
                         f"{str((c.get('baseline') or {}).get('commit'))[:12]}), image built for this run"
                         + (f" at {c['registry']}/{c['repository']}" if c.get("registry") else ""))
            lines += [f"INFO arm {lab}: PR #{p['number']} at {str(p['head'])[:12]} passed with {p.get('form')}"
                      for p in c.get("passes") or []]
        else:
            lines.append(f"INFO arm {lab} ({role}) is a release arm (no candidate declared)")
    return {"result": "INFO", "arms": arms, "lines": lines}


# ─── the build (on the run's orchestrator VM) ───────────────────────────────


def _run(argv: list[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(argv, capture_output=True, text=True, **kw)


def access_token(run=_run) -> str:
    """The VM identity's access token (gcloud's own credential; the registry is read and pushed to with it, never a file)."""
    r = run(["gcloud", "auth", "print-access-token"])
    tok = (r.stdout or "").strip()
    if r.returncode != 0 or not tok:
        raise Refused("the VM identity's access token could not be read")
    return tok


def metadata_blocked(run) -> tuple[list[list[str]], list[list[str]]]:
    """(the argvs that add the build's metadata-server blocks, the ones that remove them): a FORWARD rule on the VM for the IPv4
    address and one (ip6tables) for the IPv6 address. They judge the traffic of the containers the build runs (forwarded through the
    bridge) and not the VM's own, so the host's gcloud and the push keep their credential."""
    return ([[*IPTABLES, "-I", *_METADATA_RULE], [*IP6TABLES, "-I", *_METADATA_RULE6]],
            [[*IPTABLES, "-D", *_METADATA_RULE], [*IP6TABLES, "-D", *_METADATA_RULE6]])


def probe_block(run, network: str, image: str) -> dict:
    """PROVE the block, on the network the build will use, before the build: a throwaway container of `image` (the Dockerfile's own
    build image, so nothing extra is pulled) on `network` must (1) reach CONTROL_URL (positive control) and (2) FAIL to reach the
    metadata server (curl exit 7 or 28 within PROBE_TIMEOUT_S). Raises Refused when the probe cannot run, the control fails, or the
    metadata server answers; returns the probe's own result, which is what the build record's flag comes from."""
    def curl(url: str, limit: int, *more: str):
        return run([*PODMAN, "run", "--rm", "--network", network, image, "curl", "--silent", "--show-error", "--output", "/dev/null",
                    "--max-time", str(limit), *more, url])
    control = curl(CONTROL_URL, CONTROL_TIMEOUT_S)
    if control.returncode != 0:
        why = ("the probe container could not run" if control.returncode in (125, 126, 127) else
               f"the container could not reach {CONTROL_URL} (curl exit {control.returncode}): with no network at all a blocked "
               f"metadata server proves nothing")
        raise Refused(f"the build's network control failed: {why}: {(control.stderr or '').strip()[-200:]}")
    rcs = {}
    for ip, url, more in ((METADATA_IP, f"http://{METADATA_IP}/", ()), (METADATA_IPV6, f"http://[{METADATA_IPV6}]/", ("--ipv6", "--globoff"))):
        meta = curl(url, PROBE_TIMEOUT_S, *more)
        if meta.returncode == 0:
            raise Refused(f"the build's network REACHES the metadata server ({ip}): a build step could mint the orchestrator SA's token")
        if meta.returncode not in _CURL_BLOCKED:
            raise Refused(f"the metadata probe ({ip}) could not run (exit {meta.returncode}; blocked is curl exit "
                          f"{' or '.join(map(str, _CURL_BLOCKED))}), so the block is unproven: {(meta.stderr or '').strip()[-200:]}")
        rcs[ip] = meta.returncode
    return {"network": network, "image": image, "control_url": CONTROL_URL, "control_rc": control.returncode,
            "metadata_ip": METADATA_IP, "metadata_rc": rcs[METADATA_IP], "metadata_ipv6": METADATA_IPV6,
            "metadata_ipv6_rc": rcs[METADATA_IPV6], "blocked_exit_codes": list(_CURL_BLOCKED), "metadata_blocked": True}


def build(record: dict, registry_path: str, workdir: str, *, repo_url: str = REPO_URL, run=_run, token=access_token,
          read_back=registry) -> dict:
    """Build the candidate image of the commit in `record` (verify's record, the ONLY input) and push it to `registry_path`
    (<host>/<project>/<repo>, the run's registry): returns the candidate_build/1 record, whose digest is the arm's
    EXPECTED_IMAGE_DIGEST. Raises Refused, before any cluster exists, unless: the record is verify's and for THIS run (the
    registry's `snowplow-bench-<run>`); the metadata-server block is in place before the build starts; the checkout's HEAD is the
    commit; the push gave a digest; and the pushed image, READ BACK through the registry API, has that digest and an OCI revision
    label equal to the commit. The push credential is read after the build, outside it, and lives only in a registry auth file
    inside `workdir`, which is removed."""
    if not (isinstance(record, dict) and record.get("kind") == KIND):
        raise Refused(f"the build takes verify's record ({KIND}) and nothing else")
    commit = record.get("commit")
    if not SHA_RE.match(commit or ""):
        raise Refused(f"the record's commit {commit!r} is not a full 40-hex commit")
    host, _, rest = registry_path.partition("/")
    project, _, repo = rest.partition("/")
    if not (_HOST_RE.match(host) and project and repo.startswith(REPO_PREFIX) and "/" not in repo):
        raise Refused(f"the registry {registry_path!r} is not <location>-docker.pkg.dev/<project>/{REPO_PREFIX}<run>")
    if record.get("run") != repo[len(REPO_PREFIX):]:
        raise Refused(f"the record is for run {record.get('run')!r}, the registry {repo} is run {repo[len(REPO_PREFIX):]!r}: "
                      f"one path from verify to build, for one run")
    package = f"{project}/{repo}/{IMAGE_NAME}"
    ref = f"{host}/{package}:{commit}"
    src = os.path.join(workdir, "src")
    authfile = os.path.join(workdir, "registry-auth.json")
    block, unblock = metadata_blocked(run)

    def step(argv, what, **kw):
        r = run(argv, **kw)
        if r.returncode != 0:
            raise Refused(f"{what} failed (rc={r.returncode}): {(r.stderr or r.stdout or '').strip()[-300:]}")
        return (r.stdout or "").strip()
    blocked = False
    network = f"{REPO_PREFIX}build-{record['run']}"
    made_network = False
    probe: dict = {}
    try:
        step(["git", "clone", "--quiet", repo_url, src], "git clone")
        if run(["git", "-C", src, "checkout", "--quiet", "--detach", commit]).returncode != 0:
            step(["git", "-C", src, "fetch", "--quiet", "origin", commit], f"git fetch {commit[:12]}")
            step(["git", "-C", src, "checkout", "--quiet", "--detach", commit], f"git checkout {commit[:12]}")
        head = step(["git", "-C", src, "rev-parse", "HEAD"], "git rev-parse HEAD")
        if head != commit:
            raise Refused(f"the checkout's HEAD {head} is not the candidate commit {commit}")
        if not os.path.isfile(os.path.join(src, DOCKERFILE)):
            raise Refused(f"the commit has no {DOCKERFILE}")
        # the build's containers must not reach the metadata server: no build without the block in place AND PROVEN, on the very
        # network the build uses, with a positive control
        base = _FROM.search(open(os.path.join(src, DOCKERFILE)).read())
        if not base:
            raise Refused(f"{DOCKERFILE} names no FROM image: the block cannot be probed")
        step([*PODMAN, "network", "create", network], "podman network create")
        made_network = True
        blocked = True       # (set first: a block half in place is still removed)
        for argv in block:
            step(argv, "the metadata-server block (a build whose steps could mint the orchestrator SA's token never starts)")
        probe = probe_block(run, network, base.group(1))
        step([*PODMAN, "build", "--platform", "linux/amd64", "--network", network, "--file", os.path.join(src, DOCKERFILE),
              *[x for h in METADATA_HOSTS for x in ("--add-host", f"{h}:192.0.2.1")],
              "--build-arg", f"COMMIT_HASH={commit}", "--label", f"org.opencontainers.image.revision={commit}",
              "--label", f"org.opencontainers.image.source=https://github.com/{REPO}",
              "--tag", ref, os.path.join(src, CONTEXT)], "podman build")
        tok = token(run)               # AFTER the build, outside it
        step([*PODMAN, "login", "--authfile", authfile, "--username", "oauth2accesstoken", "--password-stdin", host],
             "podman login", input=tok)
        digestfile = os.path.join(workdir, "digest")
        step([*PODMAN, "push", "--authfile", authfile, "--digestfile", digestfile, ref], "podman push")
        pushed = open(digestfile).read().strip()
        if not DIGEST_RE.match(pushed):
            raise Refused(f"the push gave no sha256 digest ({pushed!r})")
        digest, label, why = read_back(commit, package, host, lambda: tok)
        if digest != pushed:
            raise Refused(f"the pushed image read back as {digest!r}, not the pushed {pushed}"
                          + (f" ({why})" if why else ""))
        if label != commit:
            raise Refused(f"the pushed image's OCI revision label is {label!r}, not the candidate commit {commit}")
    finally:
        if made_network:
            run([*PODMAN, "network", "rm", "--force", network])
        if blocked:
            for argv in unblock:
                run(argv)              # best effort: on the run's disposable VM a rule left behind blocks only forwarded metadata traffic
        for f in (authfile,):
            try:
                os.remove(f)
            except OSError:
                pass
    return {"kind": BUILD_KIND, "run": record["run"], "commit": commit, "registry": host, "repository": package,
            "ref": f"{ref}@{pushed}", "digest": pushed, "revision_label": label, "built_at": time.time(),
            "metadata_server_blocked_during_build": probe.get("metadata_blocked") is True, "block_probe": probe}


# ─── the CLI ────────────────────────────────────────────────────────────────


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.candidate")
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("verify", help="the live conditions of a candidate arm")
    v.add_argument("--run", required=True, help="the vm606 run (its registry is snowplow-bench-<run>): the record is for it")
    v.add_argument("--baseline-tag", required=True, help="the baseline arm's release tag (its SNOWPLOW_TAG): the merge's first parent")
    v.add_argument("--prs", required=True)
    v.add_argument("--commit", required=True, help="the candidate: the merge of the baseline and the PASS heads")
    v.add_argument("--repo-dir", required=True, help="a scratch checkout of the repository (merge objects are written in it)")
    v.add_argument("--out", required=True)
    c = sub.add_parser("check-env", help="the arm's declaration, whole and consistent (offline)")
    for f in ("--label", "--tag", "--digest"):
        c.add_argument(f, required=True)
    for f in ("--registry", "--repository", "--prs", "--commit", "--record"):
        c.add_argument(f, default="")
    bd = sub.add_parser("build", help="build and push the candidate image of a commit to the run's registry (on the VM)")
    bd.add_argument("--record-json", required=True, help="verify's record (CANDIDATE_RECORD_<L>), the only input")
    bd.add_argument("--registry", required=True, help="<location>-docker.pkg.dev/<project>/snowplow-bench-<run>")
    bd.add_argument("--workdir", required=True, help="a scratch directory (the clone, the registry auth file); removed by the caller")
    bd.add_argument("--out", required=True)
    c.add_argument("--annotate", default="", help="a launch record (pair.json / single.json) to name the candidate in")
    c.add_argument("--single", action="store_true", help="--annotate's record is a single.json")
    a = ap.parse_args(argv)
    if a.cmd == "check-env":
        try:
            d = check_declaration(a.label, a.tag, a.digest, a.registry, a.repository, a.prs, a.commit, a.record)
        except Refused as e:
            print(f"refusing: {e}", file=sys.stderr)
            return 2
        if d and a.annotate:
            annotate(a.annotate, a.label, d, a.single)
        print(f"run {a.label}: {name(d)}" if d else f"run {a.label}: release arm (no candidate declared)")
        return 0
    if a.cmd == "build":
        try:
            rec = build(json.loads(a.record_json), a.registry, a.workdir)
        except (Refused, ValueError) as e:
            print(f"refusing: {e}", file=sys.stderr)
            return 2
        with open(a.out + ".part", "w") as fh:
            json.dump(rec, fh, indent=1)
        os.replace(a.out + ".part", a.out)
        print(f"built {rec['ref']}")
        return 0
    try:
        prs = parse_prs(a.prs)
    except Refused as e:
        print(f"refusing: {e}", file=sys.stderr)
        return 2
    res = verify(prs, a.commit.strip(), a.repo_dir, run=a.run, baseline_tag=a.baseline_tag)
    for x in res["checks"]:
        print(("OK    " if x["ok"] else "FAIL  ") + x["line"])
    if not res["ok"]:
        print("candidate conditions: NOT MET: no launch", file=sys.stderr)
        return 1
    with open(a.out + ".part", "w") as fh:
        json.dump(res["candidate"], fh, indent=1)
    os.replace(a.out + ".part", a.out)
    print(f"candidate conditions: ALL MET -> {a.out}")
    print(f"CANDIDATE_RECORD_<arm>={shlex.quote(compact(res['candidate']))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
