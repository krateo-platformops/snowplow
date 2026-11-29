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

THREE steps, never one:
  verify     LIVE, before `up` (the kit's conditions call it in place of the release-tag condition 3 for that arm):
             GitHub through `gh`, the merge through local git. Anything unread is a failure.
               C1 each named PR is OPEN and its head is in THIS repo (never a fork)
               C2 its live head SHA is the one a reviewer comment passed: a comment by the repo's own OWNER / MEMBER /
                  COLLABORATOR starting `PASS at <40 hex>`; a PR held open only for the measurement may carry a line
                  `code: PASS at <40 hex>` instead
               C3 the candidate commit is that head (one PR), or a merge commit whose parents are main (first) and EXACTLY
                  those PASS heads, whose tree equals the clean merge of them: a combined candidate has no code of its own
  build      on the VM, before any cluster: clone at exactly the commit (HEAD must be it), `podman build` with the commit's
             go/snowplow/Dockerfile, COMMIT_HASH and an OCI revision label equal to the commit, push to the run's registry,
             then read the PUSHED image back through the registry API: its digest is the pushed one and its revision label is
             the commit. That digest is the arm's EXPECTED_IMAGE_DIGEST (digest_gate proves the pods run exactly it).
  check-env  OFFLINE, in every launcher, vm606 and run606.sh's dry pass: the declaration is whole and consistent. It proves
             no live fact; candidate.json (verify's) and candidate-build-L.json (build's) are their evidence.

    python3 -m bench.candidate verify --prs "1648 1654" --commit <sha> --repo-dir <checkout> --out candidate.json
    python3 -m bench.candidate build --commit <sha> --registry <host>/<project>/<repo> --out candidate-build-N2.json
    python3 -m bench.candidate check-env --label N2 --tag T --digest D --registry H --repository R --prs P --commit C
"""

from __future__ import annotations

import argparse
import json
import os
import re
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
_PASS_AT = re.compile(r"\A\s*PASS at ([0-9a-f]{40})\b")
_CODE_PASS = re.compile(r"^[ \t]*code:[ \t]*PASS(?:[ \t]+at)?[ \t]+([0-9a-f]{40})[ \t]*$", re.M)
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
                      commit: str) -> dict | None:
    """The arm's declaration, whole and consistent, or None for a release arm (no candidate variable set). Two forms:
    UNBUILT (the env file's: PRs, commit, tag = commit, and no digest, registry or repository: the build makes them) and
    BUILT (run606.sh's: the registry and repository set too, and the digest the build recorded). Raises Refused naming the arm."""
    registry, repository, prs, commit = (registry or "").strip(), (repository or "").strip(), (prs or "").strip(), (commit or "").strip()
    digest = (digest or "").strip()
    if not (registry or repository or prs or commit):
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
            "commit": commit, "prs": numbers}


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


def passes(comments: list[dict]) -> list[tuple[str, dict]]:
    """(sha, comment) for every reviewer PASS in `comments`: by an OWNER / MEMBER / COLLABORATOR, `PASS at <sha>` at the start
    of the body, or a `code: PASS [at] <sha>` line anywhere in it."""
    out = []
    for c in comments:
        if (c.get("author_association") or "") not in REVIEWER_ASSOCIATIONS:
            continue
        body = c.get("body") or ""
        m = _PASS_AT.match(body)
        if m:
            out.append((m.group(1), c))
        out += [(s, c) for s in _CODE_PASS.findall(body)]
    return out


def verify(prs: list[int], commit: str, repo_dir: str, *, api=gh_api, tree_of=clean_merge_tree) -> dict:
    """Every live condition of the candidate commit (C1 to C3; the image is the build's). Returns {"ok", "checks", "candidate"}; `candidate` (candidate_arm/1) only
    when every check holds. Nothing here raises for a live fact: a failure is a check line."""
    ck = Checks()
    heads: list[str] = []
    prs_rec = []
    if not prs:
        ck.add(False, "no PR named")
    if not SHA_RE.match(commit or ""):
        ck.add(False, f"the candidate commit {commit!r} is not a full 40-hex commit")
        return {"ok": False, "checks": ck.lines}
    for n in prs:
        pr = api(f"repos/{REPO}/pulls/{n}")
        if not isinstance(pr, dict) or not pr:
            ck.add(False, f"C1 #{n}: the PR could not be read")
            continue
        head = ((pr.get("head") or {}).get("sha") or "")
        hrepo = (pr.get("head") or {}).get("repo") or {}
        same = hrepo.get("full_name") == REPO and hrepo.get("fork") is False
        ck.add(pr.get("state") == "open", f"C1 #{n} is {pr.get('state')!r} (must be open)")
        ck.add(same, f"C1 #{n} head repo {hrepo.get('full_name')!r} fork={hrepo.get('fork')!r}: "
                     f"{'this repository' if same else 'NOT a branch of ' + REPO + ' (a fork is refused)'}")
        comments = api(f"repos/{REPO}/issues/{n}/comments?per_page=100", paginate=True)
        if comments is None:
            ck.add(False, f"C2 #{n}: the comments could not be read")
            continue
        ps = passes(comments)
        at_head = [c for s, c in ps if s == head]
        if at_head:
            c = at_head[-1]
            ck.add(True, f"C2 #{n} head {head} has a reviewer PASS ({(c.get('user') or {}).get('login')}, "
                         f"{c.get('html_url')})")
            who = {"login": (c.get("user") or {}).get("login"), "url": c.get("html_url")}
        else:
            moved = sorted({s for s, _ in ps})
            ck.add(False, f"C2 #{n} head {head or '?'} has NO reviewer PASS"
                          + (f": the head MOVED after PASS at {', '.join(x[:12] for x in moved)}" if moved else ""))
            who = None
        heads.append(head)
        prs_rec.append({"number": n, "head": head, "base": (pr.get("base") or {}).get("ref"), "pass": who})
    if not ck.ok or len(heads) != len(prs):
        return {"ok": False, "checks": ck.lines}

    parents: list[str] = []
    if len(prs) == 1 and commit == heads[0]:
        ck.add(True, f"C3 the candidate commit is #{prs[0]}'s head {commit}")
    elif len(prs) > 1 and commit in heads:
        ck.add(False, f"C3 the candidate commit is one PASS head: {len(prs)} PRs need ONE merge commit of them all")
    else:
        c = api(f"repos/{REPO}/commits/{commit}")
        parents = [p.get("sha") for p in ((c or {}).get("parents") or [])]
        tree = (((c or {}).get("commit") or {}).get("tree") or {}).get("sha")
        if not c or not tree or not parents:
            ck.add(False, f"C3 the candidate commit {commit} could not be read, or has no parent")
        else:
            rest = parents[1:]
            ck.add(len(parents) == len(prs) + 1 and len(set(rest)) == len(rest) and set(rest) == set(heads),
                   f"C3 merge parents {[p[:12] for p in parents]}: [main, then exactly the PASS heads "
                   f"{[h[:12] for h in heads]}]")
            st = (api(f"repos/{REPO}/compare/{parents[0]}...{MAIN}") or {}).get("status")
            ck.add(st in ("identical", "ahead"), f"C3 first parent {parents[0][:12]} is on {MAIN} (compare: {st})")
            if ck.ok:
                want, why = tree_of(repo_dir, parents[0], rest)
                ck.add(bool(want) and want == tree,
                       f"C3 the candidate's tree {tree[:12]} equals the clean merge of main and the PASS heads "
                       f"({(want or '?')[:12]}{'; ' + why if why else ''}): a combined candidate has no code of its own")
    out: dict = {"ok": ck.ok, "checks": ck.lines}
    if ck.ok:
        tree = (api(f"repos/{REPO}/commits/{commit}") or {}).get("commit", {}).get("tree", {}).get("sha")
        out["candidate"] = {"kind": KIND, "tag": commit, "commit": commit, "tree": tree,
                            "prs": [p["number"] for p in prs_rec], "pull_requests": prs_rec, "merge_parents": parents}
    return out


def annotate(record: str, label: str, d: dict, single: bool = False) -> None:
    """Name the candidate in a launch's record (pair.json: runs.<L>; single.json: run): its PRs, commit and where its image was built
    (only once built: an unbuilt declaration has no registry yet)."""
    with open(record) as fh:
        doc = json.load(fh)
    run = doc["run"] if single else doc["runs"][label]
    run["candidate"] = {"prs": d["prs"], "commit": d["commit"],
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
                         f"{c['commit']}, image built for this run"
                         + (f" at {c['registry']}/{c['repository']}" if c.get("registry") else ""))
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


def build(commit: str, registry_path: str, workdir: str, *, repo_url: str = REPO_URL, run=_run, token=access_token,
          read_back=registry) -> dict:
    """Build the candidate image of exactly `commit` and push it to `registry_path` (<host>/<project>/<repo>, the run's
    registry): returns the candidate_build/1 record, whose digest is the arm's EXPECTED_IMAGE_DIGEST. Raises Refused, before any
    cluster exists, unless: the checkout's HEAD is the commit; the push gave a digest; and the pushed image, READ BACK through the
    registry API, has that digest and an OCI revision label equal to the commit. The access token lives only in a registry
    auth file inside `workdir`, which is removed."""
    if not SHA_RE.match(commit or ""):
        raise Refused(f"the candidate commit {commit!r} is not a full 40-hex commit")
    host, _, rest = registry_path.partition("/")
    project, _, repo = rest.partition("/")
    if not (_HOST_RE.match(host) and project and repo.startswith(REPO_PREFIX) and "/" not in repo):
        raise Refused(f"the registry {registry_path!r} is not <location>-docker.pkg.dev/<project>/{REPO_PREFIX}<run>")
    package = f"{project}/{repo}/{IMAGE_NAME}"
    ref = f"{host}/{package}:{commit}"
    src = os.path.join(workdir, "src")
    authfile = os.path.join(workdir, "registry-auth.json")

    def step(argv, what, **kw):
        r = run(argv, **kw)
        if r.returncode != 0:
            raise Refused(f"{what} failed (rc={r.returncode}): {(r.stderr or r.stdout or '').strip()[-300:]}")
        return (r.stdout or "").strip()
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
        step([*PODMAN, "build", "--platform", "linux/amd64", "--file", os.path.join(src, DOCKERFILE),
              "--build-arg", f"COMMIT_HASH={commit}", "--label", f"org.opencontainers.image.revision={commit}",
              "--label", f"org.opencontainers.image.source=https://github.com/{REPO}",
              "--tag", ref, os.path.join(src, CONTEXT)], "podman build")
        tok = token(run)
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
        for f in (authfile,):
            try:
                os.remove(f)
            except OSError:
                pass
    return {"kind": BUILD_KIND, "commit": commit, "registry": host, "repository": package, "ref": f"{ref}@{pushed}",
            "digest": pushed, "revision_label": label, "built_at": time.time()}


# ─── the CLI ────────────────────────────────────────────────────────────────


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.candidate")
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("verify", help="the live conditions of a candidate arm")
    v.add_argument("--prs", required=True)
    v.add_argument("--commit", required=True)
    v.add_argument("--repo-dir", required=True, help="a scratch checkout of the repository (merge objects are written in it)")
    v.add_argument("--out", required=True)
    c = sub.add_parser("check-env", help="the arm's declaration, whole and consistent (offline)")
    for f in ("--label", "--tag", "--digest"):
        c.add_argument(f, required=True)
    for f in ("--registry", "--repository", "--prs", "--commit"):
        c.add_argument(f, default="")
    bd = sub.add_parser("build", help="build and push the candidate image of a commit to the run's registry (on the VM)")
    bd.add_argument("--commit", required=True)
    bd.add_argument("--registry", required=True, help="<location>-docker.pkg.dev/<project>/snowplow-bench-<run>")
    bd.add_argument("--workdir", required=True, help="a scratch directory (the clone, the registry auth file); removed by the caller")
    bd.add_argument("--out", required=True)
    c.add_argument("--annotate", default="", help="a launch record (pair.json / single.json) to name the candidate in")
    c.add_argument("--single", action="store_true", help="--annotate's record is a single.json")
    a = ap.parse_args(argv)
    if a.cmd == "check-env":
        try:
            d = check_declaration(a.label, a.tag, a.digest, a.registry, a.repository, a.prs, a.commit)
        except Refused as e:
            print(f"refusing: {e}", file=sys.stderr)
            return 2
        if d and a.annotate:
            annotate(a.annotate, a.label, d, a.single)
        print(f"run {a.label}: {name(d)}" if d else f"run {a.label}: release arm (no candidate declared)")
        return 0
    if a.cmd == "build":
        try:
            rec = build(a.commit.strip(), a.registry, a.workdir)
        except Refused as e:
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
    res = verify(prs, a.commit.strip(), a.repo_dir)
    for x in res["checks"]:
        print(("OK    " if x["ok"] else "FAIL  ") + x["line"])
    if not res["ok"]:
        print("candidate conditions: NOT MET: no launch", file=sys.stderr)
        return 1
    with open(a.out + ".part", "w") as fh:
        json.dump(res["candidate"], fh, indent=1)
    os.replace(a.out + ".part", a.out)
    print(f"candidate conditions: ALL MET -> {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
