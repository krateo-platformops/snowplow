"""The installer's values schema AS AUTHORED, proven to be the published one with its descriptions put back.

WHY. The key allow-list of bench/installer_component_values.py decides that a free-form map is keyed by product names (and so records
its keys' switches) from the schema's `description` ("keyed by agent name"). The installer's release step (values-schema-strip,
krateo-platformops/installer .github/actions/values-schema-strip/values_schema_strip.py) REMOVES every `description` from the schema
it publishes (a size budget), so the schema of a published chart, the one a run installs, carries none: on 0.3.754 the four
`agentiko.agents.{helm,k8s}.{enabled,owned}` switches 057 sets fell out of the record for exactly that reason. A description is
documentation, not structure, and nothing in the structure says whether a map's keys are product names or identities (a ClickHouse
users map has the same shape), so the allow-list needs the text, and the text lives in the installer's SOURCE schema.

WHAT THIS DOES (the reading side only; the run never needs the network):
  1. fetch_source: the installer repository's `chart/values.schema.json` at the PEELED commit of the installer tag, anonymously
     (api.github.com / raw.githubusercontent.com, no credential, no `gh`): the repository is public.
  2. prove_published: stripping that source with THE INSTALLER'S OWN algorithm (strip, below, vendored from
     values_schema_strip.py at installer 0.3.754's commit; its traversal is derived from JSON Schema semantics: names under
     `properties` are never removed, `default`/`const`/`enum`/`examples` are data) for the keys the installer strips, serialised the
     way it serialises (json.dumps(indent=2, ensure_ascii=False) + "\\n"), must equal the PUBLISHED chart's values.schema.json
     BYTE FOR BYTE. Anything else REFUSES (the installer changed what it strips, or the source is not what was published): the
     descriptions are then not known to belong to the schema a run installs, and nothing is read from them.
  3. The record keeps the source URL, tag, commit and both sha256 in its `read` block (evidence_block).

Imports nothing from bench but installer_features' Refused; stdlib only.
"""

from __future__ import annotations

import hashlib
import json
import urllib.request

from bench.installer_features import Refused

REPO = "krateo-platformops/installer"
SOURCE_PATH = "chart/values.schema.json"
#: the keys the installer's release step removes from the published schema (read 2026-12-05: stripping the source of 0.3.754 with
#: exactly this list gives the published file's bytes; `title` is KEPT by the installer). A change here is an installer change:
#: prove_published refuses until the list is re-read against a published chart.
STRIPPED_KEYS = frozenset({"description"})
#: values_schema_strip.py's own sets, vendored
_NAMES = {"properties", "patternProperties", "$defs", "definitions", "dependentSchemas"}
_DATA = {"default", "const", "enum", "examples"}


def strip(node, keys, counter=None, is_names=False):
    """A copy of `node` without the listed keys: the installer's values_schema_strip.strip, unchanged."""
    if counter is None:
        counter = [0]
    if isinstance(node, list):
        return [strip(x, keys, counter) for x in node]
    if not isinstance(node, dict):
        return node
    out = {}
    for k, v in node.items():
        if not is_names and k in keys:
            counter[0] += 1
            continue
        out[k] = v if (not is_names and k in _DATA) else strip(v, keys, counter, not is_names and k in _NAMES)
    return out


def serialise(doc) -> bytes:
    """The bytes the installer's step writes."""
    return (json.dumps(doc, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _get(url: str, opener) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "snowplow-bench", "Accept": "application/vnd.github+json"})
    try:
        with opener(req, timeout=60) as r:
            return r.read()
    except Exception as e:  # noqa: BLE001  (a network failure is a refusal, never a pass)
        raise Refused(f"the installer's source schema could not be read ({url}): {type(e).__name__}: {e}") from None


def ls_remote(tag: str) -> str:
    """`git ls-remote` of the installer tag and its peeled form, anonymously (no credential helper, no prompt): the output."""
    import os
    import subprocess
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    r = subprocess.run(["git", "-c", "credential.helper=", "ls-remote", f"https://github.com/{REPO}.git",
                        f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"], capture_output=True, text=True, env=env, timeout=120)
    if r.returncode != 0:
        raise Refused(f"git ls-remote of the installer tag {tag} failed: {r.stderr.strip()[:200]}")
    return r.stdout


def peeled_commit(tag: str, listing: str) -> str:
    """The commit an installer tag peels to, from `git ls-remote` output: the `^{}` line of an annotated tag, else the bare ref."""
    refs = {}
    for ln in listing.splitlines():
        parts = ln.split()
        if len(parts) == 2:
            refs[parts[1]] = parts[0]
    commit = refs.get(f"refs/tags/{tag}^{{}}") or refs.get(f"refs/tags/{tag}")
    if not commit or len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise Refused(f"the installer tag {tag} does not peel to a commit ({listing.strip()[:120] or 'not found'})")
    return commit


def fetch_source(tag: str, opener=urllib.request.urlopen, lister=ls_remote) -> tuple[str, str, bytes]:
    """(the peeled commit of the installer tag, the raw URL, the source schema's bytes), read anonymously."""
    commit = peeled_commit(tag, lister(tag))
    url = f"https://raw.githubusercontent.com/{REPO}/{commit}/{SOURCE_PATH}"
    return commit, url, _get(url, opener)


def prove_published(source: bytes, published: bytes, tag: str = "") -> dict:
    """The source schema (parsed, with its descriptions) once stripping it is shown to give the published chart's schema byte for
    byte; Refused otherwise."""
    try:
        doc = json.loads(source)
    except ValueError as e:
        raise Refused(f"the installer's source schema is not JSON: {e}") from None
    got = serialise(strip(doc, STRIPPED_KEYS))
    if got != published:
        raise Refused(f"the installer's source schema{' at ' + tag if tag else ''}, stripped of {sorted(STRIPPED_KEYS)} with the "
                      f"installer's own algorithm, is NOT the published chart's values.schema.json (sha256 {sha256(got)[:12]} "
                      f"against the published {sha256(published)[:12]}): the descriptions cannot be shown to belong to the schema "
                      f"a run installs, so none is read")
    return doc


def published_bytes(installer_pulled: str) -> bytes:
    """The pulled chart's values.schema.json, as bytes."""
    from bench import installer_features
    root = installer_features._chart_root(installer_pulled)
    try:
        with open(f"{root}/values.schema.json", "rb") as fh:
            return fh.read()
    except OSError as e:
        raise Refused(f"the installer chart at {root} cannot be read: {e}") from None


def source_schema(tag: str, installer_pulled: str, opener=urllib.request.urlopen, lister=ls_remote) -> tuple[dict, dict]:
    """(the source schema with its descriptions, the record's `schema_source` evidence), or Refused."""
    commit, url, source = fetch_source(tag, opener, lister)
    published = published_bytes(installer_pulled)
    doc = prove_published(source, published, tag)
    return doc, {"url": url, "repository": REPO, "path": SOURCE_PATH, "tag": tag, "commit": commit,
                 "source_sha256": sha256(source), "published_sha256": sha256(published),
                 "stripped_keys": sorted(STRIPPED_KEYS),
                 "proof": "the source stripped with the installer's values_schema_strip algorithm, serialised as it does, equals "
                          "the published chart's values.schema.json byte for byte"}
