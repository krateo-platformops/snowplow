"""The installer's SOURCE schema, and the proof that it is the published one with its descriptions put back (bench/installer_schema_source.py).

The published installer chart's values.schema.json carries no `description` (the installer's release step strips them); the key allow-list of
bench/installer_component_values.py reads "keyed by agent name" from one. The recorder therefore reads the text from the installer
repository's source schema at the peeled tag, and only after stripping that source with the installer's own algorithm reproduces the
published chart BYTE FOR BYTE. No network here: the fetch is injected."""

from __future__ import annotations

import io
import json

import pytest

from bench import installer_component_values as icv
from bench import installer_features, installer_schema_source as iss

SOURCE = {
    "$schema": "http://json-schema.org/draft-07/schema",
    "type": "object",
    "description": "the root",
    "properties": {
        "description": {"type": "string", "description": "a values property that is NAMED description: kept by the installer's step"},
        "componentValues": {"type": "object", "properties": {"comp": {"type": "object", "title": "Comp", "properties": {
            "byName": {"type": "object", "description": "Agents to deploy, keyed by agent name.",
                       "additionalProperties": {"type": "object", "properties": {"enabled": {"type": "boolean"}}}},
            "byUser": {"type": "object", "description": "Users keyed by user name.",
                       "additionalProperties": {"type": "object", "properties": {"enabled": {"type": "boolean"}}}},
            "mode": {"type": "string", "default": {"description": "instance data inside a default: kept"}}}}}},
    },
}
SRC_BYTES = json.dumps(SOURCE, indent=2).encode()
PUBLISHED = iss.serialise(iss.strip(SOURCE, iss.STRIPPED_KEYS))


def test_strip_is_the_installers_algorithm_names_kept_data_kept_title_kept():
    out = iss.strip(SOURCE, {"description"})
    assert "description" in out["properties"]                                  # a property NAMED description stays
    assert "description" not in out["properties"]["description"]                # its schema's own description goes
    assert "description" not in out and out["properties"]["componentValues"]["properties"]["comp"]["title"] == "Comp"
    assert out["properties"]["componentValues"]["properties"]["comp"]["properties"]["mode"]["default"] == {
        "description": "instance data inside a default: kept"}


def test_the_source_stripped_is_the_published_bytes_and_gives_the_source_back_with_its_text():
    doc = iss.prove_published(SRC_BYTES, PUBLISHED, "0.0.0")
    assert doc == SOURCE
    assert icv.keyed_map_paths(doc) == ["comp.byName"]
    assert icv.keyed_map_paths(json.loads(PUBLISHED)) == []                     # the published schema names none


def test_falsifier_a_source_that_differs_from_the_published_chart_is_refused():
    """The hard gate: a source whose stripped form is not the published schema is refused, whatever the difference."""
    changed = json.loads(SRC_BYTES)
    changed["properties"]["componentValues"]["properties"]["comp"]["properties"]["mode"]["type"] = "integer"
    with pytest.raises(installer_features.Refused, match=r"is NOT the published chart's values\.schema\.json"):
        iss.prove_published(json.dumps(changed, indent=2).encode(), PUBLISHED, "0.0.0")
    extra = json.loads(SRC_BYTES)
    extra["properties"]["componentValues"]["properties"]["comp"]["properties"]["byName"]["additionalProperties"][
        "properties"]["secretName"] = {"type": "string"}
    with pytest.raises(installer_features.Refused):
        iss.prove_published(json.dumps(extra, indent=2).encode(), PUBLISHED, "0.0.0")


def test_falsifier_a_published_schema_that_is_not_byte_equal_is_refused_even_when_it_parses_equal():
    """Byte for byte: the same document serialised another way is not the file the chart ships."""
    compact = json.dumps(json.loads(PUBLISHED)).encode()
    assert json.loads(compact) == json.loads(PUBLISHED)
    with pytest.raises(installer_features.Refused):
        iss.prove_published(SRC_BYTES, compact, "0.0.0")


def test_falsifier_a_source_that_is_not_json_is_refused():
    with pytest.raises(installer_features.Refused, match="not JSON"):
        iss.prove_published(b"not json", PUBLISHED)


def test_falsifier_an_installer_that_also_strips_titles_is_refused_not_accepted():
    """If the installer starts stripping another key, the published file stops matching and the gate refuses until the list is re-read."""
    titleless = iss.serialise(iss.strip(SOURCE, {"description", "title"}))
    with pytest.raises(installer_features.Refused):
        iss.prove_published(SRC_BYTES, titleless)


def test_the_privacy_rule_still_refuses_the_users_map_through_the_source_text():
    doc = iss.prove_published(SRC_BYTES, PUBLISHED)
    cv = {"comp": {"byName": {"helm": {"enabled": True}}, "byUser": {"someone-s-name": {"enabled": True}}}}
    rec, nr = icv.component_reading(cv, doc)
    assert rec == {"comp.byName.helm.enabled": True}
    assert nr == {"comp.byUser": icv.FREE_FORM.format(n=1)}


# ─── the fetch: anonymous, peeled, refusing on anything unread ──────────────

def _opener(files: dict):
    class R(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(req, timeout=0):
        url = req.full_url if hasattr(req, "full_url") else req
        if url not in files:
            raise OSError(f"404 {url}")
        return R(files[url])
    return opener


COMMIT = "a" * 40
LISTING = f"{'b' * 40}\trefs/tags/0.0.0\n{COMMIT}\trefs/tags/0.0.0^{{}}\n"


def test_peeled_commit_of_an_annotated_tag_and_of_a_lightweight_one():
    assert iss.peeled_commit("0.0.0", LISTING) == COMMIT
    assert iss.peeled_commit("0.0.0", f"{COMMIT}\trefs/tags/0.0.0\n") == COMMIT
    for bad in ("", "nothing\n", f"{COMMIT}\trefs/tags/0.0.1\n", "zz\trefs/tags/0.0.0\n"):
        with pytest.raises(installer_features.Refused):
            iss.peeled_commit("0.0.0", bad)


def test_fetch_source_reads_the_raw_file_at_the_peeled_commit_and_refuses_what_it_cannot_read():
    url = f"https://raw.githubusercontent.com/krateo-platformops/installer/{COMMIT}/chart/values.schema.json"
    commit, got_url, body = iss.fetch_source("0.0.0", _opener({url: SRC_BYTES}), lambda tag: LISTING)
    assert (commit, got_url, body) == (COMMIT, url, SRC_BYTES)
    with pytest.raises(installer_features.Refused, match="could not be read"):
        iss.fetch_source("0.0.0", _opener({}), lambda tag: LISTING)


def test_source_schema_records_the_evidence_both_hashes_included(tmp_path):
    root = tmp_path / "installer"
    root.mkdir()
    (root / "Chart.yaml").write_text("version: 0.0.0\n")
    (root / "values.schema.json").write_bytes(PUBLISHED)
    url = f"https://raw.githubusercontent.com/krateo-platformops/installer/{COMMIT}/chart/values.schema.json"
    doc, ev = iss.source_schema("0.0.0", str(tmp_path), _opener({url: SRC_BYTES}), lambda tag: LISTING)
    assert doc == SOURCE
    assert ev["url"] == url and ev["tag"] == "0.0.0" and ev["commit"] == COMMIT
    assert ev["source_sha256"] == iss.sha256(SRC_BYTES) and ev["published_sha256"] == iss.sha256(PUBLISHED)
    assert ev["stripped_keys"] == ["description"]
    # and a published chart that is not this source's stripped form refuses the whole reading
    (root / "values.schema.json").write_bytes(PUBLISHED + b" ")
    with pytest.raises(installer_features.Refused):
        iss.source_schema("0.0.0", str(tmp_path), _opener({url: SRC_BYTES}), lambda tag: LISTING)


def test_the_committed_record_names_the_proof_of_the_real_installer(tmp_path):
    """The 0.3.754 record's evidence is the real one: its published hash is the archive's own schema (tests/installer_archives.py)."""
    from tests import installer_archives as ia
    pulled = ia.pull(tmp_path / "p", ia.RECORDED)
    ss = icv.load()["read"]["schema_source"]
    assert ss["published_sha256"] == iss.sha256(iss.published_bytes(str(pulled)))
