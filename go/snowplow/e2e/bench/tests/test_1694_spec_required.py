"""#1694: run 34 (2026-12-01) failed at `platform` on `CertManagerIssuers ... spec.acme: Required value`.

Two causes, both closed here:
  1. the bench did not copy 057's EMPTY maps (`cert-manager-issuers.acme: {}` among 17): they are written as `{}` (bench/installer_component_values.py
     empty_paths / with_empty_maps, bench/installer_values.py);
  2. nothing offline held a rendered component spec to its chart's own `required` list, so "66 of 66 rendered, every guard passed" said nothing about
     it: bench/spec_required.py does, and run606.sh's registry step runs it right after the render.
No network: the chart is an archive built in the test from the real cert-manager-issuers 0.18.0 values.schema.json (tests/fixtures), the spec is run
34's own (tests/fixtures/run34_cert_manager_issuers_render.json).
"""

from __future__ import annotations

import copy
import io
import json
import re
import tarfile
from pathlib import Path

import pytest
import yaml

from bench import installer_component_values as icv
from bench import installer_values, spec_required

FIX = Path(__file__).resolve().parent / "fixtures"
BENCH = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((FIX / "cert-manager-issuers-0.18.0.values.schema.json").read_text())
RUN34 = json.loads((FIX / "run34_cert_manager_issuers_render.json").read_text())["component"]
FIXED = copy.deepcopy(RUN34)
FIXED["spec"]["acme"] = {}                                    # what 057 holds, and what the bench now writes
PINS = [{"name": "cert-manager-issuers", "kind": "CertManagerIssuers", "chart": "cert-manager-issuers", "version": "0.18.0",
         "repo": "oci://ghcr.io/krateo-blueprints/charts"},
        {"name": "other", "kind": "Other", "chart": "other", "version": "1.0.0"}]
OCI = "oci://ghcr.io/krateo-blueprints/charts"


def _chart(schema: dict | None, top: str = "x") -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for name, body in ([(f"{top}/Chart.yaml", b"name: x\n")] + ([(f"{top}/{spec_required.SCHEMA_FILE}", json.dumps(schema).encode())]
                                                                    if schema is not None else [])):
            ti = tarfile.TarInfo(name)
            ti.size = len(body)
            tf.addfile(ti, io.BytesIO(body))
    return buf.getvalue()


def _fetch(schemas: dict):
    calls = []

    def fetch(host, repository, version):
        calls.append((host, repository, version))
        s = schemas.get(repository.rsplit("/", 1)[-1], "missing")
        if s == "missing":
            raise RuntimeError("registry did not answer")
        return _chart(s)
    fetch.calls = calls
    return fetch


# ─── the required check ──────────────────────────────────────────────────────

def test_run34s_exact_render_is_refused_naming_the_component_the_path_and_the_chart():
    rec = spec_required.check([RUN34], PINS, OCI, _fetch({"cert-manager-issuers": SCHEMA}))
    assert rec["ok"] is False and len(rec["errors"]) == 1
    e = rec["errors"][0]
    assert (e["component"], e["path"], e["chart"]) == ("cert-manager-issuers", "spec.acme", "krateo-blueprints/charts/cert-manager-issuers:0.18.0")
    assert e["required"] == ["internalCA", "acme"]
    assert "cert-manager-issuers spec.acme: required by cert-manager-issuers 0.18.0's values.schema.json (required: internalCA, acme)" in e["why"]


def test_with_the_fix_run34s_render_passes():
    rec = spec_required.check([FIXED], PINS, OCI, _fetch({"cert-manager-issuers": SCHEMA}))
    assert rec["ok"] is True and rec["errors"] == [] and rec["checked"][0]["component"] == "cert-manager-issuers"


def test_the_chart_is_the_pinned_one_from_the_pins_repo_else_the_installers():
    f = _fetch({"cert-manager-issuers": SCHEMA, "other": None})
    other = {"name": "other", "kind": "Other", "spec": {}}
    rec = spec_required.check([FIXED, other], PINS, OCI, f)
    assert ("ghcr.io", "krateo-blueprints/charts/cert-manager-issuers", "0.18.0") in f.calls
    assert ("ghcr.io", "krateo-blueprints/charts/other", "1.0.0") in f.calls                 # no repo of its own: the installer's ociRepo
    assert rec["no_schema"] == ["other"] and rec["ok"] is True                               # a chart without a schema asks nothing


@pytest.mark.parametrize("schema, spec, want", [
    ({"required": ["a"], "properties": {"a": {"type": "object"}}}, {}, ["spec.a"]),
    ({"required": ["a"], "properties": {"a": {"type": "object"}}}, {"a": {}}, []),
    ({"required": ["a"], "properties": {"a": {"type": "object", "default": {}}}}, {}, []),              # the API server defaults first
    ({"required": ["a"], "properties": {"a": {"type": "object", "required": ["b"], "properties": {"b": {"type": "string"}}}}}, {"a": {}}, ["spec.a.b"]),
    ({"required": ["a"], "properties": {"a": {"type": "object", "required": ["b"], "properties": {"b": {"default": False}}}}}, {"a": {}}, []),
    ({"properties": {"a": {"type": "object", "required": ["b"]}}}, {"a": {"c": 1}}, ["spec.a.b"]),                   # an optional object, once held, is checked
    ({"properties": {"a": {"type": "object", "required": ["b"]}}}, {}, []),                                          # an absent optional object asks nothing
    ({"required": ["a"]}, {"a": 1}, []),
    ({"required": ["a"]}, "not a map", []),
])
def test_required_errors(schema, spec, want):
    assert [p for p, _ in spec_required.required_errors(spec, schema)] == want


def test_a_pin_with_no_version_names_no_archive_and_is_said_not_dropped():
    pins = [*PINS, {"name": "floating", "kind": "F"}]
    rec = spec_required.check([FIXED, {"name": "floating", "kind": "F", "spec": {}}], pins, OCI, _fetch({"cert-manager-issuers": SCHEMA}))
    assert rec["unpinned"] == ["floating"] and rec["ok"] is True
    assert "1 pin(s) with no version: floating" in spec_required.lines(rec)[0]


def test_an_unreadable_chart_a_missing_pin_and_a_non_oci_repo_are_refused_never_skipped():
    with pytest.raises(spec_required.Refused, match="could not be read"):
        spec_required.check([FIXED], PINS, OCI, _fetch({}))
    with pytest.raises(spec_required.Refused, match="no pin of that name"):
        spec_required.check([{"name": "ghost", "kind": "G", "spec": {}}], PINS, OCI, _fetch({}))
    with pytest.raises(spec_required.Refused, match="not an OCI repository"):
        spec_required.check([FIXED], [dict(PINS[0], repo="https://charts.example")], OCI, _fetch({}))
    with pytest.raises(spec_required.Refused, match="not JSON"):
        spec_required.schema_of(__import__("gzip").compress(_tar_with("x/values.schema.json", b"{nope")))


def _tar_with(name: str, body: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        ti = tarfile.TarInfo(name)
        ti.size = len(body)
        tf.addfile(ti, io.BytesIO(body))
    return buf.getvalue()


def test_the_cli_refuses_run34s_render_and_passes_the_fixed_one(tmp_path, monkeypatch, capsys):
    from bench import ghcr_pull
    render = {"kind": "installer_render_check", "ok": True, "components": [RUN34]}
    rf, fixed = tmp_path / "render.json", tmp_path / "render-fixed.json"
    rf.write_text(json.dumps(render))
    fixed.write_text(json.dumps({**render, "components": [FIXED]}))
    pulled = tmp_path / "pulled" / "installer"
    pulled.mkdir(parents=True)
    (pulled / "values.yaml").write_text("ociRepo: " + OCI + "\n")
    monkeypatch.setattr("bench.installer_pins.components", lambda root, **k: PINS)
    monkeypatch.setattr(ghcr_pull, "creds", lambda path: ("u", "t"))
    monkeypatch.setattr(ghcr_pull, "fetch_chart", lambda host, repo, version, user, token, budget=None: (_chart(SCHEMA), {}, {}, {}))
    args = ["check", "--installer-pulled", str(tmp_path / "pulled"), "--env-file", "x"]
    assert spec_required.main([*args, "--render", str(rf), "--out", str(tmp_path / "o1.json")]) == 2
    err = capsys.readouterr().err
    assert "refusing: 1 required key(s) missing" in err
    assert json.loads((tmp_path / "o1.json").read_text())["errors"][0]["path"] == "spec.acme"
    assert spec_required.main([*args, "--render", str(fixed), "--out", str(tmp_path / "o2.json")]) == 0
    assert json.loads((tmp_path / "o2.json").read_text())["ok"] is True
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"kind": "installer_render_check", "ok": False}))
    assert spec_required.main([*args, "--render", str(bad), "--out", str(tmp_path / "o3.json")]) == 2     # a render that did not pass is no input


def test_mutant_the_required_check_off_lets_run34s_render_through(monkeypatch):
    monkeypatch.setattr(spec_required, "required_errors", lambda spec, schema, path="spec": [])
    assert spec_required.check([RUN34], PINS, OCI, _fetch({"cert-manager-issuers": SCHEMA}))["ok"] is True
    with pytest.raises(AssertionError):                             # the positive test above goes RED
        assert spec_required.check([RUN34], PINS, OCI, _fetch({"cert-manager-issuers": SCHEMA}))["ok"] is False


def test_the_registry_step_runs_the_check_after_the_preflight_and_refuses_on_it():
    sh = (BENCH / "run606.sh").read_text()
    body = sh[sh.index("s_registry() {"):]
    i, j = body.index("installer_render_check || return 1"), body.index("spec_required_check || return 1")
    assert 0 < i < body.index("bench.ghcr_pull preflight") < j          # after the token resolved the charts: its refusals keep their messages
    assert j < body.index("\n}\n")                                     # still inside s_registry
    fn = sh[sh.index("spec_required_check() {"):]
    fn = fn[:fn.index("\n}\n") + 3]
    assert "python3 -m bench.spec_required check" in fn and '--render "$OUT/installer-render.json"' in fn and '--env-file "$GHCR_PULL_ENV_FILE"' in fn
    assert "record_failure" in fn and "return 1" in fn


# ─── 057's empty maps are written as `{}` ────────────────────────────────────

def test_the_record_holds_the_17_empty_maps_and_the_bench_writes_each_as_an_empty_map():
    rec = icv.load()
    paths = icv.empty_paths(rec)
    assert len(paths) == 17 and "cert-manager-issuers.acme" in paths and "cert-manager-issuers.internalCA" in paths
    written = icv.nest(icv.with_empty_maps(rec))
    assert written["cert-manager-issuers"]["acme"] == {} and written["cert-manager-issuers"]["internalCA"] == {}
    assert written["frontend"]["nodeSelector"] == {} and written["agentgateway-policies"]["certReplayHop"]["resources"] == {}
    for p in paths:                                                 # nothing but empty maps: no value in any of them
        cur = written
        for s in p.split("."):
            cur = cur[s]
        assert cur == {}


def test_the_values_document_carries_the_empty_acme():
    doc = yaml.safe_load(installer_values.document("1.12.86"))
    cmi = doc["componentValues"]["cert-manager-issuers"]
    assert cmi["acme"] == {} and cmi["acmeDns01"] == {"enabled": False}
    assert doc["componentValues"]["frontend"]["env"] == {}


def test_mutant_the_empty_maps_dropped_again_leave_acme_out(monkeypatch):
    monkeypatch.setattr(icv, "empty_paths", lambda rec=None: [])
    doc = yaml.safe_load(installer_values.document("1.12.86"))
    assert "acme" not in doc["componentValues"]["cert-manager-issuers"]          # run 34's CR: the positive test above goes RED
    assert icv.with_empty_maps() == icv.bench_paths()


def test_the_record_and_its_pinned_sha_are_unchanged_by_the_rule():
    """The empty maps stay in the record as not_recorded, reason AN_EMPTY_MAP (they hold no value to record): the pinned file is the same."""
    rec = icv.load()
    assert all(rec["not_recorded"][p] == icv.AN_EMPTY_MAP for p in icv.empty_paths(rec))
    assert "cert-manager-issuers.acme" not in rec["recorded"]


def test_the_lines_say_the_empty_maps_are_written():
    out = "\n".join(icv.lines())
    assert re.search(r"and 17 empty map\(s\) as `\{\}`", out), out
