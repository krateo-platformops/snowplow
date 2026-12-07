"""#1702: run 34 attempt 6 failed at `platform`: builder-gate's chart refused to render ("builder-gate: .Values.instances is empty",
gate.yaml:27) because the installer schema's default for componentValues.builder-gate.instances never applied (a structural default needs its
parent to exist, and 057 configures that component through an UNRECORDED list).

Part 1: the installer's own schema default is written for every path 057 sets and the bench does not record (installer_component_values
unrecorded_defaults / fill_unrecorded_defaults, installer_values.document_filled).
Part 2: bench/chart_render.py renders every component's pinned chart with the values the cluster would give it, before any paid step.

REAL charts and the real installer 0.3.735 archive (tests/fixtures: the builder-gate 1.8.135 and cert-manager-issuers 0.18.0 archives as
`helm pull` gave them), the real helm; no network.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from bench import chart_render, schema_defaults, spec_required
from bench import installer_component_values as icv
from bench import installer_values
from tests import installer_archives as ia

FIX = Path(__file__).resolve().parent / "fixtures" / "charts"
BENCH = Path(__file__).resolve().parents[1]
BG = FIX / "builder-gate-1.8.135.tgz"
CMI = FIX / "cert-manager-issuers-0.18.0.tgz"
OCI = "oci://ghcr.io/krateo-platformops/charts"
PINS = [{"name": "builder-gate", "kind": "BuilderGate", "chart": "builder-gate", "version": "1.8.135"},
        {"name": "cert-manager-issuers", "kind": "CertManagerIssuers", "chart": "cert-manager-issuers", "version": "0.18.0",
         "repo": "oci://ghcr.io/krateo-blueprints/charts"}]
THREE = [{"builders": ["portal-builder"], "name": "portal-builder"}, {"builders": ["blueprint-builder"], "name": "blueprint-builder"},
         {"builders": ["controller-builder"], "name": "controller-builder"}]


@pytest.fixture(scope="module")
def schema(tmp_path_factory):
    d = ia.pull(tmp_path_factory.mktemp("inst"), ia.RECORDED)
    return json.loads((d / "installer" / "values.schema.json").read_text())


def _fetch(host, repository, version):
    return {"builder-gate": BG, "cert-manager-issuers": CMI}[repository.rsplit("/", 1)[-1]].read_bytes()


def _comp(name, kind, api, spec):
    return {"name": name, "kind": kind, "apiVersion": api, "namespace": "krateo-system", "spec": spec}


def _bg(spec):
    return _comp("builder-gate", "BuilderGate", "composition.krateo.io/v1-8-135", spec)


def _cmi(spec):
    return _comp("cert-manager-issuers", "CertManagerIssuers", "composition.krateo.io/v0-18-0", spec)


# ─── the defaults, as the API server applies them ────────────────────────────

def test_a_default_fills_only_where_the_parent_exists():
    s = {"properties": {"a": {"type": "object", "properties": {"b": {"default": 1}}}, "c": {"default": "x"}}}
    assert schema_defaults.apply_defaults({}, s) == {"c": "x"}                       # `a` absent: its child's default never applies
    assert schema_defaults.apply_defaults({"a": {}}, s) == {"a": {"b": 1}, "c": "x"}     # run 34 attempt 6, in miniature


def test_a_defaulted_value_is_itself_defaulted_and_lists_are_walked_per_element():
    s = {"properties": {"a": {"default": {}, "properties": {"b": {"default": 2}}},
                        "l": {"type": "array", "items": {"properties": {"k": {"default": "v"}}}}}}
    assert schema_defaults.apply_defaults({"l": [{}, {"k": "w"}]}, s) == {"a": {"b": 2}, "l": [{"k": "v"}, {"k": "w"}]}


def test_nulls_are_pruned_unless_nullable_and_unknown_fields_of_a_closed_object_are_dropped():
    s = {"properties": {"a": {"default": 1}, "n": {"nullable": True}}, "additionalProperties": False}
    assert schema_defaults.apply_defaults({"a": None, "n": None, "zz": 1}, s) == {"a": 1, "n": None}      # null = absent, so the default
    open_ = {"properties": {"a": {}}, "additionalProperties": True}
    assert schema_defaults.apply_defaults({"a": 1, "zz": 2}, open_) == {"a": 1, "zz": 2}
    # a bare typed object is OPEN in the CRD plumbing crdgen generates (transpile.go:386-397), so the API server keeps its fields; only
    # additionalProperties:false makes it the empty closed object (#1703 review A)
    assert schema_defaults.apply_defaults({"zz": 2}, {"type": "object"}) == {"zz": 2}
    assert schema_defaults.apply_defaults({"zz": 2}, {"properties": {}, "type": "object"}) == {"zz": 2}
    assert schema_defaults.apply_defaults({"zz": 2}, {"type": "object", "additionalProperties": False}) == {}
    assert schema_defaults.apply_defaults({"zz": 2}, {"type": "object", "x-kubernetes-preserve-unknown-fields": True}) == {"zz": 2}
    assert schema_defaults.apply_defaults({"zz": 2}, {"type": "object", "additionalProperties": True}) == {"zz": 2}
    assert schema_defaults.apply_defaults({"zz": 2}, {"description": "no type, no properties"}) == {"zz": 2}   # untyped: any value
    # properties + an additionalProperties SCHEMA keeps the extras untouched (transpile.go:466-473); a pure map types its values by it
    mixed = {"type": "object", "properties": {"a": {"default": 1}}, "additionalProperties": {"type": "object", "properties": {"k": {"default": 7}}}}
    assert schema_defaults.apply_defaults({"x": {"z": 1}}, mixed) == {"a": 1, "x": {"z": 1}}
    # the closing goes down: a nested closed object is pruned, a nested bare object is not
    nested = {"type": "object", "properties": {"a": {"type": "object", "properties": {"p": {}}}, "b": {"type": "object"}}}
    assert schema_defaults.apply_defaults({"a": {"x": 1, "p": 2}, "b": {"y": 2}}, nested) == {"a": {"p": 2}, "b": {"y": 2}}
    ap = {"type": "object", "additionalProperties": {"type": "object", "properties": {"k": {"default": 7}}}}
    assert schema_defaults.apply_defaults({"one": {"zz": 1}, "two": {}}, ap) == {"one": {"k": 7}, "two": {"k": 7}}   # each map value is a closed object
    # a ["T","null"] node is nullable, as the generator maps it (transpile.go:340-342)
    assert schema_defaults.apply_defaults({"n": None}, {"type": "object", "properties": {"n": {"type": ["string", "null"]}}}) == {"n": None}


def test_the_input_is_not_mutated_and_a_default_is_a_copy():
    s = {"properties": {"a": {"default": {"x": [1]}}}}
    inp = {}
    out = schema_defaults.apply_defaults(inp, s)
    out["a"]["x"].append(2)
    assert inp == {} and s["properties"]["a"]["default"] == {"x": [1]}


# ─── part 1: the installer's own default for what 057 sets and the bench does not record ──────────────────────────────────

def test_builder_gates_instances_get_the_installer_schemas_default_not_057s_value(schema):
    rec = icv.load()
    assert rec["not_recorded"]["builder-gate.instances"].startswith("a list")          # 057 sets it; the bench never recorded it
    text, filled = installer_values.document_filled("1.12.86", "", None, "", "", schema)
    cv = yaml.safe_load(text)["componentValues"]
    assert cv["builder-gate"]["instances"] == THREE == filled["builder-gate.instances"]
    node = icv.schema_node(schema, ["builder-gate", "instances"])
    assert node["default"] == THREE                                                   # the INSTALLER'S default, nothing from 057


def test_every_filled_path_is_an_unrecorded_one_with_a_schema_default_and_is_that_default(schema):
    rec = icv.load()
    text, filled = installer_values.document_filled("1.12.86", "", None, "", "", schema)
    cv = yaml.safe_load(text)["componentValues"]
    assert len(filled) >= 40
    for p, d in filled.items():
        assert p in rec["not_recorded"] and rec["not_recorded"][p] != icv.AN_EMPTY_MAP
        assert d == icv.schema_node(schema, p.split("."))["default"], p
        cur = cv
        for s in p.split("."):
            cur = cur[s]
        assert cur == d, p
    # a path with no schema default stays omitted, and so does a recorded switch's neighbour that 057 sets without one
    nodefault = [p for p, w in rec["not_recorded"].items() if w != icv.AN_EMPTY_MAP and not p.startswith("(")
                 and isinstance(icv.schema_node(schema, p.split(".")), dict) and "default" not in icv.schema_node(schema, p.split("."))]
    assert nodefault and not set(nodefault) & set(filled)


def test_the_bench_own_writes_and_the_records_switches_are_never_overwritten(schema):
    text, _ = installer_values.document_filled("1.12.86", "1.8.99", {"GOGC": "50"}, "", "", schema)
    cv = yaml.safe_load(text)["componentValues"]
    assert cv["frontend"]["image"]["tag"] == "1.8.99"                                  # the schema default for it is ""
    assert cv["internal-ca-bundle"]["target"]["namespaces"] == [installer_values.KRATEO_NAMESPACE]
    assert cv["snowplow"]["env"]["GOGC"] == "50"
    for p, v in icv.bench_paths().items():
        cur = cv
        for s in p.split("."):
            cur = cur[s]
        assert cur == v, p


def test_without_an_installer_schema_nothing_is_filled_as_before():
    text, filled = installer_values.document_filled("1.12.86")
    assert filled == {} and "builder-gate" not in yaml.safe_load(text)["componentValues"]
    assert installer_values.document("1.12.86") == text


def test_mutant_the_fill_off_leaves_builder_gate_out(monkeypatch, schema):
    monkeypatch.setattr(icv, "fill_unrecorded_defaults", lambda cv, rec, schema: {})
    text, filled = installer_values.document_filled("1.12.86", "", None, "", "", schema)
    assert filled == {} and "builder-gate" not in yaml.safe_load(text)["componentValues"]      # attempt 6's inputs: the positive test goes RED


def test_the_cli_writes_the_filled_paths_beside_the_values_and_says_them(tmp_path, capsys):
    pulled = ia.pull(tmp_path / "p", ia.RECORDED)
    out = tmp_path / "v.yaml"
    assert installer_values.main(["--snowplow-tag", "1.12.86", "--installer-pulled", str(pulled), "--out", str(out)]) == 0
    said = capsys.readouterr().out
    assert "unrecorded path(s) filled with the installer schema's own default" in said and "builder-gate.instances=" in said
    assert "controller-builder" in said                       # the default is printed whole (it was cut at 80 characters)
    side = json.loads((tmp_path / "installer-values-defaults.json").read_text())
    assert side["filled"]["builder-gate.instances"] == THREE and side["kind"] == "installer_values_defaults"
    assert yaml.safe_load(out.read_text())["componentValues"]["builder-gate"]["instances"] == THREE


def test_the_run_writes_its_values_with_the_pulled_installers_schema():
    sh = (BENCH / "run606.sh").read_text()
    fn = sh[sh.index("write_installer_values() {"):]
    fn = fn[:fn.index("\n}\n")]
    assert '--installer-pulled "$OUT/installer-pulled"' in fn
    assert "inst_schema" in (BENCH / "bench" / "vm606.py").read_text()                  # the laptop-side chart check passes it too


# ─── part 2: the render of every component's pinned chart ───────────────────────────────────────────────────────────

def test_attempt6_inputs_builder_gate_without_instances_is_refused_with_the_charts_own_gate_yaml_27_error():
    rec = chart_render.check([_bg({})], PINS, OCI, _fetch)
    assert rec["ok"] is False and len(rec["failed"]) == 1
    f = rec["failed"][0]
    assert f["component"] == "builder-gate" and f["chart"].endswith("builder-gate:1.8.135")
    assert "Error: execution error at (builder-gate/templates/gate.yaml:27:4): builder-gate: .Values.instances is empty" in f["why"]
    assert f["line"].startswith("builder-gate (builder-gate:1.8.135): helm template refused: Error: execution error at (builder-gate/templates/gate.yaml:27")


def test_with_the_default_instances_the_real_builder_gate_renders():
    rec = chart_render.check([_bg({"instances": THREE})], PINS, OCI, _fetch)
    assert rec["ok"] is True and rec["failed"] == [] and rec["rendered"][0]["component"] == "builder-gate"


def test_the_whole_chain_the_values_a_run_writes_make_builder_gate_render(schema):
    """Part 1 into part 2: the Installer CR's componentValues the bench writes, as the installer renders them into the composition spec."""
    for withschema, ok in ((None, False), (schema, True)):
        text, _ = installer_values.document_filled("1.12.86", "", None, "", "", withschema)
        spec = (yaml.safe_load(text)["componentValues"].get("builder-gate") or {})
        assert chart_render.check([_bg(spec)], PINS, OCI, _fetch)["ok"] is ok


def test_attempt5_inputs_cert_manager_issuers_without_acme_is_refused_as_the_composition_crd_would_refuse_it():
    spec = {"acmeDns01": {"enabled": False}, "internalCA": {"namespace": "cert-manager"}}          # run 34 attempt 5's exact render
    rec = chart_render.check([_cmi(spec)], PINS, OCI, _fetch)
    assert rec["ok"] is False
    assert "the composition CRD would refuse the CR: spec.acme: Required value" in rec["failed"][0]["why"]
    assert chart_render.check([_cmi({**spec, "acme": {}})], PINS, OCI, _fetch)["ok"] is True


def test_mutant_1695s_empty_maps_dropped_again_is_refused_by_the_render_check(monkeypatch, schema):
    """The attempt-5 case end to end: the values the bench writes with the empty-map handling mutated away: the check refuses."""
    monkeypatch.setattr(icv, "empty_paths", lambda rec=None: [])
    text, _ = installer_values.document_filled("1.12.86", "", None, "", "", schema)
    cmi = yaml.safe_load(text)["componentValues"]["cert-manager-issuers"]
    assert "acme" not in cmi
    spec = {**cmi, "internalCA": {"namespace": "cert-manager"}}
    assert chart_render.check([_cmi(spec)], PINS, OCI, _fetch)["ok"] is False
    monkeypatch.undo()
    text, _ = installer_values.document_filled("1.12.86", "", None, "", "", schema)
    cmi = yaml.safe_load(text)["componentValues"]["cert-manager-issuers"]
    assert chart_render.check([_cmi({**cmi, "internalCA": {"namespace": "cert-manager"}})], PINS, OCI, _fetch)["ok"] is True


def test_the_spec_is_defaulted_and_pruned_by_the_charts_schema_before_it_renders():
    """An unknown field of a closed schema never reaches the chart (the API server prunes it): the real builder-gate has a closed root."""
    spec = {"instances": THREE, "hitlApproval": True, "rollGuard": "x"}
    schema = spec_required.schema_of(BG.read_bytes())
    vals = chart_render.values_of(_bg(spec), schema)
    assert "hitlApproval" not in vals and "rollGuard" not in vals and vals["instances"] == THREE
    assert chart_render.check([_bg(spec)], PINS, OCI, _fetch)["ok"] is True


def test_the_injected_globals_are_plumbings_ten_keys_and_the_chart_schema_accepts_them():
    g = chart_render.injected_globals(_bg({}))
    assert tuple(g) == chart_render.GLOBAL_KEYS and len(g) == 10
    assert g["compositionName"] == "builder-gate" and g["compositionGroup"] == "composition.krateo.io"
    assert g["compositionInstalledVersion"] == "v1-8-135" and g["compositionKind"] == "BuilderGate" and g["krateoNamespace"] == "krateo-system"
    schema = spec_required.schema_of(BG.read_bytes())
    declared = (schema.get("properties") or {}).get("global", {}).get("properties")
    assert declared is None or set(g) <= set(declared)           # a chart that declares `global` names every injected key; builder-gate declares none
    vals = chart_render.values_of(_bg({}), schema)
    assert vals["global"] == g                                   # and the values the CDC hands the chart carry them


def test_a_component_with_no_pin_an_unreadable_chart_or_a_versionless_pin_is_refused():
    with pytest.raises(chart_render.Refused, match="no pin of that name"):
        chart_render.check([_comp("ghost", "G", "composition.krateo.io/v1", {})], PINS, OCI, _fetch)
    with pytest.raises(chart_render.Refused, match="could not be read"):
        chart_render.check([_bg({})], PINS, OCI, lambda h, r, v: (_ for _ in ()).throw(RuntimeError("no answer")))
    with pytest.raises(chart_render.Refused, match="floating: its pin has no version|floating.*no version"):
        chart_render.check([_comp("floating", "F", "composition.krateo.io/v1", {})], [*PINS, {"name": "floating", "kind": "F"}], OCI, _fetch)


def test_the_specs_own_global_is_replaced_by_the_injected_one_as_the_cdc_does():
    """plumbing InjectGlobalValues: SetNestedField(v, gv, "global") REPLACES the map (#1703 review)."""
    vals = chart_render.values_of(_bg({"global": {"mine": "x", "compositionName": "spoofed"}}), None)
    assert vals["global"] == chart_render.injected_globals(_bg({})) and "mine" not in vals["global"]


def test_the_cli_refuses_attempt6_and_passes_the_fix_and_the_archives_are_cached(tmp_path, monkeypatch, capsys):
    from bench import ghcr_pull
    pulled = tmp_path / "pulled" / "installer"
    pulled.mkdir(parents=True)
    (pulled / "values.yaml").write_text("ociRepo: " + OCI + "\n")
    monkeypatch.setattr("bench.installer_pins.components", lambda root, **k: PINS)
    monkeypatch.setattr(ghcr_pull, "creds", lambda path: ("u", "t"))
    calls = []

    def live(host, repo, version, user, token, budget=None):
        calls.append(repo)
        return (_fetch(host, repo, version), {}, {}, {})
    monkeypatch.setattr(ghcr_pull, "fetch_chart", live)
    base = {"kind": "installer_render_check", "ok": True}
    bad, good = tmp_path / "bad.json", tmp_path / "good.json"
    bad.write_text(json.dumps({**base, "components": [_bg({}), _cmi({"acme": {}, "internalCA": {}})]}))
    good.write_text(json.dumps({**base, "components": [_bg({"instances": THREE}), _cmi({"acme": {}, "internalCA": {}})]}))
    args = ["check", "--installer-pulled", str(tmp_path / "pulled"), "--env-file", "x", "--cache-dir", str(tmp_path / "cache")]
    assert chart_render.main([*args, "--render", str(bad), "--out", str(tmp_path / "o1.json")]) == 2
    assert "refusing: 1 component chart(s) refused to render" in capsys.readouterr().err
    assert json.loads((tmp_path / "o1.json").read_text())["failed"][0]["component"] == "builder-gate"
    n = len(calls)
    assert chart_render.main([*args, "--render", str(good), "--out", str(tmp_path / "o2.json")]) == 0
    assert len(calls) == n                                                             # the second run read the cache, no fetch
    out = capsys.readouterr().out
    assert "2 of 2 component charts rendered" in out and "chart render check took" in out
    rec = json.loads((tmp_path / "o2.json").read_text())
    assert rec["ok"] is True and [r["component"] for r in rec["rendered"]] == ["builder-gate", "cert-manager-issuers"] and "seconds" in rec
    bad2 = tmp_path / "bad2.json"
    bad2.write_text(json.dumps({"kind": "installer_render_check", "ok": False}))
    assert chart_render.main([*args, "--render", str(bad2), "--out", str(tmp_path / "o3.json")]) == 2


def test_mutant_the_render_check_off_lets_attempt6_through(monkeypatch):
    monkeypatch.setattr(chart_render, "helm_render", lambda *a, **k: (True, "", ""))
    assert chart_render.check([_bg({})], PINS, OCI, _fetch)["ok"] is True
    with pytest.raises(AssertionError):                                                # the refusal test above goes RED
        assert chart_render.check([_bg({})], PINS, OCI, _fetch)["ok"] is False


def test_the_registry_step_runs_the_render_check_after_the_required_check_inside_s_registry():
    sh = (BENCH / "run606.sh").read_text()
    body = sh[sh.index("s_registry() {"):]
    body = body[:body.index("\n}\n")]
    assert body.index("bench.ghcr_pull preflight") < body.index("spec_required_check || return 1") < body.index("chart_render_check || return 1")
    fn = sh[sh.index("chart_render_check() {"):]
    fn = fn[:fn.index("\n}\n")]
    assert "python3 -m bench.chart_render check" in fn and '--cache-dir "$OUT/chart-cache"' in fn and "record_failure" in fn and "return 1" in fn
    assert '--cache-dir "$OUT/chart-cache"' in sh[sh.index("spec_required_check() {"):sh.index("chart_render_check() {")]   # one cache for both
