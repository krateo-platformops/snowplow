"""The offline answer-kind check (bench/answer_kinds.py): every GET ref the pinned charts' widgets declare is held to the kinds the SPA walk
models (bench/load606.py ref_kind / object_kind, the walk's own definitions), before any paid step. Run 35e's preflight died on a RESTAction
answered by a list; nothing before the cluster fed the walk such a ref.

The refs below are reduced from the pinned portal 1.8.270 charts (dashboard-customize's pin-options / namespace-options RESTActions, a builders
page's DELETE of a draft ConfigMap, the sidebar menu's templated ref) and the check was run once over ALL 67 rendered components of the run 35e
installer (0.3.754): 1177 GET refs, 5 restaction, 1171 widget, 1 dynamic, every kind modelled.
"""

from __future__ import annotations

import io
import json
import tarfile
from pathlib import Path

import pytest

from bench import answer_kinds, chart_render, ghcr_pull, load606

BENCH = Path(__file__).resolve().parents[1]
W = "widgets.templates.krateo.io/v1beta1"
NS = "krateo-system"

FORM = f"""
apiVersion: {W}
kind: Form
metadata: {{name: dashboard-customize, namespace: {NS}}}
spec:
  resourcesRefs:
    items:
    - {{id: pin-options, apiVersion: templates.krateo.io/v1, name: dashboard-pin-options, namespace: {NS}, resource: restactions, verb: GET}}
    - {{id: namespace-options, apiVersion: templates.krateo.io/v1, name: form-options-namespaces, namespace: {NS}, resource: restactions, verb: GET}}
    - {{id: layout, apiVersion: {W}, name: layout-flex, namespace: {NS}, resource: flexes, verb: GET}}
    - {{id: discard, apiVersion: v1, name: select-a-draft, namespace: {NS}, resource: configmaps, verb: DELETE}}
---
apiVersion: {W}
kind: Flex
metadata: {{name: layout-flex, namespace: {NS}}}
spec: {{}}
---
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata: {{name: dashboard-pin-options, namespace: {NS}}}
spec: {{}}
---
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata: {{name: form-options-namespaces, namespace: {NS}}}
spec: {{}}
"""

MENU = f"""
apiVersion: {W}
kind: Menu
metadata: {{name: sidebar-nav, namespace: {NS}}}
spec:
  resourcesRefsTemplate:
  - iterator: ${{ .refs }}
    template: {{id: "${{ .id }}", name: "${{ .name }}", namespace: "${{ .namespace }}", apiVersion: {W}, resource: flexes, verb: GET}}
  - template: {{id: gvr, apiVersion: "${{ .gvr.apiVersion }}", name: x, namespace: {NS}, resource: "${{ .gvr.resource }}", verb: GET}}
"""


def ref_manifest(api, resource, name, verb="GET"):
    return (f"apiVersion: {W}\nkind: Card\nmetadata: {{name: owner, namespace: {NS}}}\nspec:\n  resourcesRefs:\n    items:\n"
            f"    - {{id: r, apiVersion: {api}, name: {name}, namespace: {NS}, resource: {resource}, verb: {verb}}}\n")


def test_the_real_shapes_every_kind_modelled_and_nothing_silently_dropped():
    rec = answer_kinds.check({"dashboard-page": FORM, "portal": MENU})
    assert rec["ok"] is True and rec["refused"] == []
    assert rec["by_kind"] == {"restaction": 2, "widget": 2}                  # the template with a templated name is a widget ref
    assert rec["not_get"] == 1                                               # the DELETE of the draft ConfigMap is an action, not walked
    assert [d["owner"] for d in rec["dynamic"]] == ["Menu/sidebar-nav"] and len(rec["dynamic"]) == 1   # a jq apiVersion / resource: reported
    assert rec["dynamic"][0]["templated"] == ["apiVersion", "resource"]
    # the menu's first template has a literal apiVersion / resource and a templated name / namespace: its kind IS known, recorded as such
    assert rec["templated_name"] == [{"component": "portal", "owner": "Menu/sidebar-nav", "source": "template", "kind": "widget",
                                      "templated": ["name", "namespace"]}]
    assert rec["external"] == 1                                              # the menu's templated-name ref: no chart renders that object
    assert rec["restactions"] == [{"apiVersion": "templates.krateo.io/v1", "resource": "restactions", "name": "dashboard-pin-options"},
                                  {"apiVersion": "templates.krateo.io/v1", "resource": "restactions", "name": "form-options-namespaces"}]
    assert "every kind modelled" in answer_kinds.lines(rec)[0] and "1 dynamic" in answer_kinds.lines(rec)[0]


def test_a_get_ref_of_a_kind_the_walk_does_not_model_refuses_naming_the_owner_and_the_ref():
    rec = answer_kinds.check({"x-page": ref_manifest("apps/v1", "deployments", "web")})
    assert rec["ok"] is False
    assert rec["refused"] == [{"component": "x-page", "owner": "Card/owner",
                               "ref": {"apiVersion": "apps/v1", "resource": "deployments", "name": "web"},
                               "why": "the ref names apps/v1 / deployments / web, a kind this walk does not model"}]
    assert "REFUSED" in answer_kinds.lines(rec)[0] and "x-page Card/owner -> deployments / apps/v1 / web" in answer_kinds.lines(rec)[1]


def test_the_same_ref_as_an_action_is_not_walked_and_does_not_refuse():
    rec = answer_kinds.check({"x-page": ref_manifest("v1", "configmaps", "select-a-draft", verb="DELETE")})
    assert rec["ok"] is True and rec["not_get"] == 1 and rec["refs"] == 0


def test_a_templated_verb_refuses_naming_the_component_and_the_ref_never_a_silent_non_get():
    rec = answer_kinds.check({"x-page": ref_manifest("v1", "configmaps", "select-a-draft", verb="'${ .verb }'")})
    assert rec["ok"] is False and rec["not_get"] == 0 and rec["refs"] == 0
    assert rec["refused"] == [{"component": "x-page", "owner": "Card/owner",
                               "ref": {"apiVersion": "v1", "resource": "configmaps", "name": "select-a-draft"},
                               "why": "the ref's verb is an expression, so whether the walk follows it is unknown offline"}]
    assert "x-page Card/owner" in answer_kinds.lines(rec)[1]
    tmpl = answer_kinds.check({"x-page": tmpl_manifest(W, "forms", verb="'${ .verb }'")})
    assert tmpl["ok"] is False and len(tmpl["refused"]) == 1 and tmpl["not_get"] == 0


def test_the_mutant_that_counts_a_templated_verb_as_a_plain_non_get_is_caught(monkeypatch):
    real = answer_kinds._ref
    monkeypatch.setattr(answer_kinds, "_ref", lambda it: {**real(it), "templated": [t for t in real(it)["templated"] if t != "verb"]})
    assert answer_kinds.check({"x-page": ref_manifest("v1", "configmaps", "d", verb="'${ .verb }'")})["ok"] is True   # the silent skip
    monkeypatch.undo()
    assert answer_kinds.check({"x-page": ref_manifest("v1", "configmaps", "d", verb="'${ .verb }'")})["ok"] is False


def tmpl_manifest(api, resource, name="${ .name }", verb="GET"):
    return (f"apiVersion: {W}\nkind: Card\nmetadata: {{name: owner, namespace: {NS}}}\nspec:\n  resourcesRefsTemplate:\n  - template:\n"
            f"      {{id: r, apiVersion: \"{api}\", name: \"{name}\", namespace: \"${{ .ns }}\", resource: \"{resource}\", verb: {verb}}}\n")


def test_a_templated_name_with_a_literal_kind_is_classified_not_dynamic():
    ok = answer_kinds.check({"p": tmpl_manifest("templates.krateo.io/v1", "restactions")})
    assert ok["ok"] is True and ok["dynamic"] == [] and ok["by_kind"] == {"restaction": 1}
    assert ok["templated_name"][0]["kind"] == "restaction" and ok["templated_name"][0]["templated"] == ["name", "namespace"]
    # and a literal-kind template of a kind the walker does not model REFUSES whatever its name is
    bad = answer_kinds.check({"p": tmpl_manifest("apps/v1", "deployments")})
    assert bad["ok"] is False and bad["refused"][0]["ref"]["resource"] == "deployments" and bad["dynamic"] == []


@pytest.mark.parametrize("api, resource, fields", [
    ("${ .gvr.apiVersion }", "restactions", ["apiVersion"]),
    ("templates.krateo.io/v1", "${ .gvr.resource }", ["resource"]),
    ("${ .gvr.apiVersion }", "${ .gvr.resource }", ["apiVersion", "resource"]),
])
def test_only_a_templated_apiversion_or_resource_is_dynamic(api, resource, fields):
    rec = answer_kinds.check({"p": tmpl_manifest(api, resource, name="x")})
    assert rec["ok"] is True and rec["refused"] == [] and rec["by_kind"] == {}
    assert [d["templated"][:len(fields)] for d in rec["dynamic"]] == [fields] and rec["refs"] == 1   # reported, never passed as modelled
    assert "1 dynamic" in answer_kinds.lines(rec)[0]


@pytest.mark.parametrize("verb", [None, "GET", "get", "Get", "DELETE", "POST", "PUT", "PATCH"])
def test_the_check_and_the_walk_follow_the_same_refs(verb):
    """ONE predicate (load606.is_get_ref): a ref is followed by the check exactly when extract_refs follows it on the resolved widget."""
    item = {"id": "r", "apiVersion": "templates.krateo.io/v1", "resource": "restactions", "name": "x"}
    if verb is not None:
        item["verb"] = verb
    spec_ref = answer_kinds._ref(item)
    status_doc = {"apiVersion": W, "kind": "Form", "status": {"resourcesRefs": {"items": [{**item, "allowed": True, "path": "/call?r"}]}}}
    walked = load606.extract_refs(status_doc) == ["/call?r"]
    assert spec_ref["followed"] is walked is load606.is_get_ref(item)
    assert walked is (verb is None or verb.upper() == "GET")
    rec = answer_kinds.check({"p": ref_manifest("templates.krateo.io/v1", "restactions", "x", verb=verb or "GET")})
    assert (rec["refs"] == 1) is walked and (rec["not_get"] == 1) is (not walked)


def test_the_check_has_no_second_copy_of_the_verb_rule():
    src = (BENCH / "bench" / "answer_kinds.py").read_text()
    assert "load606.is_get_ref(" in src and '"GET"' not in src.split('"""', 2)[2]


def test_a_ref_to_an_object_no_chart_renders_is_counted_external_not_refused():
    rec = answer_kinds.check({"x-page": ref_manifest(W, "flexes", "made-on-the-cluster")})
    assert rec["ok"] is True and rec["external"] == 1 and rec["by_kind"] == {"widget": 1}


def test_a_manifest_that_is_not_yaml_is_a_refusal_of_that_component_never_skipped():
    rec = answer_kinds.check({"broken": "a: [unclosed\n  b: : :\n"})
    assert rec["ok"] is False and rec["refused"][0]["component"] == "broken" and "not YAML" in rec["refused"][0]["why"]


def test_the_check_uses_the_walks_own_kind_definitions():
    # one definition of each side: the walk's functions, not a copy
    assert answer_kinds.load606 is load606
    src = (BENCH / "bench" / "answer_kinds.py").read_text()
    assert "load606.ref_kind(" in src and "load606.object_kind(" in src
    assert "widgets.templates.krateo.io" not in src.split('"""', 2)[2]       # no second spelling of the contract in code


def test_the_mutant_that_passes_every_kind_is_caught_by_the_refusal_arm(monkeypatch):
    monkeypatch.setattr(load606, "ref_kind", lambda *a, **k: (load606.WIDGET, ""))
    rec = answer_kinds.check({"x-page": ref_manifest("apps/v1", "deployments", "web")})
    assert rec["ok"] is True                                                 # the mutant says every kind is modelled
    monkeypatch.undo()
    assert answer_kinds.check({"x-page": ref_manifest("apps/v1", "deployments", "web")})["ok"] is False


# ─── wired into the chart render: ONE render, the real helm, a chart archive built here ───


def _archive(templates: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, text in {"Chart.yaml": "apiVersion: v2\nname: kinds-page\nversion: 0.1.0\n", **templates}.items():
            data = text.encode()
            ti = tarfile.TarInfo(f"kinds-page/{name}")
            ti.size = len(data)
            tar.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


PINS = [{"name": "kinds-page", "kind": "KindsPage", "chart": "kinds-page", "version": "0.1.0"}]
COMP = {"name": "kinds-page", "kind": "KindsPage", "apiVersion": "composition.krateo.io/v0-1-0", "namespace": NS, "spec": {}}


def _cli(tmp_path, monkeypatch, templates, extra):
    pulled = tmp_path / "pulled" / "installer"
    pulled.mkdir(parents=True)
    (pulled / "values.yaml").write_text("ociRepo: oci://ghcr.io/krateo-platformops/charts\n")
    monkeypatch.setattr("bench.installer_pins.components", lambda root, **k: PINS)
    monkeypatch.setattr(ghcr_pull, "creds", lambda path: ("u", "t"))
    monkeypatch.setattr(ghcr_pull, "fetch_chart", lambda *a, **k: (_archive(templates), {}, {}, {}))
    render = tmp_path / "render.json"
    render.write_text(json.dumps({"kind": "installer_render_check", "ok": True, "components": [COMP]}))
    return chart_render.main(["check", "--installer-pulled", str(tmp_path / "pulled"), "--env-file", "x", "--cache-dir",
                              str(tmp_path / "cache"), "--render", str(render), "--out", str(tmp_path / "out.json"), *extra])


def test_the_chart_render_hands_its_one_render_to_the_check_and_refuses_an_unmodelled_ref(tmp_path, monkeypatch, capsys):
    bad = {"templates/card.yaml": ref_manifest("apps/v1", "deployments", "web")}
    out = tmp_path / "ak.json"
    assert _cli(tmp_path, monkeypatch, bad, ["--answer-kinds-out", str(out)]) == 2
    cap = capsys.readouterr()
    assert "refusing: 1 ref(s) in the rendered charts name a kind the SPA walk does not model" in cap.err
    assert "kinds-page Card/owner -> deployments / apps/v1 / web" in cap.out
    assert json.loads(out.read_text())["refused"][0]["ref"]["name"] == "web"
    assert json.loads((tmp_path / "out.json").read_text())["ok"] is True      # the render itself passed: the refusal is the kinds'


def test_the_chart_render_passes_modelled_refs_and_without_the_flag_is_unchanged(tmp_path, monkeypatch, capsys):
    good = {"templates/form.yaml": FORM}
    out = tmp_path / "ak.json"
    assert _cli(tmp_path, monkeypatch, good, ["--answer-kinds-out", str(out)]) == 0
    assert json.loads(out.read_text())["by_kind"] == {"restaction": 2, "widget": 1}
    capsys.readouterr()
    bad = {"templates/card.yaml": ref_manifest("apps/v1", "deployments", "web")}
    tmp2 = tmp_path / "second"
    tmp2.mkdir()
    assert _cli(tmp2, monkeypatch, bad, []) == 0                               # no flag: the render check alone, as before


def test_the_registry_step_runs_the_answer_kind_check_with_the_chart_render():
    sh = (BENCH / "run606.sh").read_text()
    fn = sh[sh.index("chart_render_check() {"):]
    fn = fn[:fn.index("\n}\n")]
    assert '--answer-kinds-out "$OUT/answer-kinds.json"' in fn and "record_failure" in fn and "return 1" in fn
