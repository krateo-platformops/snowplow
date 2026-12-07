"""The SPA walk classifies every answer by KIND (run 35e: the in-cluster preflight died on a RESTAction whose status is a
list, `AttributeError: 'list' object has no attribute 'get'`, and the run said only "failed without a result").

The contract (cited in bench/load606.py): a /call ref names a widget (group widgets.templates.krateo.io; its status is an
OBJECT; children come from status.resourcesRefs) or a RESTAction (templates.krateo.io; its status is whatever the filter
outputs, a list for a form-options RESTAction, null when the filter yields nothing; no children). Anything else, or an
answer that disagrees with its ref, is REFUSED naming the ref (resource / apiVersion / name, never an identity).

The shapes below are reduced from the pinned portal 1.8.270 charts: dashboard-pin-options (`[{label, value,
description}]`), form-options-namespaces (`[{label, value}]`), and a RESTAction whose filter yields nothing (null).
"""

from __future__ import annotations

import concurrent.futures as cf
import io
import json
import re
import sys
import types
from pathlib import Path

import pytest

from bench import load606
from tests import test_navmodel as nm
from tests.test_navmodel import INIT, NS, PORTAL, Fake, P, W

WIDGETS = "widgets.templates.krateo.io/v1beta1"
RA_API = "templates.krateo.io/v1"


def RA(name):
    return (f"/call?apiVersion=templates.krateo.io%2Fv1&name={name}&namespace={NS}&resource=restactions")


def ra_doc(name, status):
    return {"apiVersion": RA_API, "kind": "RESTAction", "metadata": {"name": name, "namespace": NS}, "status": status}


PIN_OPTIONS = [{"label": "alpha", "value": "Widget/ns-a/alpha", "description": "Widget · ns-a"}]
NS_OPTIONS = [{"label": "ns-a", "value": "ns-a"}, {"label": "ns-b", "value": "ns-b"}]

FORM_REFS = {"pin-options": RA("dashboard-pin-options"), "namespace-options": RA("form-options-namespaces"),
             "empty-options": RA("filter-yields-nothing")}


def tree_with_restactions():
    """test_navmodel's fake portal, its dashboard page carrying a Form whose resourcesRefs are RESTActions."""
    tree = dict(nm.TREE)
    page = P("flexes", "page-dashboard")
    base = tree[page]
    refs = {i["id"]: i["path"] for i in base["status"]["resourcesRefs"]["items"]}
    refs["customize"] = P("forms", "dashboard-customize")
    tree[page] = W("Flex", refs, base["status"]["widgetData"])
    tree[P("forms", "dashboard-customize")] = W("Form", FORM_REFS)
    tree[FORM_REFS["pin-options"]] = ra_doc("dashboard-pin-options", PIN_OPTIONS)
    tree[FORM_REFS["namespace-options"]] = ra_doc("form-options-namespaces", NS_OPTIONS)
    tree[FORM_REFS["empty-options"]] = ra_doc("filter-yields-nothing", None)
    return tree


def closure(client, root=INIT):
    with cf.ThreadPoolExecutor(4) as pool:
        return load606.walk_closure(client, "t", root, pool=pool, max_depth=12, max_calls=5000)


# ─── the real shapes: a list or null RESTAction answer is an answer, with no children ───


def test_the_closure_walk_meets_list_and_null_restactions_and_refuses_nothing():
    r = closure(Fake(tree_with_restactions()))
    assert r.refusals == [] and "refused" not in r.kinds
    assert r.kinds["restaction"] == 3 and r.kinds["widget"] >= 10
    assert [(x["resource"], x["name"]) for x in r.restactions] == [
        ("restactions", "dashboard-pin-options"), ("restactions", "filter-yields-nothing"),
        ("restactions", "form-options-namespaces")]
    assert all(x["apiVersion"] == "templates.krateo.io/v1" for x in r.restactions)


def test_a_restaction_answer_has_no_children_whatever_its_status():
    # a filter that outputs a list of objects that LOOK like refs is data, never a widget's resourcesRefs
    looks_like_refs = ra_doc("x", [{"resourcesRefs": {"items": [{"path": "/call?apiVersion=widgets.templates.krateo.io"
                                                                          "%2Fv1beta1&name=nope", "allowed": True}]}}])
    for status in (PIN_OPTIONS, None, "text", 3, {"resourcesRefs": {"items": looks_like_refs["status"]}}):
        doc = ra_doc("x", status)
        assert load606.extract_refs(doc) == [] and load606._allowed_ref_paths(doc) == {}
        assert load606.eager_refs(doc) == [] and load606.menu_routes(doc, NS) == []
        assert load606.classify_answer(doc, RA("x")).kind == "restaction"


def test_the_preflight_records_the_kinds_and_every_restaction_it_met():
    res = load606.preflight(Fake(tree_with_restactions()), "t", PORTAL, full_walk=True)
    assert res["ok"] is True and res["refused"] == []
    fw = res["full_walk_report_only"]
    assert fw["answer_kinds"]["restaction"] == 3 and fw["answer_kinds"]["widget"] >= 10
    assert {x["name"] for x in fw["restactions"]} == {"dashboard-pin-options", "form-options-namespaces",
                                                      "filter-yields-nothing"}
    assert all(set(x) == {"apiVersion", "resource", "name"} for x in fw["restactions"])   # no namespace, no identity


# ─── every other kind is a refusal that names the ref ───


def ref_walk(path, doc):
    return closure(Fake({INIT: W("Layout", {"r": path}), path: doc}))


@pytest.mark.parametrize("doc, why", [
    # a widget whose status is not an object (the exact shape that crashed run 35e, on a widget this time)
    (W("Form", {}) | {"status": PIN_OPTIONS}, "status that is a JSON array, not an object"),
    (W("Form", {}) | {"status": None}, "status that is a JSON null, not an object"),
    (W("Form", {}) | {"status": "resolve failed"}, "status that is a JSON string, not an object"),
    # the answer is not an object at all
    (PIN_OPTIONS, "the answer is a JSON array, not an object"),
    # a kind nothing models
    ({"apiVersion": "apps/v1", "kind": "Deployment", "status": {}}, "'Deployment' of 'apps/v1', a kind this walk does not model"),
    # the answer disagrees with its ref
    (ra_doc("x", PIN_OPTIONS), "the ref names a widget but the answer is a restaction"),
])
def test_a_widget_ref_answered_with_an_unmodelled_or_disagreeing_kind_is_refused_naming_the_ref(doc, why):
    r = ref_walk(P("forms", "f1"), doc)
    assert [x["ref"] for x in r.refusals] == [{"apiVersion": "widgets.templates.krateo.io/v1beta1",
                                              "resource": "forms", "name": "f1"}]
    assert why in r.refusals[0]["why"] and r.kinds["refused"] == 1 and r.errors == 1
    assert r.samples and "forms/widgets.templates.krateo.io/v1beta1/f1" in r.samples[0]


def test_a_restaction_ref_answered_with_a_widget_is_a_disagreement():
    r = ref_walk(RA("x"), W("Form", {}))
    assert r.refusals[0]["ref"] == {"apiVersion": "templates.krateo.io/v1", "resource": "restactions", "name": "x"}
    assert "the ref names a restaction but the answer is a widget" in r.refusals[0]["why"]


def test_a_ref_that_names_no_modelled_kind_is_refused_by_its_resource_apiversion_and_name():
    path = f"/call?apiVersion=apps%2Fv1&name=web&namespace={NS}&resource=deployments"
    r = ref_walk(path, {"apiVersion": "apps/v1", "kind": "Deployment"})
    assert r.refusals[0]["ref"] == {"apiVersion": "apps/v1", "resource": "deployments", "name": "web"}
    assert "a kind this walk does not model" in r.refusals[0]["why"]
    # never a namespace or a query extra in the record
    assert NS not in json.dumps(r.refusals) and "namespace" not in json.dumps(r.refusals)


def test_the_preflight_refuses_the_run_on_an_unmodelled_answer_once_per_ref_and_names_it():
    tree = tree_with_restactions()
    tree[FORM_REFS["pin-options"]] = W("Form", {})        # the RESTAction ref answered by a widget
    res = load606.preflight(Fake(tree), "t", PORTAL, full_walk=True)
    # the RESTAction ref is answered by a widget: disagreement, named
    bad = [x for x in res["refused"] if x.get("answer_kind_refusal")]
    assert res["ok"] is False and len(bad) == 1
    assert bad[0]["ref"] == {"apiVersion": "templates.krateo.io/v1", "resource": "restactions",
                             "name": "dashboard-pin-options"}
    assert "the ref names a restaction but the answer is a widget" in bad[0]["body"]


def test_a_list_read_is_its_own_kind_with_no_children():
    assert load606.classify_answer({"items": []}, "/list?category=builders&ns=krateo-system").kind == "list"


# ─── no site reads a status without the classifier ───


def test_every_site_that_read_a_status_survives_a_non_widget_answer():
    for doc in (PIN_OPTIONS, None, "x", {"status": PIN_OPTIONS}, ra_doc("x", PIN_OPTIONS), {"kind": "Menu", "status": []}):
        assert load606.extract_refs(doc) == []
        assert load606._allowed_ref_paths(doc) == {}
        assert load606.eager_refs(doc) == []
        assert load606.menu_routes(doc, NS) == []
    shell = types.SimpleNamespace(docs={"/m": {"kind": "Menu", "apiVersion": WIDGETS, "status": PIN_OPTIONS}})
    ev = load606.menu_evidence(Fake(), "t", shell, [])
    assert ev["found"] is True and ev["items"] == 0 and ev["resources_refs"] == 0


def test_no_load606_site_reads_status_off_a_walked_doc_outside_the_classifier():
    src = Path(load606.__file__).read_text()
    walked = ("classify_answer", "widget_status")
    # the five sites that used to read the status of a walked answer
    for fn in ("extract_refs", "_allowed_ref_paths", "eager_refs", "menu_routes", "menu_evidence"):
        body = src.split(f"def {fn}(", 1)[1].split("\ndef ", 1)[0]
        assert 'doc.get("status")' not in body and 'menu_doc or {}' not in body, fn
        assert any(w in body for w in walked), fn


# ─── the mutant: the unconditional .get that crashed run 35e must make these scenarios go red ───


def _mutant_module(old: str, new: str) -> types.ModuleType:
    src = Path(load606.__file__).read_text()
    assert src.count(old) == 1, "the mutation site moved: update this test with it"
    mod = types.ModuleType("load606_mutant")
    mod.__file__ = load606.__file__
    sys.modules["load606_mutant"] = mod
    try:
        exec(compile(src.replace(old, new), load606.__file__, "exec"), mod.__dict__)    # noqa: S102 - the test's own source
    finally:
        sys.modules.pop("load606_mutant", None)
    return mod


OLD_ITEMS = ('''    items = ((classify_answer(doc).widget_status.get("resourcesRefs") or {})
             .get("items") or [])
    out = []''')
NEW_ITEMS = ('''    items = (((doc.get("status") or {}).get("resourcesRefs") or {})
             .get("items") or [])
    out = []''')


def test_the_mutant_with_the_unconditional_get_crashes_on_the_real_shape_and_the_real_code_does_not():
    mutant = _mutant_module(OLD_ITEMS, NEW_ITEMS)
    doc = ra_doc("dashboard-pin-options", PIN_OPTIONS)
    assert load606.extract_refs(doc) == []
    with pytest.raises(AttributeError, match="'list' object has no attribute 'get'"):
        mutant.extract_refs(doc)


def test_the_mutant_that_treats_an_unmodelled_answer_as_a_leaf_is_caught_by_the_refusal_scenarios():
    mutant = _mutant_module('                if ans.kind == REFUSED:', '                if False:')
    with cf.ThreadPoolExecutor(2) as pool:
        r = mutant.walk(Fake({INIT: W("Layout", {"r": P("forms", "f1")}), P("forms", "f1"): PIN_OPTIONS}), "t", [INIT],
                        pool=pool, children=mutant.extract_refs)
    assert r.refusals == [] and r.errors == 0           # the mutant says "no problem": the real walk refuses (above)
    real = ref_walk(P("forms", "f1"), PIN_OPTIONS)
    assert len(real.refusals) == 1


# ─── the Job always writes ONE result line ───


class _Args:
    snowplow_url, authn_url, user, password = "http://x", "http://y", "u", "p"
    full_walk, debug_user, expect_family = True, None, []
    init, frontend_ns, builders_ns = INIT, "krateo-system", "krateo-system"


def _run_cmd(monkeypatch, capsys, **patches):
    monkeypatch.setattr(load606, "login", lambda *a, **k: "tok")
    monkeypatch.setattr(load606, "HttpClient", lambda url: Fake())
    monkeypatch.setattr(load606, "_portal_from_args", lambda a: PORTAL)
    for k, v in patches.items():
        monkeypatch.setattr(load606, k, v)
    rc = load606._cmd_preflight(_Args())
    out = capsys.readouterr()
    return rc, [ln for ln in out.out.splitlines() if ln.strip()], out.err


def test_a_forced_exception_inside_the_walk_writes_exactly_one_result_line_and_exits_nonzero(monkeypatch, capsys):
    def boom(*a, **k):
        raise RuntimeError('token for user carol expired: body {"status": [1, 2]}')

    rc, lines, err = _run_cmd(monkeypatch, capsys, walk=boom)
    assert rc == 2 and len(lines) == 1
    rec = json.loads(lines[0])
    assert rec["kind"] == "preflight" and rec["ok"] is False and rec["unexpected_exception"] is True
    body = rec["refused"][0]["body"]
    assert body.startswith("the preflight raised RuntimeError: ")
    assert re.search(r"\(at [\w.]+\.py:\d+\)$", body)           # the raising frame's file:line
    assert "carol" not in body                                   # through the bench's one identity redaction
    assert "preflight FAILED: RuntimeError at " in err


def test_the_ok_path_still_writes_exactly_one_result_line(monkeypatch, capsys):
    rc, lines, _ = _run_cmd(monkeypatch, capsys)
    assert rc == 0 and len(lines) == 1 and json.loads(lines[0])["ok"] is True


def test_a_login_failure_is_still_one_line(monkeypatch, capsys):
    def nologin(*a, **k):
        raise OSError("refused")
    monkeypatch.setattr(load606, "login", nologin)
    monkeypatch.setattr(load606, "HttpClient", lambda url: Fake())
    rc = load606._cmd_preflight(_Args())
    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.strip()]
    assert rc == 2 and len(lines) == 1 and json.loads(lines[0])["refused"][0]["path"] == "/basic/login"


def test_a_widget_with_a_null_or_scalar_status_is_refused_and_the_refusal_names_the_ref():
    """snowplow writes a widget's status only as an object (resolve.go SetNestedField "status", ..): null or a scalar is off-contract."""
    for bad in (None, "text", 3, []):
        r = ref_walk(P("forms", "f1"), W("Form", {}) | {"status": bad})
        assert r.kinds["refused"] == 1 and r.errors == 1
        assert "forms/f1" in r.refusals[0]["why"] and "not an object" in r.refusals[0]["why"]


def test_the_exception_message_in_the_result_line_is_cut_to_a_fixed_length_after_redaction(monkeypatch, capsys):
    def boom(*a, **k):
        raise RuntimeError("X" * 5000 + " tail-of-a-body")

    rc, lines, _ = _run_cmd(monkeypatch, capsys, walk=boom)
    body = json.loads(lines[0])["refused"][0]["body"]
    cap = load606.PREFLIGHT_EXC_MSG_MAX
    assert rc == 2 and len(lines) == 1 and "tail-of-a-body" not in body
    assert "X" * cap in body and "X" * (cap + 1) not in body
