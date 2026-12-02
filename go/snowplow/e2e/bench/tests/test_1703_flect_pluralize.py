"""#1703 review: compositionResource is the plural the composition CRD carries, strings.ToLower(flect.Pluralize(Kind)) (plumbing
crdgen/transpile.go:1055). bench/flect_pluralize.py ports flect v1.0.3's algorithm; the golden is flect's own output for the same words."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from bench import chart_render, flect_pluralize
from tests import installer_archives as ia

GOLD = json.loads((Path(__file__).resolve().parent / "fixtures" / "plurals" / "flect_v1.0.3_golden.json").read_text())["pluralize"]


def test_the_port_gives_flects_own_plural_for_every_word_of_the_golden():
    assert len(GOLD) > 500
    wrong = {w: (flect_pluralize.pluralize(w), p) for w, p in GOLD.items() if flect_pluralize.pluralize(w) != p}
    assert not wrong, f"{len(wrong)} of {len(GOLD)} differ (port, flect): {dict(list(wrong.items())[:10])}"


def test_every_kind_of_the_installers_pins_has_the_same_crd_plural_as_flect(tmp_path_factory):
    from bench import installer_pins
    d = ia.pull(tmp_path_factory.mktemp("inst-kinds"), ia.RECORDED)
    kinds = {c["kind"] for c in installer_pins.components(str(d / "installer")) if c.get("kind")}
    assert len(kinds) > 60, "the pins hold too few kinds: the guard reads nothing"
    assert [k for k in kinds if k not in GOLD] == [], "a pin kind is missing from the golden: regenerate it (tests/fixtures/plurals)"
    assert {k: (flect_pluralize.crd_plural(k), GOLD[k].lower()) for k in kinds if flect_pluralize.crd_plural(k) != GOLD[k].lower()} == {}


def test_kind_lower_plus_s_is_not_the_rule_and_the_ports_is():
    for kind, plural in (("Agentiko", "agentikoes"), ("KrateoSseProxy", "krateosseproxies"), ("ModelConfigs", "modelconfigs"),
                         ("KrateoObservability", "krateoobservabilities"), ("AgentgatewayPolicies", "agentgatewaypolicies"),
                         ("BuilderGate", "buildergates")):
        assert chart_render.composition_plural(kind) == plural == flect_pluralize.crd_plural(kind)
        assert plural != kind.lower() + "s" or kind == "BuilderGate"


def test_the_composition_resource_global_follows_the_rule_for_a_kind_no_table_knows():
    comp = {"name": "x", "namespace": "n", "kind": "NextPinsThing", "apiVersion": "composition.krateo.io/v1-0-0"}
    assert chart_render.injected_globals(comp)["compositionResource"] == "nextpinsthings"
    comp["kind"] = "NextPinsPolicy"
    assert chart_render.injected_globals(comp)["compositionResource"] == "nextpinspolicies"


def test_mutant_kind_lower_plus_s_fails_the_golden(monkeypatch):
    monkeypatch.setattr(flect_pluralize, "pluralize", lambda k: k + "s")
    assert chart_render.composition_plural("Agentiko") != "agentikoes"
    with pytest.raises(AssertionError):
        test_the_port_gives_flects_own_plural_for_every_word_of_the_golden()
