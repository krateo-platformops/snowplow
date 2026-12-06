"""The preflight probes exactly what a pod pulls (#1762).

A rehearsal against the real pinned charts was refused with `HTTP 404` on `ghcr.io/krateo-agentiko/kagent-tools:0.10.1`:
kagent 0.1.27's values name its toolImage by repository only, its template pulls it BY DIGEST, and the preflight
had added the chart's appVersion as a tag, a reference no pod pulls. The rule, generic (no chart or image name):

  - the rendered pod images are authoritative;
  - a values reference that is only a GUESS (no tag and no digest in the values: the appVersion filled in) is not
    probed when the render names the same repository;
  - an explicit tag or digest in the values is always probed;
  - a guess whose repository the render never names stays probed (an image a controller starts at run time, which
    no pod spec shows: fail closed).

The fixture chart `render-authority` (tests/conftest.py) has one value of each shape.
"""

from __future__ import annotations

import json

import pytest

from bench import ghcr_pull
from tests.conftest import FAKE_GHCR_TOKEN, FAKE_GHCR_USER
from tests.test_ghcr_pull import AGW, HELM, _installer

VERSION = "0.1.0"
TOOL = "ghcr.io/krateo-agentiko/tool-by-digest"
PINNED = "ghcr.io/krateo-agentiko/tool-pinned"
RUNTIME = "ghcr.io/krateo-agentiko/runtime-injected"


def _images():
    r = ghcr_pull.chart_images(AGW, "render-authority", VERSION, FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] is None and r["render_error"] is None, r
    return r["images"]


def test_a_repository_only_value_the_render_pulls_by_digest_is_not_probed_with_a_guessed_tag():
    imgs = _images()
    assert f"{TOOL}@sha256:" + "f" * 64 in imgs                       # what the pod pulls
    assert f"{TOOL}:{VERSION}" not in imgs                            # the appVersion guess no pod pulls


def test_a_repository_only_value_no_pod_names_is_still_probed_with_its_guessed_tag():
    assert f"{RUNTIME}:{VERSION}" in _images()                         # fail closed: a controller starts it


def test_an_explicit_tag_in_the_values_is_always_probed_even_when_the_render_names_the_repository():
    imgs = _images()
    assert f"{PINNED}:1.2.3" in imgs and f"{PINNED}@sha256:" + "e" * 64 in imgs


def test_the_preflight_probes_the_rendered_digest_and_not_the_guess(tmp_path, capsys):
    rc = ghcr_pull.main(_installer(tmp_path, charts=(("render-authority", VERSION),)))
    assert rc == 0, capsys.readouterr().err[-1500:]
    probed = {i["image"] for i in json.loads((tmp_path / "pf.json").read_text())["images"]}
    assert f"{TOOL}@sha256:" + "f" * 64 in probed and f"{TOOL}:{VERSION}" not in probed
    assert f"{RUNTIME}:{VERSION}" in probed and f"{PINNED}:1.2.3" in probed


def test_a_chart_that_cannot_render_keeps_every_guess_probed(monkeypatch):
    """Nothing to compare against: the guesses stay (the render error is reported on its own)."""
    def fail(*a, **k):
        raise ghcr_pull._Refused("helm template failed: no render here")
    monkeypatch.setattr(ghcr_pull, "render", fail)
    r = ghcr_pull.chart_images(AGW, "render-authority", VERSION, FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["render_error"] and f"{TOOL}:{VERSION}" in r["images"] and f"{RUNTIME}:{VERSION}" in r["images"]


@pytest.mark.parametrize("values,guessed", [
    ({"a": {"image": {"repository": "ghcr.io/x/y"}}}, {"ghcr.io/x/y:7"}),                       # no tag, no digest
    ({"a": {"image": {"repository": "ghcr.io/x/y", "tag": "1"}}}, set()),                       # explicit tag
    ({"a": {"image": {"repository": "ghcr.io/x/y", "digest": "sha256:" + "a" * 64}}}, set()),   # explicit digest
    ({"a": {"image": "ghcr.io/x/y"}}, set()),                                                   # a string: :latest, not a guess
    ({"env": [{"name": "GO_IMAGE_REPOSITORY", "value": "x/adk"}, {"name": "GO_IMAGE_REGISTRY", "value": "ghcr.io"}]},
     {"ghcr.io/x/adk:7"}),                                                                      # parts, no tag
])
def test_which_values_references_are_only_a_guess(values, guessed):
    explicit, guess = ghcr_pull.values_images(values, "7")
    assert guess == guessed and not (explicit & guess)
    assert sorted(explicit | guess) == ghcr_pull.images_in_values(values, "7")


def test_the_repository_of_a_reference_drops_its_tag_and_digest_not_a_registry_port():
    assert ghcr_pull.repository_of("ghcr.io/a/b:1") == "ghcr.io/a/b"
    assert ghcr_pull.repository_of("ghcr.io/a/b@sha256:" + "a" * 64) == "ghcr.io/a/b"
    assert ghcr_pull.repository_of("ghcr.io/a/b:1@sha256:" + "a" * 64) == "ghcr.io/a/b"
    assert ghcr_pull.repository_of("localhost:5000/a/b:1") == "localhost:5000/a/b"


def test_a_render_that_fails_still_refuses_the_run_on_its_own(monkeypatch, tmp_path, capsys):
    """Keeping every guess probed when the render fails is not what stops the run: the render failure itself
    refuses it (every component the install runs must render with the values the run installs with)."""
    monkeypatch.setenv("FAKE_HELM_TEMPLATE_FAIL", "render-authority")
    rc = ghcr_pull.main(_installer(tmp_path, charts=(("render-authority", VERSION),)))
    err = capsys.readouterr().err
    head = next(ln for ln in err.splitlines() if ln.startswith("refusing: "))
    assert rc == ghcr_pull.EXIT_UNRENDERED, err[-1500:]
    assert "cannot be rendered with the values the run installs with" in head and "component render-authority" in head
    assert "component render-authority" in head and "it cannot be rendered with the values the run installs with" in head
