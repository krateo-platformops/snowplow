"""Run 35 died at the platform step, both arms: 7 kagent agent pods (authn-agent, clickstack-agent,
core-provider-agent, incident-agent, installer-agent, nightly-review-agent, snowplow-agent) sat in
ImagePullBackOff on ghcr.io/krateo-agentiko/golang-adk:v0.10.1-krateo.3, the events saying
`FailedToRetrieveImagePullSecret ... (krateo-registry-image-pull)` and then an anonymous 401.

Two gaps, both held here, each with its falsifier:
  - FIDELITY: the bench set registryAuth.imagePullSecretName to a Secret of its own
    (bench-ghcr-image-pull). 057's is empty, so the installer derives krateo-registry-image-pull from
    registryAuth, which is the name the kagent chart's own values give every agent pod. The values now
    carry 057's registryAuth field for field (bench/installer_registry_auth.py), and the bench creates
    only the token Secret, as 057 has it.
  - COVERAGE: the registry preflight never saw golang-adk: no pod spec names it, kagent's controller starts
    it from a ConfigMap (GO_IMAGE_REGISTRY / _REPOSITORY / _TAG) and a chart value
    (controller.goAgentImage). It now reads an image named in parts, and refuses a chart that names an
    image-pull Secret nothing on the install creates.
"""

from __future__ import annotations

import json
import os

import pytest
import yaml

from bench import ghcr_pull, installer_features, installer_registry_auth as ira, installer_values
from tests.conftest import FAKE_GHCR_USER
from tests.test_ghcr_pull import GOOD, _installer

DERIVED = "krateo-registry-image-pull"
GOLANG_ADK = "ghcr.io/krateo-agentiko/golang-adk:v0.10.1-krateo.3"
BENCH_OWN = "bench-ghcr-image-pull"          # the name run 35's bench gave the Secret it created
HELPER = ('{{- define "inst.imagePullSecretName" -}}\n'
          '{{- .Values.registryAuth.imagePullSecretName | default "krateo-registry-image-pull" -}}\n{{- end -}}\n')


def _kagent(tmp_path, pull_name="", helper=HELPER, token=GOOD):
    """The preflight's argv for an installer whose one pin is kagent 0.1.27 (the fake registry serves it in the
    shape of the real chart's render: the controller ConfigMap), and registryAuth as 057 has it, except for
    `pull_name` (registryAuth.imagePullSecretName). `helper`: the installer's inst.imagePullSecretName."""
    argv = _installer(tmp_path, charts=(("kagent", "0.1.27"),))
    tpl = tmp_path / "installer" / "templates" / "_helpers.tpl"
    tpl.write_text(tpl.read_text() + helper)
    ra = ira.load()["registry_auth"]
    values = tmp_path / "v.yaml"
    values.write_text(yaml.safe_dump({"features": {}, "registryAuth": {**ra, "imagePullSecretName": pull_name}}))
    (tmp_path / "ghcr-pull.env").write_text(token)
    return argv


# ─── the preflight sees what a controller starts, and the Secret its pods will name ─────────────────

def test_the_agent_image_a_controller_starts_is_preflighted_and_its_pull_secret_is_the_derived_one(tmp_path, capsys):
    """Run 35's shape: the default pull-secret name (imagePullSecretName empty), and an agent image no pod spec
    names, only kagent's controller ConfigMap and its values (in parts). It is resolved with the token, and the
    Secret its pods are given is the one the installer derives."""
    rc = ghcr_pull.main(_kagent(tmp_path))
    err = capsys.readouterr().err
    assert rc == 0, err[-2000:]
    pf = json.loads((tmp_path / "pf.json").read_text())
    adk = [i for i in pf["images"] if i["image"] == GOLANG_ADK]
    assert adk and adk[0]["charts"] == ["kagent"] and adk[0]["error"] is None, pf["images"]
    kagent = next(c for c in pf["charts"] if c["chart"].endswith("/kagent"))
    assert kagent["pull_secrets"] == [DERIVED] and kagent["error"] is None
    assert pf["pull_secrets_created"] == [DERIVED]


def test_run35s_own_secret_name_leaves_the_pull_secret_the_pods_name_dangling(tmp_path, capsys):
    """The bench of run 35: imagePullSecretName bench-ghcr-image-pull. The installer derives nothing, the bench's
    Secret has another name than the one kagent gives every agent pod: refused, naming the Secret."""
    rc = ghcr_pull.main(_kagent(tmp_path, pull_name=BENCH_OWN))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED, err[-2000:]
    head = next(ln for ln in err.splitlines() if ln.startswith("refusing: "))
    assert DERIVED in head and "nothing on this install creates" in head and BENCH_OWN in head, head


def test_an_agent_image_the_token_cannot_pull_is_refused_before_up(tmp_path, capsys):
    """The runtime image is checked like every other: a token the registry denies it is refused here."""
    rc = ghcr_pull.main(_kagent(tmp_path, token=GOOD.replace(GOOD.split("GHCR_PULL_TOKEN=")[1].strip(), "imgscope403")))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED, err[-2000:]
    assert "golang-adk" in next(ln for ln in err.splitlines() if ln.startswith("refusing: "))


def test_an_installer_that_does_not_name_its_derived_secret_cannot_vouch_for_one(tmp_path, capsys):
    rc = ghcr_pull.main(_kagent(tmp_path, helper=""))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED, err[-2000:]
    head = next(ln for ln in err.splitlines() if ln.startswith("refusing: "))
    assert "does not define inst.imagePullSecretName" in head and DERIVED in head


def test_a_secret_the_chart_renders_itself_is_not_dangling():
    docs = [{"kind": "Secret", "metadata": {"name": "own-pull"}},
            {"kind": "Deployment", "spec": {"template": {"spec": {"imagePullSecrets": [{"name": "own-pull"},
                                                                                       {"name": DERIVED}],
                                                                   "containers": []}}}}]
    assert ghcr_pull.pull_secret_refs(docs) == [DERIVED, "own-pull"]
    assert ghcr_pull.rendered_secrets(docs) == {"own-pull"}


# ─── the extraction (the mutant: without it the preflight never sees the image) ──────────────────────

def test_an_image_named_in_parts_is_found_wherever_the_manifests_spell_it():
    cm = {"kind": "ConfigMap", "data": {"GO_IMAGE_REGISTRY": "ghcr.io", "GO_IMAGE_REPOSITORY": "krateo-agentiko/golang-adk",
                                        "GO_IMAGE_TAG": "v0.10.1-krateo.3", "IMAGE_PULL_SECRET": DERIVED,
                                        "SKILLS_INIT_IMAGE_REPOSITORY": "kagent-dev/kagent/skills-init",
                                        "SKILLS_INIT_IMAGE_REGISTRY": "cr.kagent.dev", "SKILLS_INIT_IMAGE_TAG": "0.10.1"}}
    cr = {"kind": "Kagent", "spec": {"goAgentImage": {"registry": "ghcr.io", "repository": "krateo-agentiko/golang-adk",
                                                       "digest": "sha256:" + "ab" * 32}}}
    assert ghcr_pull.images_in_manifests([cm]) == sorted([GOLANG_ADK, "cr.kagent.dev/kagent-dev/kagent/skills-init:0.10.1"])
    assert ghcr_pull.images_in_manifests([cr]) == ["ghcr.io/krateo-agentiko/golang-adk@sha256:" + "ab" * 32]
    # values.yaml: the chart's own default for it, under a key that ends in `image`
    assert ghcr_pull.images_in_values({"controller": {"goAgentImage": cm_values()}}, "0") == [GOLANG_ADK]
    # not an image: a map whose key does not end in `image`, a repository with no image key, text that is no part
    assert ghcr_pull.images_in_manifests([{"data": {"REPOSITORY": "x/y", "TAG": "1"}, "repo": {"repository": "x/y"},
                                           "GO_IMAGE_REPOSITORY": 7}]) == []


def cm_values():
    return {"registry": "ghcr.io", "repository": "krateo-agentiko/golang-adk", "tag": "v0.10.1-krateo.3"}


def test_the_pull_secret_references_are_every_form_a_chart_gives_one():
    docs = [{"data": {"IMAGE_PULL_SECRET": DERIVED}},
            {"spec": {"imagePullSecrets": [{"name": "a"}, {"name": ghcr_pull.marker(0)}]}},
            {"spec": {"image": {"pullSecrets": ["b"], "pullSecret": {"name": "c"}}}},
            {"spec": {"unrelated": {"name": "d"}, "secretName": "e"}}]
    assert ghcr_pull.pull_secret_refs(docs) == ["a", "b", "c", DERIVED]


def test_without_the_extraction_the_preflight_never_sees_the_agent_image(monkeypatch, tmp_path, capsys):
    """The mutant, in the suite: image_fields returns nothing, and the preflight passes WITHOUT golang-adk, the
    shape of run 35's preflight (golang-adk 0 times in ghcr-pull-preflight.json). The tests above fail on it."""
    monkeypatch.setattr(ghcr_pull, "image_fields", lambda o, key, default_tag=None: [])
    rc = ghcr_pull.main(_kagent(tmp_path))
    assert rc == 0, capsys.readouterr().err[-2000:]
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert not [i for i in pf["images"] if "golang-adk" in i["image"]]


# ─── fidelity: the bench's registryAuth is 057's ─────────────────────────────────────────────────────

def test_the_record_holds_057s_empty_image_pull_secret_name():
    rec = ira.load()
    assert rec["registry_auth"]["imagePullSecretName"] == ""
    assert rec["registry_auth"]["passwordRef"] == {"key": "token", "name": "krateo-agentiko-pull",
                                                   "namespace": installer_values.KRATEO_NAMESPACE}
    assert rec["registry_auth"]["enabled"] is True and rec["registry_auth"]["registries"] == []


def test_the_values_write_the_record_and_never_a_secret_of_the_benchs_own():
    text = installer_values.document("1.12.90")
    assert BENCH_OWN not in text
    assert yaml.safe_load(text)["registryAuth"] == {**ira.load()["registry_auth"]}
    assert yaml.safe_load(text)["registryAuth"]["imagePullSecretName"] == ""
    assert "username" not in yaml.safe_load(text)["registryAuth"]


def test_a_changed_record_changes_the_values():
    rec = ira.load()
    rec["registry_auth"] = {**rec["registry_auth"], "imagePullSecretName": "their-own"}
    assert "imagePullSecretName: \"their-own\"" in ira.values_block(rec)


def _listed(ra, version="v0-3-754"):
    return {"items": [{"apiVersion": f"composition.krateo.io/{version}", "kind": "Installer",
                       "spec": {"registryAuth": ra, "features": {}}}]}


READ = {"enabled": True, "username": "some-account-7f3a", "imagePullSecretName": "", "insecureSkipVerifyTLS": False,
        "passwordRef": {"name": "krateo-agentiko-pull", "namespace": "krateo-system", "key": "token"},
        "registries": []}


def test_the_recorder_keeps_every_field_but_the_username():
    rec = ira.record(_listed(READ), "2026-12-05")
    assert rec["registry_auth"] == ira.load()["registry_auth"]
    assert "some-account-7f3a" not in json.dumps(rec) and "username" not in rec["registry_auth"]
    assert rec["read"]["installer_version"] == "0.3.754"


def test_a_reading_without_the_image_pull_secret_name_is_refused_not_defaulted():
    ra = {k: v for k, v in READ.items() if k != "imagePullSecretName"}
    with pytest.raises(ira.Refused, match="imagePullSecretName is absent"):
        ira.record(_listed(ra), "2026-12-05")


def test_drift_names_a_057_that_moved_its_image_pull_secret_name():
    assert ira.drift(ira.load(), _listed(READ)) == []
    moved = ira.drift(ira.load(), _listed({**READ, "imagePullSecretName": BENCH_OWN}))
    assert moved == [f'registryAuth.imagePullSecretName: "" in the record, "{BENCH_OWN}" on 057 now']


def test_the_features_recorder_writes_the_registry_auth_record_beside_the_features(tmp_path, monkeypatch, capsys):
    """`record` reads 057's CR once and writes all three records (features, componentValues, registryAuth)."""
    import io
    import sys
    listed = _listed(READ)
    listed["items"][0]["spec"]["features"] = {}
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(listed)))
    seen = {}
    monkeypatch.setattr(installer_features, "record", lambda *a, **k: seen.setdefault("f", {
        "read": {"installer_version": "0.3.754"}, "features": {}, "cr_features": {}, "chart_defaults": {}}))
    from bench import installer_component_values as icv
    from bench import installer_schema_source as iss
    monkeypatch.setattr(iss, "source_schema", lambda *a, **k: ({}, {}))
    monkeypatch.setattr(icv, "record", lambda *a, **k: {"recorded": {}, "not_recorded": {}})
    rc = installer_features.main(["record", "--installer-pulled", str(tmp_path), "--date", "2026-12-05",
                                  "--out", str(tmp_path / "f.json")])
    assert rc == 0, capsys.readouterr().err
    written = json.loads((tmp_path / "installer_registry_auth_057.json").read_text())
    assert written["registry_auth"]["imagePullSecretName"] == "" and "some-account" not in json.dumps(written)


def _chart(tmp_path, props):
    root = tmp_path / "installer"
    root.mkdir()
    (root / "Chart.yaml").write_text("apiVersion: v2\nname: installer\nversion: 0.3.754\n")
    (root / "values.schema.json").write_text(json.dumps({"properties": {"registryAuth": {"properties": props}}}))
    return str(tmp_path)


def test_a_chart_that_cannot_express_a_recorded_field_refuses_the_run(tmp_path):
    full = {k: {} for k in ("enabled", "imagePullSecretName", "insecureSkipVerifyTLS", "passwordRef", "registries")}
    assert ira.check_chart(_chart(tmp_path, full), installer_values.KRATEO_NAMESPACE)
    other = tmp_path / "b"
    other.mkdir()
    with pytest.raises(ira.Refused, match="declares no registryAuth.imagePullSecretName"):
        ira.check_chart(_chart(other, {k: v for k, v in full.items() if k != "imagePullSecretName"}),
                        installer_values.KRATEO_NAMESPACE)


def test_the_token_secret_must_be_created_where_the_record_reads_it(tmp_path):
    full = {k: {} for k in ("enabled", "imagePullSecretName", "insecureSkipVerifyTLS", "passwordRef", "registries")}
    with pytest.raises(ira.Refused, match="creates the token Secret in 'elsewhere'"):
        ira.check_chart(_chart(tmp_path, full), "elsewhere")


def test_the_bench_creates_the_token_secret_and_no_dockerconfigjson_secret():
    here = os.path.dirname(os.path.abspath(__file__))
    sh = open(os.path.join(here, "..", "run606.sh"), encoding="utf-8").read()
    assert "create secret generic krateo-agentiko-pull" in sh
    assert BENCH_OWN not in sh and "dockerconfigjson" not in sh
    assert not hasattr(ghcr_pull, "IMAGE_PULL_SECRET") and not hasattr(ghcr_pull, "dockerconfigjson")


def test_the_username_is_still_the_only_thing_left_to_the_install():
    assert "username" not in yaml.safe_load(installer_values.document("1.12.90"))["registryAuth"]
    assert FAKE_GHCR_USER not in installer_values.document("1.12.90")
