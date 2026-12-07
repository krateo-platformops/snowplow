"""Run 19 died at the platform step: the agentgateway charts the portal's
gateway needs are PRIVATE (oci://ghcr.io/krateo-agentiko/charts), and their
CompositionDefinitions stayed Synced=False on `401 unauthorized`. The bench
now installs with a read-only pull token, exactly as 057 does (installer
registryAuth), from an operator-written file (mode 0600). Without the file
the run is refused before any cloud call. A token that does not resolve the
private charts at their pinned versions is refused before any cluster exists.
The token never reaches argv, a log, the run dir or a diagnostic.

Run 19 attempt 2 died at the platform step too: installer 0.3.468 renders its
derived image-pull Secret only with coreAgents or specialistAgents on, yet
injects its name into agentgateway-policies' private hop pods (ImagePullBackOff
for 43 min). The bench then worked around it with a dockerconfigjson Secret of
its own (bench-ghcr-image-pull) named in registryAuth.imagePullSecretName (the
installer's documented opt-out). Installer 0.3.754 fixed the cause, and run 35
showed the workaround wrong: the kagent chart names the DERIVED Secret
(krateo-registry-image-pull) in its own values, which only an empty
imagePullSecretName makes the installer create. The bench now installs as 057
does (tests/test_pull_secret_fidelity.py): it creates only the token Secret.
The preflight also resolves every ghcr.io image the pinned charts' values and
renders name, and the platform step names an image that cannot be pulled.

The suite never reads the operator's file nor reaches ghcr.io: conftest gives
every run606 a fake file and a fake registry (FAKE_GHCR_*)."""

from __future__ import annotations

import gzip
import json
import os
import re
import subprocess

import pytest
import yaml

from bench import ghcr_pull
from tests.conftest import (FAKE_CHART_BAD_DIGEST, FAKE_CHART_BIG_MANIFEST, FAKE_CHART_BLOB_OVER_SIZE,
                            FAKE_CHART_DRIP, FAKE_CHART_HEADER_DRIP, FAKE_CHART_HOP_UNRENDERED, FAKE_CHART_HTTP_BLOB,
                            FAKE_CHART_DEEP, FAKE_CHART_VALUES, FAKE_GHCR_TOKEN, FAKE_GHCR_USER, fake_bearer)

HELM = os.environ["FAKE_HELM_TEMPLATE_BIN"]
AGW = "oci://ghcr.io/krateo-agentiko/charts"
from tests.test_run606_real_sequence import BENCH_DIR, _calls, harness  # noqa: F401


def _file(tmp_path, text, mode=0o600, name="ghcr-pull.env"):
    f = tmp_path / name
    f.write_text(text)
    f.chmod(mode)
    return f


GOOD = f"GHCR_PULL_USERNAME={FAKE_GHCR_USER}\nGHCR_PULL_TOKEN={FAKE_GHCR_TOKEN}\n"
ONCE = {"no_answer": False, "attempts": 1}          # an image answered at its first attempt (run 25)


# ─── the file: refused before any cloud call ────────────────────────────────

@pytest.mark.parametrize("case,why", [
    ("missing", "does not exist"),
    ("mode", "has mode 0644, not 0600"),
    ("no_token", "lacks GHCR_PULL_TOKEN"),
    ("no_user", "lacks GHCR_PULL_USERNAME"),
    ("empty", "lacks GHCR_PULL_USERNAME and GHCR_PULL_TOKEN"),
])
def test_without_a_usable_token_file_the_run_is_refused_before_any_cloud_call(harness, case, why):  # noqa: F811
    env, state, ambient, tmp = harness
    f = {"missing": lambda: tmp / "nope.env",
         "mode": lambda: _file(tmp, GOOD, 0o644),
         "no_token": lambda: _file(tmp, f"GHCR_PULL_USERNAME={FAKE_GHCR_USER}\n"),
         "no_user": lambda: _file(tmp, f"GHCR_PULL_TOKEN={FAKE_GHCR_TOKEN}\n"),
         "empty": lambda: _file(tmp, "GHCR_PULL_USERNAME=\nGHCR_PULL_TOKEN=\n")}[case]()
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=dict(env, GHCR_PULL_ENV_FILE=str(f)),
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 2
    assert f"refusing: the ghcr pull token: {f} {why}" in p.stderr
    assert "read:packages" in p.stderr and "chmod 600" in p.stderr      # what to create
    assert f"mkdir -p {f.parent} " in p.stderr and "~/.config" not in p.stderr   # where: the override's own dir
    assert "=== step" not in p.stderr and not [c for c in _calls(state) if c["tool"] in ("gcloud", "kubectl")]
    assert FAKE_GHCR_TOKEN not in p.stdout + p.stderr


# ─── the preflight: before any cluster exists ───────────────────────────────

def _leaks():
    """Every form of the credentials a leak could take: the token, the
    username, base64(user:token) (the Basic header), base64(token), and the
    bearer the registry exchanged the token for."""
    import base64
    return {"token": FAKE_GHCR_TOKEN, "username": FAKE_GHCR_USER,
            "basic": base64.b64encode(f"{FAKE_GHCR_USER}:{FAKE_GHCR_TOKEN}".encode()).decode(),
            "b64token": base64.b64encode(FAKE_GHCR_TOKEN.encode()).decode(),
            "bearer": fake_bearer(FAKE_GHCR_TOKEN)}


#: the seam's small bounds (http, blob, render seconds) for the cases that cannot reach the registry
SMALL_BOUNDS = "0.5,0.5,2"


@pytest.mark.parametrize("case,why", [
    ("bad_token", "HTTP 401"),
    ("missing_chart", "agentgateway-controller:9.9.9: HTTP 404"),
    ("scope401", "krateo-agentiko/charts/agentgateway-controller:0.2.0: HTTP 401"),   # #1007 F3: under-scoped
    ("scope403", "krateo-agentiko/charts/agentgateway-controller:0.2.0: HTTP 403"),
    # #1771: a registry this host cannot reach is no answer, asked again within the bound (the test seam
    # BENCH_TEST_REGISTRY_BOUNDS makes that bound small: nothing else sets it): neither the token's fault nor a pin's
    ("network", "registry unreachable from this host: Connection refused"),
    ("noname", "registry unreachable from this host: name resolution failed"),
    ("http", "is not https: the token is never sent in clear text"),                 # F6
    ("redirect", "redirect to https://elsewhere.invalid/token refused"),
    ("core_feature", "krateo-agentiko/charts/incident-agent:9.9.9: HTTP 404"),        # F5: an always-on feature
    ("image_scope", "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18: HTTP 403"),          # run 19b: the images
    # #1023 B: a chart whose images cannot be read is refused, never passed with none checked
    ("bad_digest", f"agentgateway-controller:{FAKE_CHART_BAD_DIGEST}: its images unreadable: "),
    ("http_blob", f"agentgateway-controller:{FAKE_CHART_HTTP_BLOB}: its images unreadable: "),
    # #1023 A: a private-image component (inst.privateImageComponents) must render, and render a ghcr image
    ("private_unrendered", "agentgateway-policies:0.2.18: component agentgateway-policies, which the installer "
                           "lists as a private-image component (inst.privateImageComponents): it cannot be rendered "
                           "with the values the run installs with: helm template failed: "),
    ("private_no_image", "agentgateway-policies:0.2.18: the installer lists it as a private-image component "
                         "(inst.privateImageComponents), yet no rendered pod running a ghcr.io image carries the "
                         "pull secret it injects at certReplayHop.image.pullSecrets, uiTokenHop.image.pullSecrets"),
    # #1041 review F4: cert-replay-hop alone cannot stand for a ui-token-hop that never rendered
    ("private_path_unrendered", "agentgateway-policies:1.1.1: the installer lists it as a private-image component "
                                "(inst.privateImageComponents), yet no rendered pod running a ghcr.io image carries "
                                "the pull secret it injects at uiTokenHop.image.pullSecrets"),
    # #1041 review F1: a private-image component with no repo of its own is checked too
    ("private_repoless", "ghcr.io/krateo-platformops/charts/alert-provider:0.2.53: component alert-provider, "
                         "which the installer lists as a private-image component (inst.privateImageComponents): "
                         "it cannot be rendered"),
    # #1395: the list is RENDERED from the installer chart; one that cannot be read refuses the run, by name
    # helm's cause, whatever its version's line layout (#1395 review: helm_reason)
    ("private_rule_missing", 'no template "inst.privateImageComponents" associated with template "gotpl"'),
    ("private_rule_empty", "the installer's private-image components (inst.privateImageComponents) cannot be "
                           "read from its rendered chart: the define renders no `components` list, or an empty one"),
    ("private_rule_unrendered", "the installer's private-image components (inst.privateImageComponents) cannot be "
                                "read from its rendered chart: helm template failed: Error: execution error"),
])
def test_a_token_that_does_not_resolve_the_charts_is_refused_before_up(harness, case, why):  # noqa: F811
    env, state, ambient, tmp = harness

    def token_file(tok):
        return str(_file(tmp, f"GHCR_PULL_USERNAME={FAKE_GHCR_USER}\nGHCR_PULL_TOKEN={tok}\n"))
    env = dict(env, **{
        "bad_token": lambda: {"GHCR_PULL_ENV_FILE": token_file("revoked")},
        "missing_chart": lambda: {"FAKE_AGW_VERSION": "9.9.9"},
        "scope401": lambda: {"GHCR_PULL_ENV_FILE": token_file("scope401")},
        "scope403": lambda: {"GHCR_PULL_ENV_FILE": token_file("scope403")},
        "network": lambda: {"GHCR_API_URL": "https://127.0.0.1:1", "BENCH_TEST_REGISTRY_BOUNDS": SMALL_BOUNDS},
        "noname": lambda: {"GHCR_API_URL": "https://registry.invalid", "BENCH_TEST_REGISTRY_BOUNDS": SMALL_BOUNDS},
        "http": lambda: {"GHCR_API_URL": env["GHCR_API_URL"].replace("https://", "http://")},
        "redirect": lambda: {"GHCR_PULL_ENV_FILE": token_file("redirect")},
        "core_feature": lambda: {"FAKE_CORE_FEATURES": "showback"},   # off in the run's values (#1572)
        "image_scope": lambda: {"GHCR_PULL_ENV_FILE": token_file("imgscope403")},
        "bad_digest": lambda: {"FAKE_AGW_VERSION": FAKE_CHART_BAD_DIGEST},
        "http_blob": lambda: {"FAKE_AGW_VERSION": FAKE_CHART_HTTP_BLOB},
        "private_unrendered": lambda: {"FAKE_HELM_TEMPLATE_FAIL": "agentgateway-policies"},
        "private_no_image": lambda: {"FAKE_HELM_TEMPLATE_EMPTY": "agentgateway-policies"},
        "private_path_unrendered": lambda: {"FAKE_POLICIES_VERSION": FAKE_CHART_HOP_UNRENDERED},
        "private_repoless": lambda: {"FAKE_HELM_TEMPLATE_FAIL": "alert-provider"},
        "private_rule_missing": lambda: {"FAKE_PRIVATE_IMAGES": "none"},
        "private_rule_empty": lambda: {"FAKE_PRIVATE_IMAGES": "empty"},
        "private_rule_unrendered": lambda: {"FAKE_HELM_TEMPLATE_FAIL": "installer"},
    }[case]())
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True,
                       timeout=300)
    out = p.stdout + p.stderr
    # run 26j: the source stage reads the portal's charts with the token first (bench/portal_readers.py), so a
    # token (or a registry API) that reads no chart at all is refused there, by the same cause (until then the
    # schema step's CRD charts were the first read, run 26g); so is an installer chart that does not render.
    # Any other case reaches the registry step
    if case in ("network", "noname"):
        # the source stage reads the portal's charts first: it is where an unreachable registry surfaces, retried
        # within the (seam-shortened) bound, then said as unreachable, never as the token's or a pin's fault
        assert p.returncode != 0, out[-2000:]
        assert ("source FAILED: the registry was unreachable from this host while reading the portal's charts" in out
                and why in out), out[-2000:]
        assert "does not resolve" not in out and "HTTP 401" not in out and "HTTP 403" not in out
        assert "=== step schema ===" not in out and "=== step up ===" not in out
    elif case in ("bad_token", "http", "redirect"):
        assert p.returncode != 0 and "source FAILED: portal readers: the pinned chart could not be fetched" in out \
            and why in out, out[-2000:]
        assert "=== step schema ===" not in out and "=== step up ===" not in out
    elif case == "private_rule_unrendered":
        assert p.returncode != 0 and ("source FAILED: portal readers: the installer chart could not be rendered with "
                                      "this run's values: helm template failed: Error: execution error") in out
        assert "=== step schema ===" not in out and "=== step up ===" not in out
    else:
        assert p.returncode != 0 and ("registry FAILED" in out or "refusing: " in out) and why in out, out[-2000:]
        assert "=== step registry ===" in out and "=== step up ===" not in out
    assert not any(c["tool"] == "gcloud" and c["argv"][:3] == ["container", "clusters", "create"]
                   for c in _calls(state))
    for what, v in _leaks().items():
        assert v not in out or what == "username", what
    assert "revoked" not in out and "scope40" not in out and "imgscope" not in out


# ─── the install: 057's registryAuth, the Secret from stdin, nothing kept ───

def test_the_install_carries_057s_registry_auth_and_the_token_reaches_only_the_secret(harness):  # noqa: F811
    env, state, ambient, tmp = harness
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True,
                       timeout=300)
    out = p.stdout + p.stderr
    assert p.returncode == 0, out[-3000:]
    # the preflight resolved every repo-override chart of an enabled component (#1007 F5): the
    # private agentgateway pair, the public blueprints (one featureless); never the off feature's
    pf = json.loads((tmp / "out" / "ghcr-pull-preflight.json").read_text())
    assert sorted((c["chart"].rsplit("/", 1)[1], c["version"], c["error"]) for c in pf["charts"]) == [
        ("agentgateway-controller", "0.2.0", None), ("agentgateway-policies", "0.2.18", None),
        ("alert-provider", "0.2.53", None),
        ("github-provider-kog", "0.6.0", None), ("krateo-marketplace-catalog", "0.1.2", None)]
    # #1041 review F1: the repo-less private-image component, from the installer's ociRepo
    disp = next(c for c in pf["charts"] if c["chart"].endswith("/alert-provider"))
    assert disp["chart"] == "oci://ghcr.io/krateo-platformops/charts/alert-provider"
    # F4: each pull-secret path tied to the pod that uses it
    pol = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-policies"))
    assert [(x["path"], x["result"], x["images"]) for x in pol["paths"]] == [
        ("certReplayHop.image.pullSecrets", "ok", ["ghcr.io/krateo-agentiko/cert-replay-hop:0.2.18"]),
        ("uiTokenHop.image.pullSecrets", "ok", ["ghcr.io/krateo-agentiko/ui-token-hop:0.2.18"])]
    # N1: its secret is on its ServiceAccount, which its Deployment and Job name: ok, as on a cluster
    assert [(x["path"], x["result"], x["images"]) for x in disp["paths"]] == [
        ("imagePullSecrets", "ok", ["ghcr.io/krateo-platformops/alert-provider:0.2.53"])]
    assert pf["caps"]["chart_inflated_max"] == pf["caps"]["blob_max"] == 100 * 1024 * 1024
    assert pf["caps"]["chart_file_max"] == 5 * 1024 * 1024
    assert all(set(c["measured"]) == {"blob", "largest_file", "inflated", "parsed", "members", "render", "deepest",
                                      "render_deepest"}
               for c in pf["charts"])
    assert pf["caps"]["chart_members_max"] == 16 * ghcr_pull.REAL_LARGEST["members"] == 4304
    assert pf["caps"]["chart_parsed_max"] == 16 * ghcr_pull.REAL_LARGEST["parsed"]
    assert pf["stale_inputs"] == []                    # the fakes are far inside every real measurement
    # the images: read from the pinned chart's own values (an empty tag = its appVersion), each
    # ghcr.io one resolved with the token; another registry's named, not this token's to resolve
    # #1023 A: RENDERED with the installer's componentValues: ui-token-hop (on only through them, named
    # by no values.yaml) and agw-init (hard-coded in a template) are preflighted
    assert pf["images"] == [
        {"image": "ghcr.io/krateo-agentiko/agw-init:0.2.0", "charts": ["agentgateway-controller"], "error": None, **ONCE},
        {"image": "ghcr.io/krateo-agentiko/cert-replay-hop:0.2.18", "charts": ["agentgateway-policies"], "error": None, **ONCE},
        {"image": "ghcr.io/krateo-agentiko/hop-sidecar:9.0.1", "charts": ["agentgateway-policies"], "error": None, **ONCE},
        {"image": "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18", "charts": ["agentgateway-policies"], "error": None, **ONCE},
        {"image": "ghcr.io/krateo-platformops/alert-provider:0.2.53", "charts": ["alert-provider"], "error": None, **ONCE}]
    assert {c["chart"].rsplit("/", 1)[1]: (c["render"].split(" ")[0], c["private_image_component"])
            for c in pf["charts"]} == {"agentgateway-controller": ("ok", False), "agentgateway-policies": ("ok", True),
                                       "alert-provider": ("ok", True),
                                       "github-provider-kog": ("ok", False), "krateo-marketplace-catalog": ("ok", False)}
    assert pf["private_image_components"] == ["agentgateway-policies", "alert-provider", "core-provider-agent"]
    # F2: every call at its own WHOLE bound
    assert pf["bound_s"] == 5 * (4 * 30 + 60 + 120 + 120) + 5 * 2 * 30           # round 3 M1: + the parse
    assert "5 charts x (4 x 30 + 60 + 120 + 120 s) + 5 images x (2 x 30 s)" == pf["bound"]
    assert f"[ghcr] the step's bound: {pf['bound_s']:g} s" in out
    assert pf["images_elsewhere"] == [
        {"image": "cr.agentgateway.dev/agentgateway:v0.7.0", "charts": ["agentgateway-policies"]},
        {"image": "cr.agentgateway.dev/controller:v0.7.0", "charts": ["agentgateway-controller"]}]
    # registryAuth: 057's fields (installer-platform values, read-only), the username not in the
    # record; imagePullSecretName EMPTY as on 057: the installer derives the image-pull Secret (run 35)
    vals = yaml.safe_load((tmp / "out" / "installer-values.yaml").read_text())
    assert vals["registryAuth"] == {"enabled": True, "imagePullSecretName": "",
                                    "insecureSkipVerifyTLS": False, "registries": [],
                                    "passwordRef": {"name": "krateo-agentiko-pull",
                                                    "namespace": "krateo-system", "key": "token"}}
    # the token Secret, the only one the bench creates (the installer derives the image-pull Secret from it, as
    # on 057): from stdin, before the install, in krateo-system
    secs = [json.loads(ln) for ln in (state / "created-secrets.jsonl").read_text().splitlines()]
    assert [x["argv"][3] for x in secs] == ["krateo-agentiko-pull"]
    tok, = secs
    assert tok["stdin"] == FAKE_GHCR_TOKEN and tok["ns"] == "krateo-system"
    assert "--from-file=token=/dev/stdin" in tok["argv"]
    calls = _calls(state)
    i_secrets = [i for i, c in enumerate(calls) if c["tool"] == "kubectl" and "secret" in c["argv"]]
    # the installer's own install (installer#614: cert-manager's comes before it)
    i_install = next(i for i, c in enumerate(calls) if c["tool"] == "helm" and "install" in c["argv"]
                     and "installer" in c["argv"])
    assert len(i_secrets) == 1 and max(i_secrets) < i_install
    # the username: piped into helm's `-f -` (#1007 F2), no file: helm received it
    helm = calls[i_install]["argv"]
    assert [helm[i + 1] for i, x in enumerate(helm) if x == "-f"][1] == "-"
    assert json.loads((state / "helm-registry-auth.json").read_text())["username"] == FAKE_GHCR_USER
    # no credential form in argv or the run's output
    for what, v in _leaks().items():
        assert not any(v in x for c in calls for x in c["argv"]), what
        assert v not in out, what


def test_nothing_under_the_run_dir_carries_any_form_of_the_credentials(harness):  # noqa: F811
    """Diagnostics, collect, the logs, the evaluate report: every file the run
    left, gzip members included, is free of the token, the pull account's
    name, base64(user:token), base64(token) and the registry's bearer. The
    failure path takes diagnostics, and the fake Installer CR carries the
    registryAuth helm installed with, username included, as installer
    0.3.468's self-bootstrap.yaml copies it (#1007 F1)."""
    env, state, ambient, tmp = harness
    env = dict(env, FAKE_INSTALLER_READY="0")
    subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True, timeout=300)
    assert json.loads((state / "helm-registry-auth.json").read_text())["username"] == FAKE_GHCR_USER
    files = [f for f in (tmp / "out").rglob("*") if f.is_file()]
    inst = tmp / "out" / "diagnostics" / "installer-cr.json"
    assert inst.exists()
    ra = json.loads(inst.read_text())[0]["spec"]["registryAuth"]
    assert ra["username"] == "<redacted>" and ra["passwordRef"]["name"] == "krateo-agentiko-pull"
    for f in files:
        raw = f.read_bytes()
        if f.suffix == ".gz":
            try:
                raw = gzip.decompress(raw)
            except OSError:
                pass
        for what, v in _leaks().items():
            assert v.encode() not in raw, (what, f)


def test_diag606_redacts_a_registry_username_by_key_at_any_depth():
    from bench import diag606
    obj = {"spec": {"registryAuth": {"username": "u1", "registries": [{"username": "u2", "repo": "r"}],
                                     "passwordRef": {"name": "n"}},
                    "chart": {"credentials": {"username": "u3", "passwordRef": {"name": "n"}}},
                    "owner": {"username": "kept"}}}
    r = diag606.redact_credentials(obj)
    assert r["spec"]["registryAuth"]["username"] == "<redacted>"
    assert r["spec"]["registryAuth"]["registries"][0] == {"username": "<redacted>", "repo": "r"}
    assert r["spec"]["chart"]["credentials"]["username"] == "<redacted>"
    assert r["spec"]["owner"]["username"] == "kept"               # by KEY under a credential, not everywhere


def test_diag606_collect_redacts_each_layer_on_its_own(tmp_path):
    """The bundle, through the real Kube and collect(), with each layer the
    only one that can catch its leak (#1007 F1):
    - by key: the Installer CR's registryAuth and a CompositionDefinition's
      chart.credentials name an account that is NOT the pull file's, so no
      literal can redact it;
    - as a literal: a condition message names the pull file's account and
      token, under no credential key."""
    import subprocess as sp
    from bench import diag606
    inst = {"apiVersion": "composition.krateo.io/v1", "kind": "Installer",
            "metadata": {"name": "installer", "namespace": "krateo-system"},
            "spec": {"registryAuth": {"enabled": True, "username": "by-key-only-account",
                                      "passwordRef": {"name": "krateo-agentiko-pull"}}},
            "status": {"conditions": [{"type": "Ready", "status": "False", "reason": "Creating",
                                       "message": f"pull as {FAKE_GHCR_USER} with {FAKE_GHCR_TOKEN} failed"}]}}
    cd = {"apiVersion": "core.krateo.io/v1alpha1", "kind": "CompositionDefinition",
          "metadata": {"name": "agentgateway-controller", "namespace": "krateo-system"},
          "spec": {"chart": {"url": "oci://ghcr.io/krateo-agentiko/charts/agentgateway-controller",
                             "credentials": {"username": "by-key-only-cd-account",
                                             "passwordRef": {"name": "krateo-agentiko-pull"}}}}}

    def run(argv, **kw):
        a = " ".join(argv)
        if " get installers." in a:
            out = {"items": [inst]}
        elif " get compositiondefinitions" in a:
            out = {"items": [cd]}
        else:
            return sp.CompletedProcess(argv, 1, "", "not served")
        return sp.CompletedProcess(argv, 0, json.dumps(out), "")

    k = diag606.Kube("kc", "gke_p_europe-west4_snowplow-bench-x", run=run)
    diag606.collect(k, str(tmp_path / "diag"), log=lambda *_: None)
    files = [f for f in (tmp_path / "diag").rglob("*") if f.is_file()]
    assert any(f.name == "installer-cr.json" for f in files)
    for f in files:
        raw = f.read_text()
        for leak in ("by-key-only-account", "by-key-only-cd-account", FAKE_GHCR_USER, FAKE_GHCR_TOKEN):
            assert leak not in raw, (leak, f.name)


# ─── the module ─────────────────────────────────────────────────────────────

def test_the_pins_are_every_repo_override_the_installer_turns_on(tmp_path):
    """By inst.featureEnabled: a pin with no feature is on, a core feature is
    always on, else the install's features (#1007 F5)."""
    root = tmp_path / "installer"
    (root / "files").mkdir(parents=True)
    (root / "templates").mkdir()
    (root / "Chart.yaml").write_text("apiVersion: v2\nname: installer\nversion: 0.3.468\n")
    (root / "templates" / "_helpers.tpl").write_text(
        '{{- define "inst.coreFeatures" -}}codegenAgents{{- end -}}\n')
    (root / "files" / "component-pins.yaml").write_text(yaml.safe_dump({"components": [
        {"name": "snowplow", "version": "1.12.56"},                                  # no repo of its own
        {"name": "agentgateway-controller", "version": "0.2.0", "repo": "oci://ghcr.io/krateo-agentiko/charts",
         "feature": "agentGateway"},
        {"name": "github-provider-kog", "version": "0.6.0", "repo": "oci://ghcr.io/krateo-blueprints/charts"},
        {"name": "codegen", "version": "1.0.0", "repo": "oci://ghcr.io/krateo-agentiko/charts",
         "feature": "codegenAgents"},
        {"name": "autopilot", "version": "1.0.0", "repo": "oci://ghcr.io/krateo-agentiko/charts",
         "feature": "coreAgents"}]}))
    (root / "values.yaml").write_text(yaml.safe_dump({"features": {"agentGateway": False, "coreAgents": False,
                                                                   "codegenAgents": False}}))
    v = tmp_path / "v.yaml"
    v.write_text(yaml.safe_dump({"features": {"agentGateway": True}}))
    assert [p["name"] for p in ghcr_pull.private_pins(str(tmp_path), str(v))] == [
        "agentgateway-controller", "github-provider-kog", "codegen"]


def test_the_images_are_what_the_chart_values_name():
    """As the charts template them: a dict under `image` with a repository (a
    registry before it), its tag, else its digest, else the chart's
    appVersion; a string under `image`."""
    v = {"uiTokenHop": {"image": {"repository": "ghcr.io/krateo-agentiko/ui-token-hop", "tag": ""}},
         "proxy": {"image": {"registry": "cr.agentgateway.dev", "repository": "agentgateway", "tag": "v1"}},
         "sidecars": [{"image": {"repository": "ghcr.io/x/pinned", "digest": "sha256:" + "a" * 64}}],
         "job": {"image": "ghcr.io/x/job"}, "mirror": {"repository": "ghcr.io/x/ignored"},
         # run 35: an image key that ENDS in `image` counts (kagent's goAgentImage); `mirror` (a repository map under a non-image key) does not
         "goAgentImage": {"registry": "ghcr.io", "repository": "x/runtime", "tag": "v1"},
         "image": {"pullPolicy": "IfNotPresent"}}
    assert ghcr_pull.images_in_values(v, "0.2.18") == [
        "cr.agentgateway.dev/agentgateway:v1", "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18",
        "ghcr.io/x/job:latest", "ghcr.io/x/pinned@sha256:" + "a" * 64, "ghcr.io/x/runtime:v1"]
    assert ghcr_pull.split_image("ghcr.io/krateo-agentiko/ui-token-hop:0.2.18") == (
        "ghcr.io", "krateo-agentiko/ui-token-hop", "0.2.18")


def test_a_reference_with_a_tag_and_a_digest_is_pulled_by_its_digest_from_its_own_repository():
    """#1575: the real dry pass on installer 0.3.700 refused ghcr.io/clickhouse/mcp-clickhouse:0.5.0@sha256:...
    (clickhouse-mcp-server 0.1.15) with HTTP 404: the tag stayed in the repository name. Anonymously the
    registry answers 200 for that repository by the digest (2026-11-23)."""
    d = "sha256:37564a952d1428984b2fc189cc3ef1e77453c7e1cb65dde286938dac282f9ab0"
    assert ghcr_pull.split_image(f"ghcr.io/clickhouse/mcp-clickhouse:0.5.0@{d}") == (
        "ghcr.io", "clickhouse/mcp-clickhouse", d)
    assert ghcr_pull.split_image(f"ghcr.io/x/pinned@{d}") == ("ghcr.io", "x/pinned", d)
    assert ghcr_pull.split_image("ghcr.io/x/y") == ("ghcr.io", "x/y", "latest")


def test_a_chart_is_read_through_the_blob_redirect_without_the_registry_bearer():
    """ghcr serves a blob through a redirect to its storage; the fake store
    refuses any Authorization header, so reading the chart proves the bearer
    is not forwarded; the content is digest-verified."""
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN,
                               {"uiTokenHop": {"enabled": True}}, HELM)
    assert r["error"] is None and r["render_error"] is None
    imgs = r["images"]
    assert "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18" in imgs
    assert "ghcr.io/krateo-agentiko/cert-replay-hop:0.2.18" in imgs
    assert "ghcr.io/krateo-agentiko/hop-sidecar:9.0.1" in imgs          # a subchart: its own appVersion


@pytest.mark.parametrize("version,why", [(FAKE_CHART_BAD_DIGEST, "does not match its digest"),
                                         (FAKE_CHART_HTTP_BLOB, "redirected off https"),
                                         # #1023: every read bounded in size
                                         (FAKE_CHART_BIG_MANIFEST, f"an answer larger than its {4 * 1024 * 1024} byte bound"),
                                         (FAKE_CHART_BLOB_OVER_SIZE, "an answer larger than its ")])
def test_a_chart_blob_that_is_not_what_the_manifest_names_is_refused(version, why):
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", version, FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["images"] == [] and r["error"].startswith(f"{AGW}/agentgateway-policies:{version}: its images unreadable: ")
    assert why in r["error"]


def test_the_render_uses_the_installers_values_for_the_component():
    """#1023 A, run 19's dry pass: values-only found cert-replay-hop, not
    ui-token-hop, which the installer turns on through componentValues and
    which only a template names. The chart's own defaults render it off."""
    on = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN,
                                {"uiTokenHop": {"enabled": True}}, HELM)
    off = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18" in on["rendered"]
    assert "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18" not in off["rendered"]
    # as the real 0.2.18, its values.yaml names the image: the values walk lists it either way
    assert "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18" in off["images"]


def test_the_pins_carry_the_installers_component_values_overridden_by_the_benchs(tmp_path):
    root = tmp_path / "installer"
    (root / "files").mkdir(parents=True)
    (root / "templates").mkdir()
    (root / "Chart.yaml").write_text("apiVersion: v2\nname: installer\nversion: 0.3.468\n")
    (root / "templates" / "_helpers.tpl").write_text('{{- define "inst.coreFeatures" -}}{{- end -}}\n')
    (root / "files" / "component-pins.yaml").write_text(yaml.safe_dump({"components": [
        {"name": "agentgateway-policies", "version": "0.2.18", "repo": AGW}]}))
    (root / "values.yaml").write_text(yaml.safe_dump({"componentValues": {"agentgateway-policies": {
        "uiTokenHop": {"enabled": True}, "networkPolicy": {"ui": {"enabled": False}, "egress": {"enabled": True}}}}}))
    v = tmp_path / "v.yaml"
    v.write_text(yaml.safe_dump({"componentValues": {"agentgateway-policies": {"networkPolicy": {"ui": {"enabled": True}},
                                                                               "certReplayHop": {"replicas": 2}}}}))
    assert ghcr_pull.private_pins(str(tmp_path), str(v))[0]["values"] == {      # merged map by map, as helm does
        "uiTokenHop": {"enabled": True}, "networkPolicy": {"ui": {"enabled": True}, "egress": {"enabled": True}},
        "certReplayHop": {"replicas": 2}}


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 10` on the wall clock
def test_a_render_that_does_not_finish_is_bounded(monkeypatch, tmp_path):
    """Past the bound, the answer AND helm itself stop (it is killed)."""
    import time
    pid = tmp_path / "pid"
    slow = tmp_path / "helm"
    slow.write_text(f"#!/bin/sh\necho $$ > {pid}\nexec sleep 30\n")
    slow.chmod(0o755)
    monkeypatch.setattr(ghcr_pull, "RENDER_BOUND_S", 1.0)
    t0 = time.monotonic()
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, str(slow))
    assert r["render_error"] == "helm template did not finish within its 1 s bound"
    assert time.monotonic() - t0 < 10                    # answered at the bound, not after helm's 30 s
    time.sleep(0.5)
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid.read_text()), 0)


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 10` on the wall clock
def test_a_registry_that_drips_its_answer_is_bounded(monkeypatch):
    """Each call's WHOLE answer within its bound, not each socket read."""
    import time
    monkeypatch.setattr(ghcr_pull, "HTTP_BOUND_S", 2.0)
    t0 = time.monotonic()
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", FAKE_CHART_DRIP, FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert "no whole answer within its 2 s bound" in r["error"] and time.monotonic() - t0 < 10


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 3` on the wall clock
def test_a_registry_that_drips_its_headers_is_bounded_too(monkeypatch):
    """#1041 review F2: the WHOLE call within its bound, connect, status line
    and headers included (a header line every 0.3 s held a 1 s bound 18 s)."""
    import time
    monkeypatch.setattr(ghcr_pull, "HTTP_BOUND_S", 1.0)
    t0 = time.monotonic()
    err = ghcr_pull.resolve(AGW, "agentgateway-policies", FAKE_CHART_HEADER_DRIP, FAKE_GHCR_USER, FAKE_GHCR_TOKEN)
    assert "no whole answer within its 1 s bound" in err and time.monotonic() - t0 < 3


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 5` on the wall clock
def test_a_render_is_bounded_through_its_parse(monkeypatch, tmp_path):
    """#1041 review F2: helm's run AND the parse of what it printed, within
    RENDER_BOUND_S (300 000 small documents parse for seconds)."""
    import time
    big = tmp_path / "helm"
    big.write_text("#!/usr/bin/env python3\nimport sys\nsys.stdin.read()\n"
                   "sys.stdout.write('a: 1\\n---\\n' * 300000)\n")
    big.chmod(0o755)
    monkeypatch.setattr(ghcr_pull, "RENDER_BOUND_S", 1.0)
    t0 = time.monotonic()
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, str(big))
    assert r["render_error"] == "helm template did not finish within its 1 s bound", r["render_error"]
    assert time.monotonic() - t0 < 5


@pytest.mark.parametrize("cap,value,why", [
    ("BLOB_MAX", 100, "over the 100 byte ceiling of a chart"),
    ("CHART_INFLATED_MAX", 100, "its chart inflates past 100 bytes"),
    ("CHART_FILE_MAX", 20, "inflates to"),
])
def test_a_hostile_chart_is_refused_within_its_size_caps(monkeypatch, cap, value, why):
    """#1041 review F3: the blob's ceiling, the chart inflated, one file
    inflated: each checked before it is read."""
    monkeypatch.setattr(ghcr_pull, cap, value)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] and why in r["error"], r


def test_a_render_over_its_output_cap_is_refused(monkeypatch):
    monkeypatch.setattr(ghcr_pull, "RENDER_OUT_MAX", 10)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN,
                               {"uiTokenHop": {"enabled": True}}, HELM)
    assert r["render_error"] == "helm template rendered more than its 10 byte cap"


def test_a_render_stopped_at_its_output_cap_leaves_no_unreaped_child(monkeypatch, tmp_path):
    """#1170: the cap kills helm AND reaps it. An unreaped child is still a process (a zombie),
    so a signal 0 to it would succeed; right after the refusal, with no wait, it must fail."""
    pid = tmp_path / "pid"
    flood = tmp_path / "helm"
    flood.write_text(f"#!/bin/sh\necho $$ > {pid}\nexec yes\n")
    flood.chmod(0o755)
    monkeypatch.setattr(ghcr_pull, "RENDER_OUT_MAX", 10)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, str(flood))
    assert r["render_error"] == "helm template rendered more than its 10 byte cap"
    with pytest.raises(ProcessLookupError):
        os.kill(int(pid.read_text()), 0)


def test_the_caps_are_helms_own_limits_and_the_render_a_measured_margin():
    """The chart's files: helm's own loader limits (100 MiB a chart, 5 MiB a
    file); the blob: a gzip stream inflates to about its own size at least,
    so the same 100 MiB; the render (helm has no limit): 16 x the largest
    measured. Every real chart run 20 pulls sits far inside each."""
    c = ghcr_pull.CAPS
    assert (c["chart_inflated_max"], c["chart_file_max"]) == (100 * 1024 * 1024, 5 * 1024 * 1024)
    assert c["blob_max"] == c["chart_inflated_max"]
    assert c["render_out_max"] == c["render_margin"] * c["real_largest"]["render"]
    assert all(c["real_largest"][k] < cap for k, cap in (("blob", c["blob_max"]), ("file", c["chart_file_max"]),
                                                         ("inflated", c["chart_inflated_max"]),
                                                         ("render", c["render_out_max"])))


def _many_member_chart(n):
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for name, body in (("c/Chart.yaml", b"name: c\nversion: 1.0.0\n"), ("c/values.yaml", b"a: 1\n")):
            ti = tarfile.TarInfo(name)
            ti.size = len(body)
            tf.addfile(ti, io.BytesIO(body))
        for i in range(n):
            tf.addfile(tarfile.TarInfo(f"c/templates/e{i}.yaml"), io.BytesIO(b""))
    return buf.getvalue()


def _walk_peak(data):
    import tracemalloc
    tracemalloc.start()
    out = ghcr_pull.read_chart_files(data, dict(ghcr_pull.chart_caps(), members=10 ** 9))
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    return out, peak


def test_a_chart_of_many_members_is_walked_in_constant_memory():
    """#1041 review (round 2, info): the walk's memory does not grow with the
    member count. 90 000 more members, kept as headers, would add tens of MB
    (about 420 B each); walked one at a time they add nearly nothing. A
    difference, not an absolute bound, so other threads' allocations do not
    count."""
    (charts, vals, _, _, _, _, _), small = _walk_peak(_many_member_chart(10_000))
    _, large = _walk_peak(_many_member_chart(100_000))
    assert charts["c"]["name"] == "c" and vals["c"] == {"a": 1}
    assert large - small < 90_000 * 420 // 4, (small, large)


def test_only_the_tail_of_helms_stderr_is_read(tmp_path):
    """#1041 review N3: the reason is helm's last line; the rest of a huge
    stderr is never read."""
    f = tmp_path / "stderr"
    f.write_bytes(b"x" * 1_000_000 + b"\nError: the reason\n")
    with open(f, "rb") as fh:
        t = ghcr_pull._tail(fh)
    assert len(t) <= ghcr_pull.STDERR_TAIL and t.strip().splitlines()[-1] == "Error: the reason"


def _pod(image, secrets=(), sa=None, kind="Deployment", ns=None):
    spec = {"containers": [{"name": "c", "image": image}]}
    if secrets:
        spec["imagePullSecrets"] = [{"name": s} for s in secrets]
    if sa:
        spec["serviceAccountName"] = sa
    return {"kind": kind, **({"metadata": {"namespace": ns}} if ns else {}), "spec": {"template": {"spec": spec}}}


def _sa(name, ns=None):
    return {"kind": "ServiceAccount", "metadata": {"name": name, **({"namespace": ns} if ns else {})},
            "imagePullSecrets": [{"name": ghcr_pull.marker(0)}]}


@pytest.mark.parametrize("case,docs,effective,want", [
    # A: the hop is enabled: false, but its template ignores it and runs the image with no secret
    ("A", [_pod("ghcr.io/o/hop:1.0.0")], {"hop": {"enabled": False}}, "missing"),
    # B: an UNRELATED ancestor is off; the chartGate pod renders, reading its secret from another key
    ("B", [_pod("ghcr.io/o/chart-gate:1.0.0", ["other-secret"])], {"mcpServers": {"enabled": False}}, "missing"),
    # C: the control: B with the ancestor on
    ("C", [_pod("ghcr.io/o/chart-gate:1.0.0", ["other-secret"])], {"mcpServers": {"enabled": True}}, "missing"),
    # D: the secret on the pod's ServiceAccount, which the pod names (alert-provider 0.2.53's shape)
    ("D", [{"kind": "ServiceAccount", "metadata": {"name": "ctl-sa"},
            "imagePullSecrets": [{"name": ghcr_pull.marker(0)}]}, _pod("ghcr.io/o/ctl:1.0.0", sa="ctl-sa")],
     {}, "ok"),
    # a pod naming no ServiceAccount runs as `default`
    ("D-default", [{"kind": "ServiceAccount", "metadata": {"name": "default"},
                    "imagePullSecrets": [{"name": ghcr_pull.marker(0)}]}, _pod("ghcr.io/o/ctl:1.0.0")], {}, "ok"),
    # legitimately off: the hop disabled and nothing of it rendered
    ("off", [], {"hop": {"enabled": False}}, "off"),
    # F (round 3): the marker's ServiceAccount is in ANOTHER namespace than the pod: not the pod's
    ("F", [_sa("sa", ns="ns-b"), _pod("ghcr.io/o/ctl:1.0.0", sa="sa", ns="ns-a")], {}, "missing"),
    # its control: the same namespace, named on both
    ("F-same", [_sa("sa", ns="ns-a"), _pod("ghcr.io/o/ctl:1.0.0", sa="sa", ns="ns-a")], {}, "ok"),
    # a manifest with no namespace is in the release's (helm template --namespace): the same as one naming it
    ("F-release", [_sa("sa"), _pod("ghcr.io/o/ctl:1.0.0", sa="sa", ns=ghcr_pull.SECRET_NS)], {}, "ok"),
])
def test_off_means_nothing_runs_behind_it(case, docs, effective, want):
    """#1041 review N2 (A, B, D): a path is off only when its sub-component is
    disabled AND no rendered ghcr pod runs without the component's markers;
    a pod's secrets include its ServiceAccount's (N1)."""
    path = {"A": ["hop", "image", "pullSecrets"], "off": ["hop", "image", "pullSecrets"]}.get(
        case, ["mcpServers", "chartGate", "imagePullSecrets"] if case in ("B", "C") else ["imagePullSecrets"])
    got = ghcr_pull.path_results(docs, [path], effective)
    assert got[0]["result"] == want, (case, got)


def test_each_path_is_tied_to_the_pod_that_uses_it():
    """#1041 review F4: ok = a pod running a ghcr image carries the path's
    marker; off = the path's own sub-component is enabled: false; else
    missing."""
    docs = [{"kind": "Deployment", "spec": {"template": {"spec": {
        "imagePullSecrets": [{"name": ghcr_pull.marker(0)}],
        "containers": [{"name": "a", "image": "ghcr.io/x/a:1"}]}}}},
        {"kind": "Deployment", "spec": {"template": {"spec": {
            "imagePullSecrets": [{"name": ghcr_pull.marker(2)}],
            "containers": [{"name": "b", "image": "docker.io/x/b:1"}]}}}}]
    paths = [["a", "image", "pullSecrets"], ["b", "image", "pullSecrets"], ["c", "pullSecrets"]]
    got = ghcr_pull.path_results(docs, paths, {"b": {"enabled": False}})
    assert [(r["path"], r["result"]) for r in got] == [
        ("a.image.pullSecrets", "ok"), ("b.image.pullSecrets", "off"), ("c.pullSecrets", "missing")]
    assert ghcr_pull.with_markers({"a": {"image": {"pullSecrets": []}}}, paths)["a"]["image"]["pullSecrets"] == [
        {"name": ghcr_pull.marker(0)}]


def test_helms_merge_deletes_a_null_and_the_release_is_the_components_name(tmp_path):
    """#1041 review F5: what can change an image is mirrored: a null deletes
    the key, and the release is named after the component, as the
    installer's $c.name (a recording helm writes the argv it was given)."""
    assert ghcr_pull._merge({"a": {"b": 1, "c": 2}}, {"a": {"c": None}}) == {"a": {"b": 1}}
    argv = tmp_path / "argv.json"
    rec = tmp_path / "helm"
    rec.write_text("#!/usr/bin/env python3\nimport json, sys\nsys.stdin.read()\n"
                   f"open({str(argv)!r}, 'w').write(json.dumps(sys.argv[1:]))\n")
    rec.chmod(0o755)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, str(rec),
                               name="the-component")
    assert r["error"] is None and r["render_error"] is None, r
    got = json.loads(argv.read_text())
    assert got[:2] == ["template", "the-component"], got


def test_every_enabled_private_component_is_a_pin_whatever_its_repo(tmp_path):
    """#1041 review F1: a private-image component with no repo of its own
    comes from the installer's ociRepo (the bench's, if it sets one)."""
    root = tmp_path / "installer"
    (root / "files").mkdir(parents=True)
    (root / "templates").mkdir()
    (root / "Chart.yaml").write_text("apiVersion: v2\nname: installer\nversion: 0.3.468\n")
    (root / "templates" / "_helpers.tpl").write_text('{{- define "inst.coreFeatures" -}}{{- end -}}\n')
    (root / "files" / "component-pins.yaml").write_text(yaml.safe_dump({"components": [
        {"name": "alert-provider", "version": "0.2.55", "feature": "portal"},
        {"name": "snowplow", "version": "1.12.56"}]}))
    (root / "values.yaml").write_text(yaml.safe_dump({"ociRepo": "oci://ghcr.io/krateo-platformops/charts",
                                                      "features": {"portal": True}}))
    v = tmp_path / "v.yaml"
    v.write_text(yaml.safe_dump({}))
    assert [p["name"] for p in ghcr_pull.private_pins(str(tmp_path), str(v))] == []
    pins = ghcr_pull.private_pins(str(tmp_path), str(v), include={"alert-provider"})
    assert [(p["name"], p["repo"]) for p in pins] == [("alert-provider", "oci://ghcr.io/krateo-platformops/charts")]
    v.write_text(yaml.safe_dump({"ociRepo": "oci://ghcr.io/mirror/charts"}))
    assert ghcr_pull.private_pins(str(tmp_path), str(v), include={"alert-provider"})[0]["repo"] == \
        "oci://ghcr.io/mirror/charts"


def test_yaml_aliases_are_walked_once():
    """A chain of aliases, each doubling the one before: 40 levels would be
    2^40 visits without a visited set."""
    import signal
    doc = "l0: &l0 {image: {repository: ghcr.io/x/y, tag: '1'}}\n" + "".join(
        f"l{i}: &l{i} [*l{i - 1}, *l{i - 1}]\n" for i in range(1, 41))
    values = yaml.safe_load(doc)

    def boom(*_):
        raise TimeoutError("the walk did not finish: aliases are walked more than once")
    old = signal.signal(signal.SIGALRM, boom)
    signal.alarm(20)
    try:
        assert ghcr_pull.images_in_values(values, "0") == ["ghcr.io/x/y:1"]
        # a CR field that names an image through its fields is an image the manifests name (run 35)
        assert ghcr_pull.images_in_manifests([{"spec": values}]) == ["ghcr.io/x/y:1"]
        assert ghcr_pull.images_in_manifests(yaml.safe_load(doc.replace("{image: {repository: ghcr.io/x/y, tag: '1'}}",
                                                                         "{image: ghcr.io/x/y:1}"))) == ["ghcr.io/x/y:1"]
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, old)


def test_the_image_pull_failure_redacts_the_pull_account():
    import subprocess as sp
    from bench import diag606
    pod = {"metadata": {"name": "p", "namespace": "ns"}, "spec": {"containers": [{"name": "c", "image": "ghcr.io/x/c:1"}]},
           "status": {"containerStatuses": [{"name": "c", "state": {"waiting": {
               "reason": "ErrImagePull", "message": f"pulling as {FAKE_GHCR_USER}: 401"}}}]}}

    def run(argv, **kw):
        out = {"items": [pod]} if " get pods" in " ".join(argv) else {"items": []}
        return sp.CompletedProcess(argv, 0, json.dumps(out), "")
    f = diag606.image_pull_failures(diag606.Kube("kc", "gke_p_z_snowplow-bench-x", run=run))
    assert FAKE_GHCR_USER not in f[0]["message"] and "<redacted>" in f[0]["message"]


@pytest.mark.parametrize("env,render", [({"FAKE_PRIVATE_IMAGES": "commented"}, "ok"),
                                        ({"FAKE_PRIVATE_IMAGES": "dynamic"}, "ok")])
def test_what_is_not_a_private_image_component_is_recorded_not_refused(harness, env, render):  # noqa: F811
    """A chart the installer injects no pull Secret into is preflighted too, and
    passes. #1395: the installer's list is rendered, so a comment inside it
    (installer 0.3.616, run 26f) and an entry from a rule over the values read as
    the list they render. (A chart of either kind that does not RENDER refuses the
    run: test_a_component_that_does_not_render_refuses_the_run_before_up.)"""
    env0, state, ambient, tmp = harness
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=dict(env0, **env), capture_output=True,
                       text=True, timeout=300)
    out = p.stdout + p.stderr
    assert p.returncode == 0, out[-3000:]
    pf = json.loads((tmp / "out" / "ghcr-pull-preflight.json").read_text())
    ctl = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-controller"))
    assert ctl["render"].startswith(render) and ctl["error"] is None
    assert pf["private_image_components"] == ["agentgateway-policies", "alert-provider", "core-provider-agent"]
    assert ("the installer's private-image components (inst.privateImageComponents, rendered): "
            "agentgateway-policies, alert-provider, core-provider-agent") in out
    ap = next(c for c in pf["charts"] if c["chart"].endswith("/alert-provider"))
    assert ap["private_image_component"] and ap["error"] is None


@pytest.mark.parametrize("chart", ["agentgateway-controller", "agentgateway-policies"])
def test_a_component_that_does_not_render_refuses_the_run_before_up(harness, chart):  # noqa: F811
    """#1588 follow-up: a component the install runs that does not render with the
    run's values refuses the run before any cluster, by name and with helm's own
    error, whether or not it is a private-image component. Until then one that is
    not was recorded "OK (render failed: ...)" and the run went on: the 0.3.703
    dry passes carried internal-ca-bundle so (target.namespaces empty), which on
    the cluster fails the installer's whole composition render."""
    env0, state, ambient, tmp = harness
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=dict(env0, FAKE_HELM_TEMPLATE_FAIL=chart),
                       capture_output=True, text=True, timeout=300)
    out = p.stdout + p.stderr
    assert p.returncode != 0, out[-3000:]
    assert ("registry FAILED: a component this install runs cannot be rendered with the values the run installs "
            "with") in out, out[-3000:]
    assert (f"component {chart}" in out and "it cannot be rendered with the values the run installs with: "
            f"helm template failed: Error: execution error at ({chart}/templates/hop.yaml:3:4): a required value "
            "is missing") in out, out[-3000:]
    assert "the ghcr pull token does not resolve" not in out, out[-3000:]
    assert "=== step registry ===" in out and "=== step up ===" not in out
    assert not any(c["tool"] == "gcloud" and c["argv"][:3] == ["container", "clusters", "create"]
                   for c in _calls(state))
    pf = json.loads((tmp / "out" / "ghcr-pull-preflight.json").read_text())
    rec = next(c for c in pf["charts"] if c["chart"].endswith("/" + chart))
    assert rec["unrendered"] and rec["render"].startswith("failed: helm template failed: ") and rec["error"]
    assert [c["chart"].rsplit("/", 1)[-1] for c in pf["charts"] if c["unrendered"]] == [chart]
    assert not any(c["unrendered"] for c in pf["charts"] if c["error"] is None)


def test_every_rendered_component_passes_with_no_render_failure(harness):  # noqa: F811
    """The falsifier's other side: the same run with every chart rendering passes the
    registry step, and its record says no chart is unrendered."""
    env0, state, ambient, tmp = harness
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env0, capture_output=True, text=True,
                       timeout=300)
    out = p.stdout + p.stderr
    assert p.returncode == 0, out[-3000:]
    pf = json.loads((tmp / "out" / "ghcr-pull-preflight.json").read_text())
    assert pf["charts"] and not any(c["unrendered"] for c in pf["charts"])
    assert all(c["render"].startswith("ok") for c in pf["charts"] if c["render"]), pf["charts"]


def test_an_init_container_that_cannot_pull_is_named_too():
    import subprocess as sp
    from bench import diag606
    pod = {"metadata": {"name": "p", "namespace": "ns"},
           "spec": {"initContainers": [{"name": "init", "image": "ghcr.io/x/init:1"}],
                    "containers": [{"name": "app", "image": "ghcr.io/x/app:1"}]},
           "status": {"initContainerStatuses": [{"name": "init", "state": {"waiting": {"reason": "ErrImagePull",
                                                                                       "message": "401"}}}],
                      "containerStatuses": [{"name": "app", "state": {"waiting": {"reason": "PodInitializing"}}}]}}

    def run(argv, **kw):
        if " get pods" in " ".join(argv):
            return sp.CompletedProcess(argv, 0, json.dumps({"items": [pod]}), "")
        return sp.CompletedProcess(argv, 0, json.dumps({"items": []}), "")
    f = diag606.image_pull_failures(diag606.Kube("kc", "gke_p_z_snowplow-bench-x", run=run))
    assert [(x["pod"], x["container"], x["image"], x["reason"], x["pull_secrets"]) for x in f] == [
        ("ns/p", "init", "ghcr.io/x/init:1", "ErrImagePull", [])]


@pytest.mark.parametrize("mode,kubelet", [("backoff", None), ("missing_secret", "Unable to retrieve some image pull "
                                                                              "secrets (krateo-registry-image-pull)")])
def test_an_image_that_cannot_be_pulled_is_the_platform_failures_name(harness, mode, kubelet):  # noqa: F811
    """Run 19 attempt 2: the hop pods sat in ImagePullBackOff for 43 min and
    the step said only "timeout". The pod, its image and the pull Secret it
    references are named at the poll it appears and ARE the failure's
    reason; a Secret the kubelet cannot retrieve is said so (read from the
    events: Secrets are never read)."""
    env, state, ambient, tmp = harness
    env = dict(env, FAKE_IMAGE_PULL=mode, FAKE_INSTALLER_READY="0", PLATFORM_TIMEOUT_S="1",
               PLATFORM_POLL_S="0.2")
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True,
                       timeout=300)
    out = p.stdout + p.stderr
    assert p.returncode != 0
    line = ("krateo-system/agentgateway-policies-ui-token-hop-7d9f-x2 [hop] "
            "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18: ImagePullBackOff "
            "(image-pull Secrets referenced: krateo-registry-image-pull")
    assert f"[platform] IMAGE PULL FAILING: {line}" in out
    assert f"platform FAILED: image pull: {line}" in out, out[-3000:]
    assert (f"; kubelet: {kubelet}" in out) if kubelet else ("kubelet:" not in out)
    rec = [json.loads(ln) for ln in (tmp / "out" / "command-failures.jsonl").read_text().splitlines()]
    assert any(r["step"] == "platform" and r["what"].startswith("platform FAILED: image pull: ") for r in rec)


def test_without_an_image_pull_failure_the_platform_failure_names_what_is_not_ready(harness):  # noqa: F811
    env, state, ambient, tmp = harness
    env = dict(env, FAKE_INSTALLER_READY="0", PLATFORM_TIMEOUT_S="1", PLATFORM_POLL_S="0.2")
    p = subprocess.run(["bash", str(BENCH_DIR / "run606.sh")], env=env, capture_output=True, text=True,
                       timeout=300)
    out = p.stdout + p.stderr
    assert "platform FAILED: not Ready after 1s: " in out and "IMAGE PULL" not in out


def test_check_never_names_the_token(tmp_path):
    f = _file(tmp_path, GOOD)
    assert ghcr_pull.check(str(f)) is None
    assert ghcr_pull.creds(str(f)) == (FAKE_GHCR_USER, FAKE_GHCR_TOKEN)
    f.chmod(0o640)
    assert FAKE_GHCR_TOKEN not in ghcr_pull.check(str(f))


# ── #1041 review round 3 ──────────────────────────────────────────────────

def _yaml_heavy_chart(sub_bytes, nsub=2):
    """The review's M1 probe shape: a small chart whose subcharts each carry
    a values.yaml of ordinary structured YAML (`kN: {a: 1, b: [x, y]}`)."""
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        def add(name, body):
            ti = tarfile.TarInfo(name)
            ti.size = len(body)
            tf.addfile(ti, io.BytesIO(body))
        add("c/Chart.yaml", b"apiVersion: v2\nname: c\nversion: 1.0.0\n")
        add("c/values.yaml", b"a: 1\n")
        line = "k{}: {{a: 1, b: [x, y]}}\n"
        for j in range(nsub):
            body, k = [], 0
            size = 0
            while size + len(line.format(k)) <= sub_bytes:
                body.append(line.format(k))
                size += len(body[-1])
                k += 1
            add(f"c/charts/s{j}/Chart.yaml", f"apiVersion: v2\nname: s{j}\nversion: 1.0.0\n".encode())
            add(f"c/charts/s{j}/values.yaml", "".join(body).encode())
    return buf.getvalue()


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 5` on the wall clock
def test_the_reviews_yaml_heavy_chart_is_refused_before_any_parse(monkeypatch):
    """Round 3, M1: two 5 MiB values.yaml (within helm's own limits) took
    941 s and +496 MiB to parse. All of a chart's Chart.yaml + values.yaml
    together are capped at 16 x the largest real total, counted before any
    is parsed: refused at once, the parse never run."""
    import time
    data = _yaml_heavy_chart(5 * 1024 * 1024 - 64)
    parsed = []
    real = ghcr_pull._yaml_loader
    monkeypatch.setattr(ghcr_pull, "_yaml_loader", lambda: parsed.append(1) or real())
    t0 = time.monotonic()
    with pytest.raises(ghcr_pull._Refused, match=r"more than its 2572816 byte parse cap \(16 x the largest real total\)"):
        ghcr_pull.read_chart_files(data)
    assert time.monotonic() - t0 < 5 and not parsed
    assert ghcr_pull.CHART_PARSED_MAX == 16 * 160_801
    # just under the cap, the same shape is read whole
    under = ghcr_pull.read_chart_files(_yaml_heavy_chart((ghcr_pull.CHART_PARSED_MAX - 400) // 2))
    assert under[4] <= ghcr_pull.CHART_PARSED_MAX and len(under[1]["c/charts/s0"]) == 49_896


def test_a_chart_over_its_parse_cap_is_refused_through_chart_images(monkeypatch):
    monkeypatch.setattr(ghcr_pull, "CHART_PARSED_MAX", 10)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] and "byte parse cap" in r["error"], r


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 5` on the wall clock
def test_the_chart_files_are_read_within_their_own_bound(monkeypatch):
    """Rounds 3-4, M1/M1b: the tar walk and the parse run WHOLE in a child
    killed at PARSE_BOUND_S (counted in the step's bound): a bound no child
    can answer within is the refusal, at once."""
    import time
    monkeypatch.setattr(ghcr_pull, "PARSE_BOUND_S", 0.001)
    t0 = time.monotonic()
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] and "its chart files were not read within their 0.001 s bound" in r["error"], r
    assert time.monotonic() - t0 < 5


def test_the_render_reads_only_the_tail_of_helms_stderr(tmp_path):
    """Round 3, R28: render() itself (not only _tail) reads helm's reason
    from the end of its stderr: a 32 MiB stderr costs nearly nothing."""
    import tracemalloc
    helm = tmp_path / "helm"
    helm.write_text("#!/bin/sh\ncat > /dev/null\nhead -c 33554432 /dev/zero | tr '\\0' x >&2\n"
                    "printf '\\nError: the real reason\\n' >&2\nexit 1\n")
    helm.chmod(0o755)
    tracemalloc.start()
    with pytest.raises(ghcr_pull._Refused, match="^helm template failed: Error: the real reason$"):
        ghcr_pull.render(b"chart", "rel", {}, str(helm))
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert peak < 32 * 1024 * 1024 // 8, peak


def test_a_helm_that_exits_before_reading_its_values_is_a_render_failure(tmp_path):
    """Round 3 (info): a helm that never reads -f - breaks the values pipe;
    that is helm failing (its own reason), never an unreadable chart."""
    helm = tmp_path / "helm"
    helm.write_text("#!/bin/sh\necho 'Error: no such chart' >&2\nexit 1\n")
    helm.chmod(0o755)
    big = {"k": "v" * (1 << 20)}                         # past any pipe buffer: the write must break
    with pytest.raises(ghcr_pull._Refused, match="^helm template failed: Error: no such chart$"):
        ghcr_pull.render(b"chart", "rel", big, str(helm))
    ok = tmp_path / "helm0"                              # exits 0 without reading: no render from it
    ok.write_text("#!/bin/sh\nexit 0\n")
    ok.chmod(0o755)
    with pytest.raises(ghcr_pull._Refused, match="exited without reading its values"):
        ghcr_pull.render(b"chart", "rel", big, str(ok))


def test_the_caps_input_is_the_largest_real_measurement():
    """Round 3, R31: REAL_LARGEST is not a hand-copied number on its own: it
    is the largest of each measurement in the committed record of the real
    charts (tests/fixtures/ghcr_measured_0_3_754.json, the preflight's own
    `measured` over installer 0.3.754)."""
    rec = json.load(open(os.path.join(os.path.dirname(__file__), "fixtures", "ghcr_measured_0_3_754.json")))
    largest = {}
    for c in rec["charts"]:
        for k, v in c["measured"].items():
            key = ghcr_pull.MEASURED_INPUT[k]
            largest[key] = max(largest.get(key, 0), v)
    assert largest == ghcr_pull.REAL_LARGEST


def test_a_measurement_over_its_input_is_reported_not_refused():
    """Round 3, R31: a run whose chart measures over REAL_LARGEST says so (the
    16 x margin is over a stale input), in the record and as a report line."""
    big = ghcr_pull.REAL_LARGEST["render"] + 1
    charts = [{"chart": "oci://ghcr.io/o/c", "version": "1.0.0",
               "measured": {"blob": 1, "largest_file": 1, "inflated": 1, "parsed": 1, "render": big}},
              {"chart": "oci://ghcr.io/o/d", "version": "2.0.0", "measured": None}]
    st = ghcr_pull.stale_inputs(charts)
    assert st == [{"chart": "oci://ghcr.io/o/c", "version": "1.0.0", "measured": "render", "value": big,
                   "input": "render", "real_largest": ghcr_pull.REAL_LARGEST["render"]}]
    (line,) = ghcr_pull.stale_notes(st)
    assert line.startswith("[ghcr] NOTE: oci://ghcr.io/o/c 1.0.0 measured render") and "reported, not refused" in line
    at = [dict(charts[0], measured={k: ghcr_pull.REAL_LARGEST[ghcr_pull.MEASURED_INPUT[k]]
                                    for k in ghcr_pull.MEASURED_INPUT})]
    assert ghcr_pull.stale_inputs(at) == []                # AT the input is not over it



# ── #1041 review round 4 ──────────────────────────────────────────────────

def _empty_values_chart(n):
    """The review's M1b shape: n EMPTY charts/sN/values.yaml (no byte to count)."""
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        ti = tarfile.TarInfo("c/Chart.yaml")
        body = b"apiVersion: v2\nname: c\nversion: 1.0.0\n"
        ti.size = len(body)
        tf.addfile(ti, io.BytesIO(body))
        for i in range(n):
            tf.addfile(tarfile.TarInfo(f"c/charts/s{i}/values.yaml"), io.BytesIO(b""))
    return buf.getvalue()


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 2` on the wall clock
def test_zero_byte_files_are_counted_by_the_member_cap():
    """Round 4, M1b: 2,000,000 empty values.yaml (parsed = 38 B) took 69 s
    and +619 MiB. Every member counts against 16 x the largest real chart's
    member count (269, kagent 0.1.27), header by header: refused
    as soon as the cap is passed, not after the walk."""
    import time
    data = _empty_values_chart(200_000)
    t0 = time.monotonic()
    with pytest.raises(ghcr_pull._Refused, match=r"more than its 4304 member cap \(16 x the largest real chart's\)"):
        ghcr_pull.read_chart_files(data)
    assert time.monotonic() - t0 < 2
    assert ghcr_pull.CHART_MEMBERS_MAX == 16 * 269
    # at the cap it is read: the cap is the rule, not the shape
    charts, vals, _, _, parsed, members, _ = ghcr_pull.read_chart_files(_empty_values_chart(1999))
    assert (members, parsed, len(vals)) == (2000, 38, 1999)


def test_the_member_cap_reaches_the_reader_through_chart_images(monkeypatch):
    monkeypatch.setattr(ghcr_pull, "CHART_MEMBERS_MAX", 3)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] and "more than its 3 member cap" in r["error"], r


@pytest.mark.serial  # #1166/#1174: asserts `time.monotonic() - t0 < 2` on the wall clock
def test_a_parse_past_its_bound_leaves_no_work_running():
    """Round 4, M1b: the bound stops the WORK, not only the wait. A parse
    that needs seconds (just under the parse cap) given 0.5 s: the answer
    comes at the bound, and its child is gone with it: no process, no CPU
    left running (a thread under _call ran on for 57 s)."""
    import multiprocessing
    import time
    data = _yaml_heavy_chart((ghcr_pull.CHART_PARSED_MAX - 400) // 2)
    t0 = time.monotonic()
    with pytest.raises(ghcr_pull._Refused, match="^late$"):
        ghcr_pull._in_child("read_chart_files", (data, ghcr_pull.chart_caps()), 0.5, "late")
    assert time.monotonic() - t0 < 2
    assert multiprocessing.active_children() == []
    # given its time, the same child answers whole
    out = ghcr_pull._in_child("read_chart_files", (data, ghcr_pull.chart_caps()), 120, "late")
    assert out[4] <= ghcr_pull.CHART_PARSED_MAX and multiprocessing.active_children() == []


def test_a_values_file_nested_past_the_recursion_limit_is_a_named_refusal():
    """Round 4 (info): a values.yaml nested 1,000 deep made RecursionError
    escape chart_images (a traceback). It is a named refusal: past NEST_MAX,
    read from the parse's events, never from Python's recursion limit
    (#1356: the walk that ran to the limit starved whatever else ran there)."""
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", FAKE_CHART_DEEP, FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] and ghcr_pull.DEEP in r["error"] and "values.yaml: " in r["error"], r


def _nested(n, leaf):
    """`leaf` under n nested maps (n >= 1), built without recursion."""
    o = leaf
    for _ in range(n):
        o = {"a": o}
    return o


def _deepest_stack(fn):
    """fn()'s answer, and the most frames of bench/ghcr_pull.py on this thread's stack at once
    while it ran (its own frames only: a finalizer the collector runs meanwhile is not the walk's)."""
    import sys
    deepest, mine = [0], ghcr_pull.__file__

    def prof(frame, event, arg):
        if event == "call":
            n, f = 0, frame
            while f is not None:
                n, f = n + (f.f_code.co_filename == mine), f.f_back
            deepest[0] = max(deepest[0], n)
    sys.setprofile(prof)
    try:
        out = fn()
    finally:
        sys.setprofile(None)
    return out, deepest[0]


def test_the_walks_take_no_stack_from_the_documents_depth():
    """#1356 root cause: the walks over a chart's data recursed one frame a
    level, so a document 1,000 deep ran the stack to Python's limit; whatever
    else ran there (a finalizer the collector picked that moment for, then
    pytest's hook reporting it) failed: "Failed to process unraisable
    exception" in the parallel suite. The walks keep a stack of their own:
    the deepest Python stack is the same for a document 3 and 5,000 deep (5,000:
    past the recursion limit, the old walks raised RecursionError). So for
    what the preflight does with values (_merge, with_markers, _dump_yaml:
    deepcopy and safe_dump recursed, near 400-500 levels, under NEST_MAX)."""
    img = {"image": {"repository": "ghcr.io/x/y", "tag": "1"}}
    pod = {"containers": [{"image": "ghcr.io/x/y:1"}]}
    cap = ghcr_pull.NEST_MAX
    for fn, leaf, want, deep_n in (
            (lambda o, n: ghcr_pull.images_in_values(o, "0"), img, ["ghcr.io/x/y:1"], 5000),
            (lambda o, n: ghcr_pull.images_in_manifests(o), {"image": "ghcr.io/x/y:1"}, ["ghcr.io/x/y:1"], 5000),
            (lambda o, n: [p["images"] for p in ghcr_pull.pods([o])], pod, [["ghcr.io/x/y:1"]], 5000),
            (lambda o, n: _bottom(ghcr_pull._merge(o, _nested(n, {"b": 2, "x": None}))), {"x": 1, "c": 3},
             {"b": 2, "c": 3}, 5000),
            (lambda o, n: _bottom(ghcr_pull.with_markers(o, [["a"] * n + ["s"]])), {"t": 1},
             {"t": 1, "s": [{"name": ghcr_pull.marker(0)}]}, 5000),
            (lambda o, n: _bottom(ghcr_pull._load_yaml(ghcr_pull._dump_yaml(o))), {"t": [1, "1"]},
             {"t": [1, "1"]}, cap - 2)):     # 638 maps + the leaf map + its list: NEST_MAX
        shallow, s_depth = _deepest_stack(lambda: fn(_nested(3, leaf), 3))
        deep, d_depth = _deepest_stack(lambda: fn(_nested(deep_n, leaf), deep_n))
        assert shallow == deep == want
        assert d_depth == s_depth, (d_depth, s_depth)


def _bottom(o):
    """What _nested put under its maps."""
    while isinstance(o, dict) and list(o) == ["a"]:
        o = o["a"]
    return o


def test_merge_and_markers_leave_their_inputs_as_they_are():
    base, over = {"a": {"b": 1, "c": {"d": 2}}, "k": [1]}, {"a": {"c": {"d": None, "e": 3}}, "z": 0}
    b0, o0 = json.dumps(base, sort_keys=True), json.dumps(over, sort_keys=True)
    assert ghcr_pull._merge(base, over) == {"a": {"b": 1, "c": {"e": 3}}, "k": [1], "z": 0}
    v = {"a": {"image": {"pullSecrets": ["old"]}, "x": 1}}
    v0 = json.dumps(v, sort_keys=True)
    got = ghcr_pull.with_markers(v, [["a", "image", "pullSecrets"], ["a", "other", "pullSecrets"], ["n", "p"]])
    assert got == {"a": {"image": {"pullSecrets": [{"name": ghcr_pull.marker(0)}]}, "x": 1,
                         "other": {"pullSecrets": [{"name": ghcr_pull.marker(1)}]}},
                   "n": {"p": [{"name": ghcr_pull.marker(2)}]}}
    assert (json.dumps(base, sort_keys=True), json.dumps(over, sort_keys=True), json.dumps(v, sort_keys=True)) == \
        (b0, o0, v0)


def test_the_values_dump_is_safe_dumps():
    """What helm reads on stdin is, byte for byte, what yaml.safe_dump wrote (keys sorted when they
    sort, quoting, a map met twice anchored then aliased)."""
    import datetime
    shared = {"k": [1, 2]}
    for v in ({"b": [1, "x", None, True, "1", "yes", 1.5, {}, "", "0012", "~", "a: b", "- x", " lead"],
               "a": {"image": {"repository": "r", "tag": ""}}, "c": [], "d": "multi\nline",
               "f": datetime.date(2024, 1, 1), "é": "ünï", 3: "an int key: unsorted", "z": b"\x00"},
              {"p": shared, "q": shared, "r": [shared]}, {}, FAKE_CHART_VALUES):
        assert ghcr_pull._dump_yaml(v) == yaml.safe_dump(v)


def test_pods_keep_the_manifests_order():
    """The iterative walk meets the pods in the order the recursive one did: depth first, in
    document, key and list order, an alias once."""
    def pod(n):
        return {"containers": [{"image": f"ghcr.io/x/{n}:1"}]}
    a = pod("a")
    docs = [{"kind": "Deployment", "spec": {"template": {"spec": pod("b")}}, "z": a},
            {"kind": "Job", "spec": {"jobTemplate": a, "x": [pod("c"), pod("d"), {"y": [pod("e"), pod("f")]}]}},
            {"kind": "List", "items": [pod("g"), pod("h"), pod("i")]}]
    assert [p["images"][0].split("/")[2] for p in ghcr_pull.pods(docs)] == \
        ["b:1", "a:1", "c:1", "d:1", "e:1", "f:1", "g:1", "h:1", "i:1"]


def _deep_yaml(n):
    """A document n maps deep (the top one counted)."""
    return "a: " + "{a: " * (n - 1) + "1" + "}" * (n - 1) + "\n"


@pytest.mark.parametrize("loader", ["SafeLoader", "CSafeLoader"])
def test_the_nesting_cap_is_its_own_bound_not_the_interpreters(loader):
    """NEST_MAX deep is read; one level more is refused by name, before any document is built
    (the depth is read from the parser's events, which either parser gives without recursing).
    The cap is 16 x the deepest real document (#1356), that input re-checked by every run."""
    import yaml
    L = getattr(yaml, loader)
    assert ghcr_pull.NEST_MAX == 16 * ghcr_pull.REAL_LARGEST["deepest"] == 640 == ghcr_pull.CAPS["nest_max"]
    assert ghcr_pull._nest_check(_deep_yaml(ghcr_pull.NEST_MAX), L) == ghcr_pull.NEST_MAX
    with pytest.raises(ghcr_pull._Refused, match="^" + re.escape(f"values.yaml: {ghcr_pull.DEEP}") + "$"):
        ghcr_pull._nest_check(_deep_yaml(ghcr_pull.NEST_MAX + 1), L, "values.yaml: ")
    # a later document is measured on its own, and a list nests as a map does
    assert ghcr_pull._nest_check("---\n" + _deep_yaml(5) + "---\n" + _deep_yaml(ghcr_pull.NEST_MAX), L) == \
        ghcr_pull.NEST_MAX
    with pytest.raises(ghcr_pull._Refused):
        ghcr_pull._nest_check("x: " + "[" * ghcr_pull.NEST_MAX + "]" * ghcr_pull.NEST_MAX + "\n", L)


@pytest.mark.parametrize("doc,deepest", [
    ("1\n", 0), ("a: 1\n", 1), ("[]\n", 1), ("a: [{b: 1}, 2]\n", 3),
    # the deepest is the closed node's own deepest, carried up through each level that closes: a shallow
    # sibling after a deep one does not lower it
    ("a: {b: {c: [1]}}\nd: 1\n", 4), ("a: [[[[x]]], [y]]\nb: {c: 1}\n", 5),
    # an alias counts what it names, nested anchors included: x is 3 deep, aliased 2 deep
    ("a: &x {b: {c: [1]}}\nd: {e: *x}\n", 5), ("a: &x {b: {c: [1]}}\nd: {e: [*x]}\n", 6),
    ("a: &s 1\nb: [*s]\n", 2), ("---\na: [1]\n---\nb: {c: {d: 1}}\n", 3),
    ("---\nb: {c: {d: 1}}\n---\na: [1]\n---\nz\n", 3)])  # the deepest document first: the max, not the last
def test_the_depth_read_is_the_documents_as_built(doc, deepest):
    import yaml
    assert ghcr_pull._nest_check(doc, ghcr_pull._yaml_loader()) == deepest

    def built_depth(o):                    # the built document's depth, walked here with a stack of its own
        best, todo = 0, [(o, 1)]
        while todo:
            x, d = todo.pop()
            if isinstance(x, (dict, list)):
                best = max(best, d)
                todo += [(v, d + 1) for v in (x.values() if isinstance(x, dict) else x)]
        return best
    assert max(built_depth(d) for d in yaml.load_all(doc, Loader=ghcr_pull._yaml_loader())) == deepest  # noqa: S506


def test_an_alias_counts_the_depth_of_what_it_names():
    """A chain of aliases builds depth no single event shows. Each link here wraps the one before
    TWO levels down (a list in an anchored map), so the depth of each anchor is carried up through
    a level that closes: link n builds 2n + 2. 319 links: exactly NEST_MAX, read; 320: 642, refused."""
    L = ghcr_pull._yaml_loader()

    def chain(links):          # l0 is a map 2 deep under the top one (its height 1)
        return "l0: &l0 {a: 1}\n" + "".join(f"l{i}: &l{i} {{x: [*l{i - 1}]}}\n" for i in range(1, links + 1))
    assert ghcr_pull._nest_check(chain(1), L) == 4 and ghcr_pull._nest_check(chain(2), L) == 6
    assert ghcr_pull._nest_check(chain(319), L) == ghcr_pull.NEST_MAX
    with pytest.raises(ghcr_pull._Refused, match="nests deeper"):
        ghcr_pull._nest_check(chain(320), L)
    # and one level down: each link a bare list (as run 26's review shape)
    flat = "l0: &l0 {a: 1}\n" + "".join(f"l{i}: &l{i} [*l{i - 1}]\n" for i in range(1, ghcr_pull.NEST_MAX - 1))
    assert ghcr_pull._nest_check(flat, L) == ghcr_pull.NEST_MAX
    with pytest.raises(ghcr_pull._Refused, match="nests deeper"):
        ghcr_pull._nest_check(flat + f"l{ghcr_pull.NEST_MAX - 1}: [*l{ghcr_pull.NEST_MAX - 2}]\n", L)


def test_helm_output_past_the_nesting_cap_is_a_named_refusal():
    with pytest.raises(ghcr_pull._Refused, match="^helm template rendered YAML: it nests deeper"):
        ghcr_pull._in_child("_parse_manifests", (_deep_yaml(ghcr_pull.NEST_MAX + 1).encode(),), 60, "late")
    docs, deepest = ghcr_pull._in_child("_parse_manifests", (_deep_yaml(ghcr_pull.NEST_MAX).encode(),), 60, "late")
    assert len(docs) == 1 and deepest == ghcr_pull.NEST_MAX


def test_every_run_measures_its_depths_and_says_when_one_is_over_the_input():
    """Review MEDIUM: REAL_LARGEST["deepest"] is a measured input like the sizes: each chart's
    `measured` carries `deepest` (its own files) and `render_deepest` (its render), and a run whose
    chart nests deeper than the input says so (a NOTE, in levels), as for any stale input."""
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM)
    assert r["error"] is None and r["render_error"] is None, r
    m = r["measured"]
    assert isinstance(m["deepest"], int) and m["deepest"] >= 2 and isinstance(m["render_deepest"], int), m
    over = ghcr_pull.REAL_LARGEST["deepest"] + 1
    for key in ("deepest", "render_deepest"):
        charts = [{"chart": "oci://ghcr.io/o/c", "version": "1.0.0", "measured": dict(m, **{key: over})}]
        st = ghcr_pull.stale_inputs(charts)
        assert [(x["measured"], x["input"], x["value"]) for x in st] == [(key, "deepest", over)], st
        (line,) = ghcr_pull.stale_notes(st)
        assert f"measured {key} = {over} levels, over the caps' measured input REAL_LARGEST['deepest'] = " \
               f"{ghcr_pull.REAL_LARGEST['deepest']} levels" in line, line
    at = [{"chart": "c", "version": "1", "measured": dict(m, deepest=over - 1, render_deepest=over - 1)}]
    assert ghcr_pull.stale_inputs(at) == []


def test_no_libyaml_is_a_named_refusal(monkeypatch):
    """Review 4a: PyYAML's pure-Python composer recurses two frames a level (Python's limit near 490,
    under NEST_MAX), its representer a few: without libyaml the preflight refuses by name."""
    import yaml
    data = _deep_chart_blob()
    monkeypatch.delattr(yaml, "CSafeLoader")
    monkeypatch.delattr(yaml, "CSafeDumper")
    for fn in (lambda: ghcr_pull.read_chart_files(data), lambda: ghcr_pull._parse_manifests(b"a: 1\n"),
               lambda: ghcr_pull._load_yaml("a: 1\n"), lambda: ghcr_pull._dump_yaml({"a": 1})):
        with pytest.raises(ghcr_pull._Refused, match="^libyaml not available: this PyYAML has no CSafe"):
            fn()


def _deep_chart_blob(values=b"a: 1\n"):
    import io
    import tarfile
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for n, body in (("c/Chart.yaml", b"apiVersion: v2\nname: c\nversion: 1.0.0\n"), ("c/values.yaml", values)):
            ti = tarfile.TarInfo(n)
            ti.size = len(body)
            tf.addfile(ti, io.BytesIO(body))
    return buf.getvalue()


def test_every_yaml_the_preflight_reads_is_within_the_cap(tmp_path, capsys):
    """Review 4b: the installer's files and the bench's values are read by the same guarded
    reader as a chart's (_load_yaml): a values file past NEST_MAX is refused by name before
    anything is built, never PyYAML's recursive composer."""
    argv = _installer(tmp_path)
    v = argv[argv.index("--values") + 1]
    with open(v, "w") as fh:
        fh.write(_deep_yaml(ghcr_pull.NEST_MAX + 1))
    assert ghcr_pull.main(argv) == 2
    assert f"refusing: {v}: {ghcr_pull.DEEP}" in capsys.readouterr().err
    with open(v, "w") as fh:
        fh.write("features: {}\n")
    for f, name in (("values.yaml", "the installer's values.yaml"),
                    ("files/component-pins.yaml", "the installer's files/component-pins.yaml")):
        p = tmp_path / "installer" / f
        good = p.read_text()
        p.write_text(_deep_yaml(ghcr_pull.NEST_MAX + 1))
        assert ghcr_pull.main(argv) == 2
        assert f"refusing: {name}: {ghcr_pull.DEEP}" in capsys.readouterr().err
        p.write_text(good)
    # a chart's own files: their deepest recorded
    assert ghcr_pull.read_chart_files(_deep_chart_blob(_deep_yaml(10).encode()))[6] == 10


def test_a_child_that_dies_or_fails_is_a_refusal_never_a_hang():
    with pytest.raises(ghcr_pull._Refused, match="^helm template rendered no YAML: "):
        ghcr_pull._in_child("_parse_manifests", (b"\xff\xfe",), 60, "late")
    with pytest.raises(ghcr_pull._Refused, match="^KeyError"):
        ghcr_pull._in_child("_no_such_reader", (), 60, "late")


# ─── run 25: NO ANSWER is not "does not resolve" ────────────────────────────
#
# Run 25's N1 refused the whole run: "oci://ghcr.io/krateo-blueprints/charts/github-provider-kog:0.7.4:
# its images unreadable: no whole answer within its 30 s bound", while run 24's identical check, with
# the same pin, had passed minutes earlier from another region. A timeout says nothing of the token.

def _installer(tmp_path, charts=(("agentgateway-controller", "0.2.0"), ("agentgateway-policies", "0.2.18"))):
    """A pulled installer whose pins are `charts` (in the fake registry's agentiko repo), all on."""
    root = tmp_path / "installer"
    (root / "files").mkdir(parents=True)
    (root / "templates").mkdir()
    (root / "Chart.yaml").write_text("apiVersion: v2\nname: installer\nversion: 0.3.468\n")
    # #1395: the installer's private-image list is rendered; this one names a component none of
    # these tests pins
    (root / "templates" / "_helpers.tpl").write_text(
        '{{- define "inst.coreFeatures" -}}{{- end -}}\n'
        '{{- define "inst.privateImageComponents" -}}\ncomponents:\n- name: core-provider-agent\n'
        '  path: [mcpServers, chartGate, imagePullSecrets]\n{{- end -}}\n')
    (root / "files" / "component-pins.yaml").write_text(yaml.safe_dump({"components": [
        {"name": c, "version": v, "repo": AGW} for c, v in charts]}))
    (root / "values.yaml").write_text(yaml.safe_dump({"features": {}}))
    v = tmp_path / "v.yaml"
    v.write_text(yaml.safe_dump({"features": {}}))
    env = tmp_path / "ghcr-pull.env"
    env.write_text(GOOD)
    env.chmod(0o600)
    return ["preflight", "--env-file", str(env), "--installer-pulled", str(tmp_path), "--values", str(v),
            "--out", str(tmp_path / "pf.json"), "--helm", HELM]


def _flaky(monkeypatch, match, *, times, exc):
    """ghcr_pull._OPEN, failing the first `times` requests whose URL (and method) `match` accepts with
    `exc()` (times=None: every one). Returns the per-kind count of failures it gave."""
    import urllib.error
    real, seen = ghcr_pull._OPEN, {"n": 0}

    def opener(req, timeout=None):
        if match(req) and (times is None or seen["n"] < times):
            seen["n"] += 1
            raise exc()
        return real(req, timeout=timeout)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)
    return seen


def _timeout():
    import urllib.error
    return urllib.error.URLError(TimeoutError("timed out"))


def _small_bounds(monkeypatch, http=0.5, blob=0.5, parse=8.0, render=8.0):
    for k, v in (("HTTP_BOUND_S", http), ("BLOB_BOUND_S", blob), ("PARSE_BOUND_S", parse), ("RENDER_BOUND_S", render)):
        monkeypatch.setattr(ghcr_pull, k, v)


def _is_chart_manifest_get(req):
    return req.get_method() == "GET" and "/manifests/" in req.full_url and "agentgateway-policies" in req.full_url


def test_a_call_with_no_answer_is_asked_again_within_the_steps_bound(monkeypatch, tmp_path, capsys):
    """Run 25's shape: one chart's manifest read gets no answer once (a timeout), and the run is NOT
    refused: its reference is asked again within the step's own bound, and answers."""
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=1, exc=_timeout)
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == 0, err[-2000:]
    assert seen["n"] == 1
    pf = json.loads((tmp_path / "pf.json").read_text())
    pol = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-policies"))
    assert pol["error"] is None and pol["attempts"] == 2 and not pol["no_answer"]
    assert pf["bound_s"] == 2 * (4 * 0.5 + 0.5 + 8 + 8) + len(pf["images"]) * 2 * 0.5   # the bound it derived


@pytest.mark.serial  # asserts the step ends within its bound on the wall clock
def test_no_answer_until_the_bound_is_spent_is_said_as_no_answer_naming_the_call(monkeypatch, tmp_path, capsys):
    """A registry that never answers the manifest read (a reset at once, every time): asked again only
    while the bound holds a whole attempt of it, each attempt counted at its whole bound, never past
    the step's bound; then refused as NO ANSWER from the manifest read (exit 4), never as "does not
    resolve"."""
    import time
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=ConnectionResetError)
    t0 = time.monotonic()
    rc = ghcr_pull.main(_installer(tmp_path))
    took = time.monotonic() - t0
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_NO_ANSWER == 4, err[-2000:]
    assert "does not resolve" not in err
    assert "refusing: NO ANSWER from the registry within the step's " in err
    pol = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-policies"))
    assert pol["no_answer"] and pol["attempts"] >= 2 and pol["attempts"] == seen["n"]
    assert ("agentgateway-policies:0.2.18: its images unknown: no answer from the manifest read (the connection "
            "ended (ConnectionResetError))") in pol["error"]
    assert pol["error"].endswith(f"; {pol['attempts']} attempt(s), the step's {pf['bound_s']:g} s bound spent: "
                                 f"whether the token resolves it is unknown")
    # each attempt counted at its whole bound, so the retries follow from the bound, and the bound holds
    assert pol["attempts"] <= pf["bound_s"] / ghcr_pull.HTTP_BOUND_S
    assert took <= pf["bound_s"] + 5, (took, pf["bound_s"])


def test_the_registrys_own_answer_is_never_asked_again(monkeypatch, tmp_path, capsys):
    """A 403 is the registry's answer: refused as before (exit 3, "does not resolve"), at its first
    attempt."""
    import urllib.error
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=None,
                  exc=lambda: urllib.error.HTTPError("u", 403, "Forbidden", {}, None))
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED == 3 and seen["n"] == 1
    assert "refusing: the ghcr pull token does not resolve every chart and image this install pulls: " in err
    assert "HTTP 403 Forbidden" in err


@pytest.mark.parametrize("what,match,exc", [
    ("token exchange", lambda r: "/token" in r.full_url, _timeout),
    ("manifest read", _is_chart_manifest_get, ConnectionResetError),
    ("chart blob read", lambda r: "/blobs/" in r.full_url, _timeout),
    ("manifest read", _is_chart_manifest_get,
     lambda: __import__("urllib.error").error.HTTPError("u", 503, "Service Unavailable", {}, None)),
])
def test_no_answer_names_the_call_that_got_none(monkeypatch, what, match, exc):
    """Which call got no answer: the token exchange, the manifest read, the chart blob read (a 503
    is no answer too: the registry said it cannot answer now)."""
    _flaky(monkeypatch, match, times=None, exc=exc)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=ghcr_pull.Budget(sleep=lambda s: None))
    assert r["no_answer"] and f"its images unknown: no answer from the {what} (" in r["error"], r["error"]


def test_no_answer_from_the_chart_files_read_and_helm_template_is_named(monkeypatch, tmp_path):
    slow = tmp_path / "helm"
    slow.write_text("#!/bin/sh\nexec sleep 30\n")
    slow.chmod(0o755)
    monkeypatch.setattr(ghcr_pull, "RENDER_BOUND_S", 1.0)
    b = ghcr_pull.Budget(sleep=lambda s: None)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, str(slow),
                               budget=b)
    assert r["render_no_answer"] and r["render_error"] == (
        "no answer from the helm template (helm template did not finish within its 1 s bound)")
    monkeypatch.setattr(ghcr_pull, "PARSE_BOUND_S", 0.001)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=b)
    assert r["no_answer"] and "no answer from the chart files read (its chart files were not read within" in r["error"]


def test_an_image_with_no_answer_is_named_too(monkeypatch):
    _flaky(monkeypatch, lambda r: r.get_method() == "HEAD", times=None, exc=_timeout)
    why = ghcr_pull.resolve_image("ghcr.io/krateo-agentiko/ui-token-hop:0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN,
                                  ghcr_pull.Budget(sleep=lambda s: None))
    assert why.no_answer and why == "ghcr.io/krateo-agentiko/ui-token-hop:0.2.18: no answer from the manifest read (timed out)"


def test_the_phase_retries_the_least_tried_and_stops_when_the_bound_cannot_hold_another():
    """_phase on a clock of its own: each attempt costs its share; three items, one never answered:
    it is asked again while what is left holds a share, never past the bound."""
    t = [0.0]
    b = ghcr_pull.Budget(clock=lambda: t[0], sleep=lambda s: None)

    def one(x):
        t[0] += 1.0 if x != "dark" else 10.0          # "dark" counts its whole share each time
        return {"x": x, "no_answer": x == "dark"}
    out, tries = ghcr_pull._phase(b, ["a", "dark", "c"], 10.0, one, lambda r: r["no_answer"])
    # 30 s bound; the first pass took 12 s; 18 s left holds one more share (10), then 8 s does not
    assert tries == [1, 2, 1] and t[0] == 22.0 and t[0] <= b.total == 30.0
    assert [r["x"] for r in out] == ["a", "dark", "c"]


# ─── #1335 final review: every "no answer" the transport can give, and the claims the PR makes ──

def _ssl_reason(reason):
    import ssl
    e = ssl.SSLError(1, f"[SSL: {reason}] {reason.lower()}")
    e.reason = reason
    return e


@pytest.mark.parametrize("exc,want", [
    (lambda: __import__("urllib.error").error.URLError(__import__("ssl").SSLEOFError(8, "EOF occurred")),
     "the TLS connection ended (SSLEOFError)"),
    (lambda: __import__("urllib.error").error.URLError(_ssl_reason("UNEXPECTED_EOF_WHILE_READING")),
     "the TLS connection ended (SSLError: UNEXPECTED_EOF_WHILE_READING)"),
    (lambda: _ssl_reason("UNEXPECTED_EOF_WHILE_READING"), "the TLS connection ended (SSLError: UNEXPECTED_EOF_WHILE_READING)"),
    (lambda: __import__("urllib.error").error.URLError(
        __import__("socket").gaierror(__import__("socket").EAI_AGAIN, "Temporary failure in name resolution")),
     "registry unreachable from this host: name resolution failed (Temporary failure in name resolution)"),
    (lambda: __import__("urllib.error").error.HTTPError("u", 408, "Request Timeout", {}, None),
     "HTTP 408 Request Timeout: the registry did not answer for it now"),
])
def test_a_tls_drop_a_temporary_dns_failure_and_408_are_no_answer(monkeypatch, exc, want):
    """Every call is https: a dropped connection surfaces as an SSL EOF; a resolver that cannot
    answer now says EAI_AGAIN; 408 is the registry's own "no answer in time"."""
    _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=exc)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=ghcr_pull.Budget(sleep=lambda s: None))
    assert r["no_answer"] and f"no answer from the manifest read ({want})" in r["error"], r["error"]


@pytest.mark.parametrize("exc", [
    lambda: __import__("urllib.error").error.URLError(__import__("ssl").SSLCertVerificationError(1, "verify failed")),
])
def test_a_certificate_that_does_not_verify_is_an_answer(monkeypatch, exc):
    _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=exc)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=ghcr_pull.Budget(sleep=lambda s: None))
    assert r["error"] and not r["no_answer"] and "its images unreadable: " in r["error"], r["error"]


def _s_registry(tmp_path, rc: int, lines: list[str]) -> str:
    """run606.sh's own s_registry (extracted as the kind arm extracts its functions), with the
    preflight standing in: it writes `lines` to stderr and exits `rc`. Returns the run's log."""
    from bench import data606_parity as dp
    fn = dp.functions((BENCH_DIR / "run606.sh").read_text(), ["s_registry"])
    log = tmp_path / "log"
    stub = "".join(f"echo {json.dumps(ln)} >&2; " for ln in lines)
    # FRONTEND_TAG: run606 always sets it (empty: no frontend override, run 26)
    script = (f"set -u\nOUT={tmp_path}; KERR={tmp_path}/kerr; GHCR_PULL_ENV_FILE=x; FRONTEND_TAG=; REGISTRY_BUDGET={tmp_path}/bound.json\n"
              f"log() {{ printf '%s\\n' \"$*\" >> {log}; }}\n"
              f"record_failure() {{ log \"RECORD: $1\"; return 1; }}\n"
              "write_installer_values() { :; }\n"
              "installer_render_check() { :; }\n"        # #1590: before the preflight, tests/test_installer_render.py's
              "spec_required_check() { :; }\n"          # #1694: after it, tests/test_1694_spec_required.py's
              "chart_render_check() { :; }\n"           # #1702: and after that, tests/test_1702_defaults_and_render.py's
              f"python3() {{ {stub}return {rc}; }}\n"
              f"{fn}s_registry; echo \"rc=$?\" >> {log}\n")
    subprocess.run(["bash", "-c", script], check=True)
    return log.read_text()


def test_run606_says_no_answer_for_the_preflights_exit_4_and_does_not_resolve_for_its_exit_3(tmp_path):
    """The operator's line (run606 s_registry) follows the preflight's exit: 4 is NO ANSWER, never
    "does not resolve"; 3 is the registry's own refusal; 0 passes."""
    out = _s_registry(tmp_path, 4, ["[ghcr] the step's bound: 2280 s", "refusing: NO ANSWER from the registry ..."])
    assert ("RECORD: registry FAILED: the registry gave NO ANSWER for some of this install's private charts and "
            "images within the step's bound (above: which call, how often): whether the ghcr pull token resolves "
            "them is unknown") in out and "does not resolve" not in out and out.endswith("rc=1\n")
    assert "refusing: NO ANSWER from the registry ..." in out              # the preflight's own lines, logged
    out = _s_registry(tmp_path, 3, ["refusing: the ghcr pull token does not resolve ..."])
    assert "RECORD: registry FAILED: the ghcr pull token does not resolve this install's private charts" in out
    out = _s_registry(tmp_path, 5, ["refusing: a component does not render ..."])
    last = out.split("a component does not render ...")[-1]
    assert ("RECORD: registry FAILED: a component this install runs cannot be rendered with the values the run installs "
            "with") in last and "does not resolve" not in last and last.endswith("rc=1\n")
    out = _s_registry(tmp_path, 0, ["[ghcr] all OK"])
    assert "RECORD" not in out.split("all OK")[-1] and out.endswith("rc=0\n")


def _installer_private(tmp_path):
    """An installer whose pins are agentgateway-controller and alert-provider, the latter a
    private-image component (inst.privateImageComponents: its imagePullSecrets)."""
    argv = _installer(tmp_path, charts=(("agentgateway-controller", "0.2.0"),))
    pins = tmp_path / "installer" / "files" / "component-pins.yaml"
    comps = yaml.safe_load(pins.read_text())["components"] + [
        {"name": "alert-provider", "version": "0.2.53", "repo": "oci://ghcr.io/krateo-platformops/charts"}]
    pins.write_text(yaml.safe_dump({"components": comps}))
    (tmp_path / "installer" / "templates" / "_helpers.tpl").write_text(
        '{{- define "inst.coreFeatures" -}}{{- end -}}\n'
        '{{- define "inst.privateImageComponents" -}}\ncomponents:\n- name: alert-provider\n'
        '  path: [imagePullSecrets]\n{{- end -}}\n')
    return argv


def test_a_private_image_render_with_no_answer_is_asked_again_not_refused(monkeypatch, tmp_path, capsys):
    """A private-image component whose helm template does not finish once: its reference is asked
    again within the bound, and renders."""
    _small_bounds(monkeypatch)
    state = tmp_path / "rendered-once"
    helm = tmp_path / "helm-slow-once"
    # `helm template <release> ...`: alert-provider's first render never finishes
    helm.write_text(f"#!/bin/sh\nif [ \"$2\" = alert-provider ] && [ ! -e {state} ]; then : > {state}; exec sleep 60; fi\n"
                    f"exec {HELM} \"$@\"\n")
    helm.chmod(0o755)
    argv = _installer_private(tmp_path)
    argv[argv.index("--helm") + 1] = str(helm)
    rc = ghcr_pull.main(argv)
    err = capsys.readouterr().err
    assert rc == 0, err[-2000:]
    pf = json.loads((tmp_path / "pf.json").read_text())
    ap = next(c for c in pf["charts"] if c["chart"].endswith("/alert-provider"))
    assert ap["private_image_component"] and ap["error"] is None and ap["attempts"] == 2


def test_an_image_with_no_answer_is_asked_again_in_its_own_phase(monkeypatch, tmp_path, capsys):
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, lambda r: r.get_method() == "HEAD" and "/agw-init/manifests/" in r.full_url,
                  times=1, exc=ConnectionResetError)
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == 0 and seen["n"] == 1, err[-2000:]
    pf = json.loads((tmp_path / "pf.json").read_text())
    img = next(i for i in pf["images"] if "/agw-init:" in i["image"])
    assert img["error"] is None and img["attempts"] == 2


def test_a_definitive_refusal_wins_over_no_answer(monkeypatch, tmp_path, capsys):
    """One chart refused (403) and one image never answered: exit 3, the refusal first, the
    unanswered named beside it, never the other way round."""
    import urllib.error
    _small_bounds(monkeypatch)
    real = ghcr_pull._OPEN

    def opener(req, timeout=None):
        if _is_chart_manifest_get(req):
            raise urllib.error.HTTPError("u", 403, "Forbidden", {}, None)
        if req.get_method() == "HEAD" and "/agw-init/manifests/" in req.full_url:
            raise ConnectionResetError()
        return real(req, timeout=timeout)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED, err[-2000:]
    head = next(ln for ln in err.splitlines() if ln.startswith("refusing: "))
    assert head.startswith("refusing: the ghcr pull token does not resolve every chart and image this install pulls: ")
    assert "HTTP 403 Forbidden" in head and " (and NO ANSWER for 1 more: " in head and "agw-init" in head


# ─── #1771: a host that cannot reach the registry is not the token's fault ───────────────────────


def _gai(code=None):
    import socket
    import urllib.error
    code = socket.EAI_NONAME if code is None else code
    return lambda: urllib.error.URLError(socket.gaierror(code, "nodename nor servname provided, or not known"))


def test_unreachable_is_classified_by_the_symbolic_errno_on_every_platform():
    """Errno numbers differ by OS (ECONNREFUSED is 61 on macOS, 111 on Linux): the classifier names them
    symbolically, so both numberings, and each sibling, give the same answer."""
    import errno
    import socket
    from bench import noanswer
    for n in (61, 111, errno.ECONNREFUSED):
        assert noanswer.unanswered(ConnectionRefusedError(n, "Connection refused")).startswith(noanswer.UNREACHABLE)
    for code in (errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN):
        assert noanswer.unanswered(OSError(code, os.strerror(code))).startswith(noanswer.UNREACHABLE)
    for code in (socket.EAI_NONAME, socket.EAI_AGAIN):
        assert noanswer.unanswered(socket.gaierror(code, "x")).startswith(noanswer.UNREACHABLE)
    assert noanswer.unanswered(OSError(errno.EACCES, "denied")) is None             # not every OSError is unreachable


def _refused():
    import urllib.error
    import errno
    return urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, os.strerror(errno.ECONNREFUSED)))


@pytest.mark.parametrize("exc,why", [
    (_gai(), "registry unreachable from this host: name resolution failed (nodename nor servname provided, or not known)"),
    (_refused, "registry unreachable from this host: Connection refused"),
])
def test_a_resolver_error_and_a_refused_connection_are_no_answer_named_unreachable(monkeypatch, exc, why):
    """Errno 8 (EAI_NONAME, "nodename nor servname provided") was read as the registry's answer and refused
    as the token's fault: the rehearsal of run35e at 3fbf787e, a local DNS outage of ten minutes."""
    _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=exc)
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=ghcr_pull.Budget(sleep=lambda s: None))
    assert r["no_answer"] and f"its images unknown: no answer from the manifest read ({why})" in r["error"], r["error"]


@pytest.mark.serial  # asserts the step ends within its bound on the wall clock
def test_a_resolver_error_is_asked_again_within_the_bound_then_refused_as_unreachable_exit_6(monkeypatch, tmp_path, capsys):
    """The stated bound ("a call with no answer is asked again within it") holds for a resolver error: every
    attempt counted at its whole bound, never past the step's bound, then exit 6 naming the host, never
    "does not resolve" (exit 3) and never the token."""
    import time
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=_gai())
    t0 = time.monotonic()
    rc = ghcr_pull.main(_installer(tmp_path))
    took = time.monotonic() - t0
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_UNREACHABLE == 6, err[-2000:]
    assert "does not resolve" not in err and "NO ANSWER from the registry" not in err
    assert "refusing: the registry unreachable from this host (no answer within the step's " in err
    assert "check this host's DNS and network, not the token" in err
    pol = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-policies"))
    assert pol["no_answer"] and pol["attempts"] >= 2 and pol["attempts"] == seen["n"]
    assert pol["attempts"] <= pf["bound_s"] / ghcr_pull.HTTP_BOUND_S
    assert took <= pf["bound_s"] + 5, (took, pf["bound_s"])


def test_a_resolver_error_that_clears_within_the_bound_does_not_refuse_the_run(monkeypatch, tmp_path, capsys):
    """The ten-minute DNS outage, in miniature: the manifest read cannot resolve once, then answers."""
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=1, exc=_gai())
    assert ghcr_pull.main(_installer(tmp_path)) == 0, capsys.readouterr().err[-2000:]
    assert seen["n"] == 1


def test_a_401_and_a_resolver_error_are_refused_differently(monkeypatch, tmp_path, capsys):
    """401 is the token's answer: exit 3, "does not resolve", at its first attempt. A resolver error is neither."""
    import urllib.error
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_chart_manifest_get, times=None,
                  exc=lambda: urllib.error.HTTPError("u", 401, "Unauthorized", {}, None))
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED == 3 and seen["n"] == 1
    assert "the ghcr pull token does not resolve every chart" in err and "HTTP 401 Unauthorized" in err
    assert "unreachable" not in err


def test_the_mutant_that_reads_a_resolver_error_as_an_answer_is_caught(monkeypatch):
    """With the old classification (a name that does not exist is an answer) the resolver-error arm is refused
    as an answer at its first attempt."""
    import socket
    from bench import noanswer
    real = noanswer.unanswered
    monkeypatch.setattr(ghcr_pull, "_unanswered",
                        lambda e: None if isinstance(e, socket.gaierror) else real(e))
    _flaky(monkeypatch, _is_chart_manifest_get, times=None, exc=_gai())
    r = ghcr_pull.chart_images(AGW, "agentgateway-policies", "0.2.18", FAKE_GHCR_USER, FAKE_GHCR_TOKEN, {}, HELM,
                               budget=ghcr_pull.Budget(sleep=lambda s: None))
    assert not r["no_answer"] and "its images unreadable: " in r["error"]       # the wrong reading, what the arms above refuse


@pytest.mark.parametrize("text,unreachable", [
    ('Get "https://ghcr.io/v2/": dial tcp: lookup ghcr.io: no such host', True),
    ('dial tcp 140.82.121.34:443: connect: connection refused', True),
    ('dial tcp: lookup ghcr.io on [::1]:53: read udp: nodename nor servname provided', True),
    ('dial tcp 1.2.3.4:443: connect: network is unreachable', True),
    ('failed to authorize: 401 Unauthorized', False),
])
def test_helm_and_go_errors_that_never_reached_the_registry_say_unreachable(text, unreachable):
    from bench import noanswer
    got = noanswer.unanswered_text(text)
    if unreachable:
        assert got and got.startswith(noanswer.UNREACHABLE + ": ")
    else:
        assert got is None


def test_run606_says_unreachable_for_the_preflights_exit_6(tmp_path):
    out = _s_registry(tmp_path, 6, ["refusing: the registry unreachable from this host ..."])
    assert "RECORD: registry FAILED: the registry was unreachable from this host" in out
    assert "not the token's fault" in out and "does not resolve" not in out and out.endswith("rc=1\n")


def test_the_bounds_seam_is_unset_in_every_real_run_and_the_real_bounds_hold_then():
    """BENCH_TEST_REGISTRY_BOUNDS is a test seam, not a knob: no script of the bench or the kit sets it, and without
    it a fresh interpreter has the real bounds."""
    import sys
    for f in [*BENCH_DIR.glob("*.sh"), *BENCH_DIR.glob("bench/*.py"), *(BENCH_DIR / "k6").glob("*")]:
        if f.is_file() and f.name != "ghcr_pull.py":
            assert "BENCH_TEST_REGISTRY_BOUNDS" not in f.read_text(errors="replace"), f
    env = {k: v for k, v in os.environ.items() if k != "BENCH_TEST_REGISTRY_BOUNDS"}
    out = subprocess.run([sys.executable, "-c", "from bench import ghcr_pull as g; print(g.HTTP_BOUND_S, g.BLOB_BOUND_S, "
                          "g.RENDER_BOUND_S, g.PARSE_BOUND_S)"], cwd=BENCH_DIR, env=env, capture_output=True, text=True)
    assert out.stdout.split() == ["30.0", "60.0", "120.0", "120.0"], out.stderr
    env["BENCH_TEST_REGISTRY_BOUNDS"] = "0.5,0.5,2"
    out = subprocess.run([sys.executable, "-c", "from bench import ghcr_pull as g; print(g.HTTP_BOUND_S, g.BLOB_BOUND_S, "
                          "g.RENDER_BOUND_S, g.PARSE_BOUND_S)"], cwd=BENCH_DIR, env=env, capture_output=True, text=True)
    assert out.stdout.split() == ["0.5", "0.5", "2.0", "2.0"], out.stderr          # the seam is what the e2e cases set


def test_one_chart_unreachable_and_another_a_401_is_refused_as_the_tokens_answer_exit_3(monkeypatch, tmp_path, capsys):
    """Mixed, through ghcr_pull.main (the call run606.sh's registry step makes): the 401 is an answer and refuses at
    once as exit 3, with the unreachable chart reported as no answer beside it (more NO ANSWER), never hiding it."""
    import urllib.error
    _small_bounds(monkeypatch)
    real, seen = ghcr_pull._OPEN, {"gai": 0, "401": 0}

    def opener(req, timeout=None):
        if _is_chart_manifest_get(req):
            seen["gai"] += 1
            raise _gai()()
        if req.get_method() == "GET" and "/manifests/" in req.full_url and "agentgateway-controller" in req.full_url:
            seen["401"] += 1
            raise urllib.error.HTTPError("u", 401, "Unauthorized", {}, None)
        return real(req, timeout=timeout)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)
    rc = ghcr_pull.main(_installer(tmp_path))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED == 3 and seen["401"] == 1 and seen["gai"] >= 2
    assert "the ghcr pull token does not resolve every chart and image this install pulls: " in err and "HTTP 401" in err
    assert "(and NO ANSWER for 1 more: " in err and "registry unreachable from this host" in err
