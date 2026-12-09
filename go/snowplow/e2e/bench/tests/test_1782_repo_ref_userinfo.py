"""#1782: a repository / registry reference is printed and recorded WITHOUT userinfo, at every site.

`oci://u:SECRET@registry.example/charts/x` (or an https:// chart repo, or the encoded and look-alike spellings of its '@')
must reach no stderr line and no record field. ONE function (noanswer.redact_ref) renders a reference; every print and
record site calls it. Each site has its own test (tNN_...), and the MUTANTS table at the bottom proves it: it un-redacts
that ONE site in a copy of the bench tree and the site's test must go red there.

Synthetic values only; nothing here reaches a network (the opener is replaced) or reads a token file."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
import urllib.error
import uuid

import pytest
import yaml

from bench import ghcr_pull, noanswer
from tests.test_ghcr_pull import _installer, _small_bounds

SECRET, USER = "SECRET", "u"
REPOS = [
    f"oci://{USER}:{SECRET}@registry.example/charts/x",
    f"https://{USER}:{SECRET}@registry.example/charts",
    f"oci://{USER}:{SECRET}@registry.example:5000/charts/x",
    f"oci://{SECRET}@registry.example/charts/x",             # a token as the whole userinfo
]
MALFORMED = [
    f"oci://{USER}:pa/ss{SECRET}@registry.example/x",          # an unescaped slash in the password
    f"oci://{USER}:{SECRET}@",                                 # no host at all
    f"{USER}:{SECRET}@registry.example/x",                     # no scheme
    f"oci://[{USER}:{SECRET}@registry.example/x",              # a bracket that closes nothing
]
ENCODED = [
    f"oci://{USER}:{SECRET}%40registry.example/charts/x",                         # an encoded '@'
    f"oci://{USER}:{SECRET}%2540registry.example/charts/x",                       # encoded twice
    f"oci%3A%2F%2F{USER}%3A{SECRET}%40registry.example%2Fcharts%2Fx",              # fully percent-encoded
    f"oci://{USER}:{SECRET}＠registry.example/charts/x",                       # full-width '@' (U+FF20)
    f"oci://{USER}:{SECRET}﹫registry.example/charts/x",                       # small commercial at (U+FE6B)
    f"oci://{USER}:{SECRET}%EF%BC%A0registry.example/charts/x",                    # percent-encoded U+FF20
]


def _leaks(text: str) -> list[str]:
    return [w for w in (SECRET, f"{USER}:")
            if (w in text if w == SECRET else re.search(rf"(?<![A-Za-z0-9]){w}", text))]


# ─── the one function ────────────────────────────────────────────────────────

@pytest.mark.parametrize("ref,want", [
    (f"oci://{USER}:{SECRET}@registry.example/charts/x", "oci://registry.example/charts/x"),
    (f"https://{USER}:{SECRET}@registry.example/charts", "https://registry.example/charts"),
    (f"oci://{USER}:{SECRET}@registry.example:5000/charts/x:1.2.3", "oci://registry.example:5000/charts/x:1.2.3"),
    (f"{USER}:{SECRET}@registry.example/x", "registry.example/x"),
    ("oci://ghcr.io/krateo-agentiko/charts/x:0.2.0", "oci://ghcr.io/krateo-agentiko/charts/x:0.2.0"),      # untouched
    ("oci://ghcr.io/a%2Fb/x", "oci://ghcr.io/a%2Fb/x"),                                                    # encoding without '@': kept
    ("ghcr.io/org/img@sha256:" + "a" * 64, "ghcr.io/org/img@sha256:" + "a" * 64),                         # a digest is no userinfo
    ("", ""),
])
def test_t00_redact_ref_removes_userinfo_and_keeps_everything_else(ref, want):
    assert noanswer.redact_ref(ref) == want


@pytest.mark.parametrize("ref", MALFORMED + ENCODED)
def test_t00_a_malformed_or_encoded_reference_never_echoes_userinfo(ref):
    out = noanswer.redact_ref(ref)
    assert not _leaks(out), out
    assert out and "@" not in out and "＠" not in out and "%40" not in out      # something is still said: what was withheld


def test_t00_a_decode_that_never_settles_is_withheld():
    deep = "oci://x" + "%25" * 12 + "40h/y"
    assert noanswer.redact_ref(deep) in (noanswer.WITHHELD, deep) and not _leaks(noanswer.redact_ref(deep))


def test_t00_redact_ref_is_text_safe_over_a_whole_message():
    msg = f"oci://{USER}:{SECRET}@registry.example/charts/x:1.0: dial tcp: lookup registry.example: no such host"
    out = noanswer.redact_ref(msg)
    assert not _leaks(out) and "no such host" in out and "oci://registry.example/charts/x:1.0" in out


def test_t00_redact_ref_is_idempotent():
    for r in REPOS + MALFORMED + ENCODED:
        once = noanswer.redact_ref(r)
        assert noanswer.redact_ref(once) == once, r


# ─── t01 / t02: the preflight, end to end: stderr lines, `charts[].chart`, `error` (ghcr_pull Why, one_chart ref) ──────

def _pin_repos(tmp_path, repo):
    argv = _installer(tmp_path)
    f = tmp_path / "installer" / "files" / "component-pins.yaml"
    pins = yaml.safe_load(f.read_text())
    pins["components"][1]["repo"] = repo
    f.write_text(yaml.safe_dump(pins))
    return argv


def _fields(o):
    if isinstance(o, dict):
        for k, v in o.items():
            yield str(k)
            yield from _fields(v)
    elif isinstance(o, (list, tuple)):
        for v in o:
            yield from _fields(v)
    elif o is not None:
        yield str(o)


def _answers(monkeypatch, mode):
    """Every registry request, as the pinned userinfo host would answer it: nobody (a resolver error), a 404, or a refusal."""
    def opener(req, timeout=None):
        if mode == "gai":
            raise urllib.error.URLError(socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided, or not known"))
        raise urllib.error.HTTPError(req.full_url, {"404": 404, "401": 401}[mode], "no", {}, None)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)


class _FastBudget(noanswer.Budget):
    def __init__(self, clock=None, sleep=None, path=None):
        t = [0.0]
        super().__init__(clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s), path=path)


@pytest.mark.parametrize("mode", ["gai", "404", "401"])
@pytest.mark.parametrize("repo", REPOS + MALFORMED + ENCODED)
def test_t01_no_stderr_line_and_no_record_field_carries_a_pins_userinfo(monkeypatch, tmp_path, capsys, repo, mode):
    _small_bounds(monkeypatch)
    _answers(monkeypatch, mode)
    monkeypatch.setattr(ghcr_pull, "Budget", _FastBudget)
    ghcr_pull.main(_pin_repos(tmp_path, repo))
    err = capsys.readouterr().err
    rec = json.loads((tmp_path / "pf.json").read_text())
    assert any("registry.example" in ln or "withheld" in ln for ln in err.splitlines()) or "OK" in err, err[-1500:]
    for ln in err.splitlines():
        assert not _leaks(ln), ln
    for f in _fields(rec):
        assert not _leaks(f), f
    assert not _leaks((tmp_path / "pf.json").read_text())


def test_t01_the_registry_classification_is_unchanged_by_the_redaction(monkeypatch, tmp_path, capsys):
    """An unreachable pinned host is still `unreachable` (exit 6), a refusal still a refusal (exit 2), and the error
    still names the host and the chart."""
    _small_bounds(monkeypatch)
    _answers(monkeypatch, "gai")
    monkeypatch.setattr(ghcr_pull, "Budget", _FastBudget)
    rc = ghcr_pull.main(_pin_repos(tmp_path, REPOS[0]))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_UNREACHABLE, err[-1500:]
    assert noanswer.UNREACHABLE in err
    _answers(monkeypatch, "401")
    (tmp_path / "second").mkdir()
    rc = ghcr_pull.main(_pin_repos(tmp_path / "second", REPOS[0]))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED and "401" in err and "oci://registry.example/charts/x" in err, err[-1500:]


def test_t01_ref_error_text_of_every_registry_read_carries_no_userinfo():
    """_ref_error is every read's `ref: why` (an image's, a chart pull's): its text is redacted whatever raised it."""
    def raises(exc):
        def fn():
            raise exc
        return fn
    ref = f"oci://{USER}:{SECRET}@registry.example/charts/x:1"
    for exc in (urllib.error.HTTPError(ref, 404, f"not found at {ref}", {}, None),
                urllib.error.URLError(f"cannot reach {ref}"),
                ghcr_pull._Refused(f"{ref} refused")):
        out = ghcr_pull._ref_error(ref, raises(exc))
        assert "registry.example/charts/x:1" in out and not _leaks(out), out


# ─── t03: chart_images' own reference ─────────────────────────────────────────

def test_t03_chart_images_error_has_no_userinfo(monkeypatch):
    monkeypatch.setattr(ghcr_pull, "_OPEN", lambda req, timeout=None: (_ for _ in ()).throw(
        urllib.error.HTTPError(req.full_url, 404, "no", {}, None)))
    out = ghcr_pull.chart_images(REPOS[0], "x", "1.0.0", "usr", "tok", {}, "helm")
    assert out["error"] and not _leaks(out["error"]), out["error"]


# ─── t04..t07: what a rendered chart names reaches the error / the image records / the stderr line ──────────────────

def _ci(**kw):
    return {"images": [], "rendered": [], "error": None, "no_answer": False, "render_error": "", "render_no_answer": False,
            "pull_secrets": [], "paths": [], "measured": None, **kw}


def _run_with_ci(monkeypatch, tmp_path, capsys, ci, extra=()):
    _small_bounds(monkeypatch)
    monkeypatch.setattr(ghcr_pull, "Budget", _FastBudget)
    monkeypatch.setattr(ghcr_pull, "resolve", lambda *a, **k: None)
    monkeypatch.setattr(ghcr_pull, "resolve_image", lambda *a, **k: None)
    monkeypatch.setattr(ghcr_pull, "chart_images", lambda *a, **k: dict(ci))
    rc = ghcr_pull.main(_installer(tmp_path) + list(extra))
    return rc, capsys.readouterr().err, json.loads((tmp_path / "pf.json").read_text())


def test_t04_an_error_that_names_a_rendered_image_carries_no_userinfo(monkeypatch, tmp_path, capsys):
    ci = _ci(rendered=["ghcr.io/o/i:1.0", f"{USER}:{SECRET}@registry.example/o/x:1"])
    rc, err, rec = _run_with_ci(monkeypatch, tmp_path, capsys, ci, ["--override", "agentgateway-policies=9.9.9"])
    assert rc == ghcr_pull.EXIT_REFUSED and "registry.example/o/x:1" in err, err[-1500:]      # the message names the image
    assert not _leaks(err) and not _leaks(json.dumps(rec))


def test_t04_an_error_that_carries_helms_render_text_carries_no_userinfo(monkeypatch, tmp_path, capsys):
    ci = _ci(render_error=f"helm: failed to pull oci://{USER}:{SECRET}@registry.example/charts/dep: boom")
    rc, err, rec = _run_with_ci(monkeypatch, tmp_path, capsys, ci)
    assert rc == ghcr_pull.EXIT_UNRENDERED and "oci://registry.example/charts/dep" in err, err[-1500:]
    assert not _leaks(err) and not _leaks(json.dumps(rec))


MALFORMED_IMAGE = f"ghcr.io/o/y:1@{USER}:{SECRET}@h"            # on ghcr.io (resolved), with an '@' that is no digest
OTHER_IMAGE = f"{USER}:{SECRET}@registry.example/o/i:1"          # on another registry (not this token's)


def test_t05_the_image_records_carry_no_userinfo(monkeypatch, tmp_path, capsys):
    rc, err, rec = _run_with_ci(monkeypatch, tmp_path, capsys, _ci(images=[MALFORMED_IMAGE]))
    assert rec["images"] and not _leaks(json.dumps(rec["images"])), rec["images"]


def test_t06_images_elsewhere_in_the_record_carry_no_userinfo(monkeypatch, tmp_path, capsys):
    rc, err, rec = _run_with_ci(monkeypatch, tmp_path, capsys, _ci(images=[OTHER_IMAGE]))
    assert rec["images_elsewhere"] and not _leaks(json.dumps(rec["images_elsewhere"])), rec["images_elsewhere"]


def test_t07_the_other_registries_stderr_line_carries_no_userinfo(monkeypatch, tmp_path, capsys):
    rc, err, rec = _run_with_ci(monkeypatch, tmp_path, capsys, _ci(images=[OTHER_IMAGE]))
    line = next(ln for ln in err.splitlines() if "image(s) on other registries" in ln)
    assert "registry.example/o/i:1" in line and not _leaks(line), line


# ─── t08..t12: spec_required and chart_render ────────────────────────────────

def _boom(h, r, v):
    raise RuntimeError(f"cannot dial {USER}:{SECRET}@{h}")


PIN = {"name": "agentgateway-policies", "version": "0.2.18", "repo": REPOS[0]}
COMP = [{"name": "agentgateway-policies", "kind": "K", "spec": {}}]


def test_t08_spec_required_chart_ref_says_a_non_oci_repo_without_userinfo():
    from bench import spec_required
    with pytest.raises(spec_required.Refused) as e:
        spec_required.chart_ref({"name": "x", "version": "1", "repo": f"git+https://{USER}:{SECRET}@h/x"}, "")
    assert "h/x" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def test_t09_spec_required_check_says_an_unreadable_chart_without_userinfo():
    from bench import spec_required
    with pytest.raises(spec_required.Refused) as e:
        spec_required.check(COMP, [PIN], "", _boom)
    assert "could not be read" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def _kit(tmp_path, repo):
    """A pulled installer whose agentgateway-policies pin is on `repo`, a passed render record, the token file."""
    argv = _pin_repos(tmp_path, repo)
    render = tmp_path / "installer-render.json"
    render.write_text(json.dumps({"kind": "installer_render_check", "ok": True, "components": COMP}))
    return str(render), str(tmp_path), argv[argv.index("--env-file") + 1]


def test_t10_spec_required_main_says_a_chart_off_ghcr_without_userinfo(tmp_path, capsys):
    from bench import spec_required
    render, pulled, env = _kit(tmp_path, f"oci://{USER}:{SECRET}@registry.example/charts")
    rc = spec_required.main(["check", "--render", render, "--installer-pulled", pulled, "--env-file", env,
                             "--out", str(tmp_path / "o.json")])
    err = capsys.readouterr().err
    assert rc == 2 and "not on ghcr.io" in err and "registry.example" in err and not _leaks(err), err


def test_t11_chart_render_check_says_an_unreadable_chart_without_userinfo():
    from bench import chart_render
    with pytest.raises(chart_render.Refused) as e:
        chart_render.check(COMP, [PIN], "", _boom)
    assert "could not be read" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def test_t12_chart_render_main_says_a_chart_off_ghcr_without_userinfo(tmp_path, capsys):
    from bench import chart_render
    render, pulled, env = _kit(tmp_path, f"oci://{USER}:{SECRET}@registry.example/charts")
    rc = chart_render.main(["check", "--render", render, "--installer-pulled", pulled, "--env-file", env,
                            "--cache-dir", str(tmp_path / "cache"), "--out", str(tmp_path / "o.json")])
    err = capsys.readouterr().err
    assert rc == 2 and "not on ghcr.io" in err and "registry.example" in err and not _leaks(err), err


# ─── t13..t17: crd_schema ────────────────────────────────────────────────────

def _crd_src(ref):
    return {"component": "x", "chart": "x", "version": "1", "from": "pin", "ref": ref, "repo": None}


def test_t13_crd_schema_says_a_ghcr_chart_it_cannot_pull_without_userinfo(tmp_path):
    from bench import crd_schema
    res = crd_schema.pull(_crd_src(f"oci://ghcr.io/o/x@{USER}:{SECRET}@h"), str(tmp_path), creds=None)
    assert res.get("error") and "no ghcr pull credential" in res["error"] and not _leaks(res["error"]), res


def test_t15_crd_schema_says_a_helm_pull_failure_without_userinfo(tmp_path):
    """The Refused that reaches crd_schema is noanswer.helm's, whose cause is redacted AT THE SOURCE (t25); nothing else
    can raise it there, so crd_schema holds no redaction of its own."""
    from bench import crd_schema
    ref = f"oci://{USER}:{SECRET}@registry.example/charts/x"          # an oci:// userinfo: the older redact() keeps it
    res = crd_schema.pull(_crd_src(ref), str(tmp_path),
                          run=lambda argv, **k: _P(1, "", f"Error: unauthorized: {ref}"))
    assert "registry.example/charts/x" in res["error"] and not _leaks(res["error"]), res


def test_t16_crd_schema_says_a_helm_pull_no_answer_without_userinfo(tmp_path):
    """The NoAnswer that reaches crd_schema is noanswer.helm's, whose `what` and cause are redacted at the source (t27)."""
    from bench import crd_schema
    ref = f"oci://{USER}:{SECRET}@registry.example/charts/x"
    res = crd_schema.pull(_crd_src(ref), str(tmp_path),
                          run=lambda argv, **k: _P(1, "", f"Error: lookup {ref}: no such host"))
    assert res.get("no_answer") and "registry.example/charts/x" in res["error"] and not _leaks(res["error"]), res


def test_t17_crd_schema_says_a_compositiondefinitions_chart_url_without_userinfo():
    from bench import crd_schema
    docs = [("cd.yaml", {"apiVersion": "core.krateo.io/v1alpha1", "kind": "CompositionDefinition",
                         "spec": {"chart": {"repo": "x-y", "version": "1.0.0",
                                            "url": f"https://{USER}:{SECRET}@registry.example/charts"}}})]
    out = crd_schema._generated_by(docs)
    text = json.dumps({str(k): v for k, v in out.items()})
    assert "registry.example/charts" in text and not _leaks(text), text


# ─── t18: portal_readers ─────────────────────────────────────────────────────

def test_t18_portal_readers_fetch_error_says_a_ref_without_userinfo(monkeypatch):
    from bench import portal_readers
    monkeypatch.setattr(ghcr_pull, "pull_chart", lambda ref, v, u, t, budget=None: (b"", {"version": "9"}))
    pin = {"name": "x", "chart": "x", "version": "1", "repo": REPOS[0]}
    with pytest.raises(portal_readers.Refused) as e:
        portal_readers.fetch(pin, ("a", "b"), None)
    assert "registry.example" in str(e.value) and not _leaks(str(e.value)), str(e.value)


# ─── t19..t23: installer_src (INSTALLER_CHART / --repo can name a credentialed reference) ─────────────────────────

class _P:
    def __init__(self, rc=0, out="", err=""):
        self.returncode, self.stdout, self.stderr = rc, out, err


def test_t19_installer_src_record_chart_carries_no_userinfo(tmp_path):
    from bench import installer_src
    res = installer_src.oci_preflight(REPOS[0], "1.0.0", str(tmp_path),
                                      run=lambda argv, **k: _P(0, "version: 9.9.9\n"))
    assert res["chart"] == "oci://registry.example/charts/x" and not _leaks(json.dumps(res)), res


def test_t21_installer_src_says_a_refused_read_without_userinfo(tmp_path):
    from bench import installer_src
    res = installer_src.oci_preflight(REPOS[0], "1.0.0", str(tmp_path),
                                      run=lambda argv, **k: _P(1, "", "Error: unauthorized"))
    assert res["failures"] and "unauthorized" in res["failures"][0] and not _leaks(json.dumps(res)), res


def test_t22_installer_src_says_a_read_with_no_answer_without_userinfo(tmp_path):
    from bench import installer_src
    res = installer_src.oci_preflight(REPOS[0], "1.0.0", str(tmp_path),
                                      run=lambda argv, **k: _P(1, "", "Error: dial tcp: lookup h: no such host"))
    assert res.get("no_answer") and "registry.example/charts/x" in res["failures"][0] and not _leaks(json.dumps(res)), res


def test_t23_installer_src_source_record_carries_no_userinfo(tmp_path):
    from bench import installer_src
    dest = tmp_path / "dest"

    def run(argv, **k):
        if "clone" in argv:
            (dest / "chart").mkdir(parents=True)
            (dest / "chart" / "Chart.yaml").write_text("version: CHART_VERSION\n")
        return _P(0, "abc123\n")
    installer_src.prepare("main", str(dest), "1.2.3", repo=f"https://{USER}:{SECRET}@git.example/installer.git", run=run)
    text = (dest / "SOURCE.json").read_text()
    assert "git.example/installer.git" in text and not _leaks(text), text


# ─── t24: installer_registry_auth (057's record: JSON, drift lines, values block) ─────────────────────────────────

def _installer_cr(repo):
    return {"items": [{"apiVersion": "composition.krateo.io/v0-3-754",
                       "spec": {"registryAuth": {"enabled": True, "imagePullSecretName": "", "insecureSkipVerifyTLS": False,
                                                 "passwordRef": {"name": "n", "namespace": "ns", "key": "k"},
                                                 "registries": [{"repo": repo}]}}}]}


def test_t24_registry_auth_refuses_a_repo_with_credentials_and_writes_nothing():
    """Installing the repo without its credential would change what the bench installs against the live cluster, and a raw
    copy is a leak: the step REFUSES, naming the redacted reference, for every spelling of the '@'."""
    from bench import installer_registry_auth as ira
    for repo in REPOS + MALFORMED + ENCODED:
        with pytest.raises(ira.Refused) as e:
            ira.record(_installer_cr(repo), "2026-12-09")
        msg = str(e.value)
        assert "registries[0].repo carries credentials in its URL" in msg and "passwordRef" in msg and not _leaks(msg), msg
        with pytest.raises(ira.Refused) as e:
            ira.drift({"registry_auth": {}}, _installer_cr(repo))
        assert not _leaks(str(e.value))


def test_t24_registry_auth_still_records_a_plain_repo_unchanged():
    from bench import installer_registry_auth as ira
    repo = "oci://registry.example:5000/charts@sha256:" + "a" * 64
    rec = ira.record(_installer_cr(repo), "2026-12-09")
    assert rec["registry_auth"]["registries"] == [{"repo": repo}] and repo in ira.values_block(rec)


# ─── t25: noanswer.helm's own error text ─────────────────────────────────────

def test_t25_noanswer_helm_error_text_carries_no_userinfo():
    def run(argv, **k):
        return _P(1, "", f"Error: failed to authorize: oci://{USER}:{SECRET}@registry.example/charts/x: unauthorized")
    with pytest.raises(noanswer.Refused) as e:
        noanswer.helm(["helm", "pull"], "helm pull", 1.0, None, run)
    assert "registry.example/charts/x" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def test_t27_noanswer_helm_names_the_call_without_userinfo():
    """`what` is redacted INSIDE helm: a caller that passes the raw reference cannot leak it."""
    what = f"helm pull of oci://{USER}:{SECRET}@registry.example/charts/x --version 1"
    with pytest.raises(noanswer.NoAnswer) as e:
        noanswer.helm(["helm", "pull"], what, 1.0, None, lambda argv, **k: _P(1, "", "Error: dial tcp: lookup h: no such host"))
    assert "registry.example/charts/x" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def test_t28_noanswer_attempt_names_the_call_without_userinfo():
    what = f"manifest read of oci://{USER}:{SECRET}@registry.example/charts/x"

    def fn():
        raise noanswer.NoAnswer("boom")
    with pytest.raises(noanswer.NoAnswer) as e:
        noanswer.attempt(what, 1.0, fn, _FastBudget(), None)
    assert "registry.example/charts/x" in str(e.value) and not _leaks(str(e.value)), str(e.value)


def test_t29_noanswer_helm_names_the_host_without_userinfo():
    """`host` is redacted INSIDE helm where a message says it: a caller that passes a credentialed host cannot leak it."""
    b = _FastBudget()
    b.extend(100)
    b.pin_dead = lambda h: True
    b.answered = lambda: ["ghcr.io"]
    with pytest.raises(noanswer.NoAnswer) as e:
        noanswer.helm(["helm", "pull"], "helm pull", 1.0, b, lambda argv, **k: _P(1, "", "Error: no such host"),
                      host=f"{USER}:{SECRET}@dead.example")
    assert "dead.example is unreachable" in str(e.value) and not _leaks(str(e.value)), str(e.value)


# ─── t26: `_host(record)` is now the plain host of a credentialed pin: the pin_dead / error-text path may apply ─────

def test_t26_a_credentialed_pin_on_a_host_another_entry_found_unreachable_says_so_without_the_credential(
        monkeypatch, tmp_path, capsys):
    """Reachability is about the HOST, so a credentialed pin on a host another entry noted unreachable (while ghcr.io
    answered) is reported as the pin's dead host: correct, and the line it prints carries no credential."""
    _small_bounds(monkeypatch)
    real = ghcr_pull._OPEN

    def opener(req, timeout=None):
        if "dead.example" in req.full_url:
            raise urllib.error.URLError(socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided, or not known"))
        return real(req, timeout=timeout)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)
    monkeypatch.setattr(ghcr_pull, "Budget", _FastBudget)
    argv = _installer(tmp_path, charts=(("agentgateway-controller", "0.2.0"), ("agentgateway-policies", "0.2.18"),
                                        ("third", "1.0.0")))
    f = tmp_path / "installer" / "files" / "component-pins.yaml"
    pins = yaml.safe_load(f.read_text())
    pins["components"][1]["repo"] = "oci://dead.example/krateo-agentiko/charts"
    pins["components"][2]["repo"] = f"oci://{USER}:{SECRET}@dead.example/krateo-agentiko/charts"
    f.write_text(yaml.safe_dump(pins))
    rc = ghcr_pull.main(argv)
    err = capsys.readouterr().err
    rec = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_PIN_UNREACHABLE, err[-2000:]
    third = next(c for c in rec["charts"] if c["chart"].endswith("/third"))
    assert "dead.example" in third["error"] and "not asked again: dead.example is unreachable" in third["error"], third
    assert not _leaks(err) and not _leaks(json.dumps(rec))


# ─── mutants: bypass the redaction at ONE site in a COPY of the bench tree; that site's test must go red ────────────

def _mutant_is_caught(tmp_path, relfile, marker, select):
    """Copy the bench tree, turn the `redact_ref(` of `marker` (ONE site) into `str(`, run the tests `select` selects in
    the copy. (caught, tail of the output): caught when a selected test FAILS (not when the copy does not even import)."""
    bench = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    copy = tmp_path / "tree"
    shutil.copytree(bench, copy, ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache", "*.pyc"))
    f = copy / relfile
    src = f.read_text(encoding="utf-8")
    assert src.count(marker) == 1, (relfile, marker, src.count(marker))
    f.write_text(src.replace(marker, marker.replace("redact_ref(", "str(", 1)), encoding="utf-8")
    # The copy is a pytest session of its OWN. tests/procreap.py ends a session by SIGKILLing every process that carries
    # its session tag (BENCH_TEST_SESSION): a copy that inherited the outer run's tag would kill the outer run's xdist
    # workers and controller when it finished (CI run 48168613336: "[gw0] node down"). So the copy gets a tag of its
    # own and none of the outer run's pytest/xdist variables (the owner tag is re-added by procreap's Popen, which is
    # right: the outer test still reaps what the copy leaves).
    env = {k: v for k, v in os.environ.items()
           if k not in ("BENCH_TEST_SESSION", "BENCH_TEST_OWNER") and not k.startswith(("PYTEST_", "XDIST_"))}
    env["BENCH_TEST_SESSION"] = f"mutant-{uuid.uuid4().hex[:16]}"
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "--no-header", "-p", "no:cacheprovider", "-x",
                        "tests/test_1782_repo_ref_userinfo.py", "-k", select],
                       cwd=copy, env=env, capture_output=True, text=True, timeout=600)
    ok = r.returncode == 1 and "FAILED tests/test_1782" in r.stdout and "SyntaxError" not in r.stdout
    return ok, r.stdout[-600:]


G, SR, CR, CS, PR, IS, IRA, NA = ("bench/ghcr_pull.py", "bench/spec_required.py", "bench/chart_render.py",
                                  "bench/crd_schema.py", "bench/portal_readers.py", "bench/installer_src.py",
                                  "bench/installer_registry_auth.py", "bench/noanswer.py")
# (site, file, the ONE call's text, the selector of the test that must fail without it)
MUTANTS = [
    ("ghcr_pull.Why", G, "w = Why(redact_ref(text))", "t01_ref_error"),
    ("ghcr_pull.one_chart_ref", G, "ref = redact_ref(f\"{p['repo']}/{p['chart']}\")", "t01_no_stderr"),
    ("ghcr_pull.chart_images_ref", G, "ref = redact_ref(f\"oci://{host}/{name}:{version}\")", "t03_"),
    ("ghcr_pull.record_error", G, "\"error\": redact_ref(err) if err else err,", "t04_"),
    ("ghcr_pull.render_record", G, "(\"failed: \" + redact_ref(ci[\"render_error\"]))", "t04_an_error_that_carries"),
    ("ghcr_pull.image_record", G, "{\"image\": redact_ref(i), \"charts\": c, \"error\"", "t05_"),
    ("ghcr_pull.images_elsewhere_record", G, "[{\"image\": redact_ref(i), \"charts\": c} for i, c in sorted(other.items())]",
     "t06_"),
    ("ghcr_pull.other_registries_line", G, "\", \".join(redact_ref(i) for i in sorted(other))", "t07_"),
    ("spec_required.chart_ref", SR, "{redact_ref(repo)!r} is not an OCI", "t08_"),
    ("spec_required.check", SR, "raise Refused(redact_ref(f\"{c['name']}: its chart", "t09_"),
    ("spec_required.main_fetch", SR, "raise Refused(redact_ref(f\"oci://{host}/{repository}: not on", "t10_"),
    ("chart_render.check", CR, "raise Refused(redact_ref(f\"{c['name']}: its chart", "t11_"),
    ("chart_render.main_fetch", CR, "raise Refused(redact_ref(f\"oci://{host}/{repository}: not on", "t12_"),
    ("crd_schema.no_credential", CS, "error=redact_ref(f\"{src['ref']} is on", "t13_"),
    ("crd_schema.cd_url", CS, "{redact_ref(str(ch.get('url')))}", "t17_"),
    ("portal_readers.fetch", PR, "{redact_ref(ref)}: pulled version", "t18_"),
    ("installer_src.record_chart", IS, "\"chart\": redact_ref(chart_ref)", "t19_"),
    ("installer_src.refused", IS, "res[\"failures\"].append(redact_ref(f\"{failed}: {e}\"))", "t21_"),
    ("installer_src.source_json", IS, "json.dump({\"repo\": redact_ref(repo)", "t23_"),
    ("installer_registry_auth.repo", IRA, "if redact_ref(r[\"repo\"]) != r[\"repo\"]:", "t24_registry_auth_refuses"),
    ("installer_registry_auth.message", IRA, "({redact_ref(r['repo'])})", "t24_registry_auth_refuses"),
    ("noanswer.helm_host", NA, "host_txt = redact_ref(host) if host else host", "t29_"),
    ("noanswer.helm_why_via_crd_refused", NA, "why = redact_ref(cause(p.stderr", "t15_"),
    ("noanswer.helm_why_via_crd_no_answer", NA, "why = redact_ref(cause(p.stderr", "t16_"),
    ("noanswer.helm_what", NA, "what = redact_ref(what)", "t27_"),
    ("noanswer.attempt_what", NA, "{redact_ref(what)} ({e})", "t28_"),
    ("noanswer.helm_why", NA, "why = redact_ref(cause(p.stderr", "t25_"),
]


@pytest.mark.parametrize("site,relfile,marker,select", MUTANTS, ids=[m[0] for m in MUTANTS])
def test_mutant_unredacted_at_one_site_is_caught(tmp_path, site, relfile, marker, select):
    caught, out = _mutant_is_caught(tmp_path, relfile, marker, select)
    assert caught, out


def test_every_redact_ref_call_site_has_a_mutant():
    """No redaction site outside noanswer.py may exist without a mutant row above (a new call site needs its own test)."""
    bench = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    listed = {}
    for _, f, marker, _ in MUTANTS:
        listed[f] = listed.get(f, 0) + 1
    for f in os.listdir(os.path.join(bench, "bench")):
        if not f.endswith(".py") or f == "noanswer.py":
            continue
        src = open(os.path.join(bench, "bench", f), encoding="utf-8").read()
        calls = len(re.findall(r"(?<![\w.])redact_ref\(", src))
        assert calls == listed.get(f"bench/{f}", 0), (f, calls, listed.get(f"bench/{f}", 0))
