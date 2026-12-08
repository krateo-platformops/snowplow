"""#1782: a pin's repository reference is printed and recorded WITHOUT userinfo, at every site.

`oci://u:SECRET@registry.example/charts/x` (or an https:// chart repo) in a pin must reach no stderr line and no
evidence record field. ONE function (noanswer.redact_ref) renders a reference; every print and record site calls it.
The mutants below bypass it at ONE site each and the test must catch each one (per site class: a stderr line, a record
field). Synthetic values only; nothing here reaches a network (the opener is replaced) or reads a token file."""

from __future__ import annotations

import json
import os
import re
import socket
import sys
import types
import urllib.error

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
    ("ghcr.io/org/img@sha256:" + "a" * 64, "ghcr.io/org/img@sha256:" + "a" * 64),                         # a digest is no userinfo
    ("", ""),
])
def test_redact_ref_removes_userinfo_and_keeps_everything_else(ref, want):
    assert noanswer.redact_ref(ref) == want


@pytest.mark.parametrize("ref", MALFORMED)
def test_a_malformed_reference_never_echoes_userinfo(ref):
    out = noanswer.redact_ref(ref)
    assert not _leaks(out), out
    assert out and "@" not in out                      # something is still said: it names what it withheld


def test_redact_ref_is_text_safe_over_a_whole_message():
    msg = f"oci://{USER}:{SECRET}@registry.example/charts/x:1.0: dial tcp: lookup registry.example: no such host"
    out = noanswer.redact_ref(msg)
    assert not _leaks(out) and "no such host" in out and "oci://registry.example/charts/x:1.0" in out


# ─── the preflight, end to end: every print and record site ──────────────────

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
        code = {"404": 404, "401": 401}[mode]
        raise urllib.error.HTTPError(req.full_url, code, "no", {}, None)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)


@pytest.mark.parametrize("mode", ["gai", "404", "401"])
@pytest.mark.parametrize("repo", REPOS + MALFORMED)
def test_no_stderr_line_and_no_record_field_carries_a_pins_userinfo(monkeypatch, tmp_path, capsys, repo, mode):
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


class _FastBudget(noanswer.Budget):
    def __init__(self, clock=None, sleep=None, path=None):
        t = [0.0]
        super().__init__(clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s), path=path)


def test_the_registry_classification_is_unchanged_by_the_redaction(monkeypatch, tmp_path, capsys):
    """An unreachable pinned host is still `unreachable` (exit 6/7), a refusal still a refusal (exit 2), and the error
    still names the host and the chart."""
    _small_bounds(monkeypatch)
    _answers(monkeypatch, "gai")
    monkeypatch.setattr(ghcr_pull, "Budget", _FastBudget)
    rc = ghcr_pull.main(_pin_repos(tmp_path, REPOS[0]))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_UNREACHABLE, err[-1500:]
    assert noanswer.UNREACHABLE in err
    _answers(monkeypatch, "401")
    rc = ghcr_pull.main(_pin_repos(tmp_path, REPOS[0]))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_REFUSED and "401" in err and "oci://registry.example/charts/x" in err, err[-1500:]


# ─── the other bench modules that print or record a pin's repository ─────────

def test_spec_required_and_chart_render_say_a_chart_ref_without_userinfo():
    from bench import chart_render, spec_required
    pin = {"name": "x", "version": "1.0.0", "repo": REPOS[0]}

    def boom(h, r, v):
        raise RuntimeError(f"cannot dial {USER}:{SECRET}@{h}")
    with pytest.raises(spec_required.Refused) as e:
        spec_required.check([{"name": "x", "kind": "K", "spec": {}}], [pin], "", boom)
    assert not _leaks(str(e.value)), str(e.value)
    with pytest.raises(chart_render.Refused) as e:
        chart_render.check([{"name": "x", "kind": "K", "spec": {}}], [pin], "", boom)
    assert not _leaks(str(e.value)), str(e.value)
    with pytest.raises(spec_required.Refused) as e:
        spec_required.chart_ref({"name": "x", "version": "1", "repo": f"git+https://{USER}:{SECRET}@h/x"}, "")
    assert not _leaks(str(e.value)), str(e.value)


def test_crd_schema_pull_errors_say_a_ref_without_userinfo(tmp_path):
    from bench import crd_schema
    src = {"component": "x", "chart": "x", "version": "1", "from": "pin",
           "ref": f"https://{USER}:{SECRET}@registry.example/charts/x", "repo": None}

    def run(argv, **k):
        raise noanswer.Refused(f"helm pull of {argv[2]} failed")
    res = crd_schema.pull(src, str(tmp_path), run=run)
    assert res.get("error") and not _leaks(res["error"]), res


def test_portal_readers_fetch_error_says_a_ref_without_userinfo(monkeypatch):
    from bench import portal_readers
    monkeypatch.setattr(ghcr_pull, "pull_chart", lambda ref, v, u, t, budget=None: (b"", {"version": "9"}))
    pin = {"name": "x", "chart": "x", "version": "1", "repo": REPOS[0]}
    with pytest.raises(portal_readers.Refused) as e:
        portal_readers.fetch(pin, ("a", "b"), None)
    assert not _leaks(str(e.value)), str(e.value)


# ─── mutants: bypass the redaction at ONE site, the test must see it ─────────

def _mutant(monkeypatch, tmp_path, marker, replacement):
    """ghcr_pull's source with `marker` (one call site of redact_ref) replaced, loaded as the module under test."""
    path = ghcr_pull.__file__
    src = open(path, encoding="utf-8").read()
    assert src.count(marker) == 1, (marker, src.count(marker))
    mod = types.ModuleType("bench.ghcr_pull")
    mod.__file__ = path
    mod.__package__ = "bench"
    sys.modules["bench.ghcr_pull_mutant"] = mod
    exec(compile(src.replace(marker, replacement), path, "exec"), mod.__dict__)   # noqa: S102 - the repo's own source
    return mod


def _run_mutant(monkeypatch, tmp_path, capsys, mod, repo):
    monkeypatch.setattr(mod, "HTTP_BOUND_S", 0.5)
    monkeypatch.setattr(mod, "BLOB_BOUND_S", 0.5)
    monkeypatch.setattr(mod, "_OPEN", lambda req, timeout=None: (_ for _ in ()).throw(
        urllib.error.URLError(socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided, or not known"))))
    monkeypatch.setattr(mod, "Budget", _FastBudget)
    mod.main(_pin_repos(tmp_path, repo))
    err = capsys.readouterr().err
    rec = (tmp_path / "pf.json").read_text()
    return err, rec


# site: the chart reference recorded in `charts[].chart` and echoed on every `[ghcr] <chart> ...` stderr line
def test_mutant_record_field_chart_ref_unredacted_is_caught(monkeypatch, tmp_path, capsys):
    mod = _mutant(monkeypatch, tmp_path, "ref = redact_ref(f\"{p['repo']}/{p['chart']}\")",
                  "ref = f\"{p['repo']}/{p['chart']}\"")
    err, rec = _run_mutant(monkeypatch, tmp_path, capsys, mod, REPOS[0])
    assert _leaks(rec) and _leaks(err)                  # the record field and the stderr echo of it both leak


# site: the text of a registry failure (`ref: why`), the stderr `refusing:` line and the record's `error`
def test_mutant_stderr_error_text_unredacted_is_caught(monkeypatch, tmp_path, capsys):
    mod = _mutant(monkeypatch, tmp_path, "w = Why(redact_ref(text))", "w = Why(text)")
    err, rec = _run_mutant(monkeypatch, tmp_path, capsys, mod, REPOS[0])
    assert _leaks(err), err[-800:]


# site: the "not an OCI repo" message for a chart repo reference (https://u:pw@...)
def test_mutant_not_an_oci_repo_message_unredacted_is_caught(monkeypatch, tmp_path, capsys):
    mod = _mutant(monkeypatch, tmp_path, "{redact_ref(repo)} is not an OCI repo", "{repo} is not an OCI repo")
    err, rec = _run_mutant(monkeypatch, tmp_path, capsys, mod, REPOS[1])
    assert _leaks(err) and _leaks(rec)


# site: chart_images' own reference (its "images unknown / unreadable" error)
def test_mutant_chart_images_error_unredacted_is_caught(monkeypatch, tmp_path):
    mod = _mutant(monkeypatch, tmp_path, "ref = redact_ref(f\"oci://{host}/{name}:{version}\")",
                  "ref = f\"oci://{host}/{name}:{version}\"")
    mod._OPEN = lambda req, timeout=None: (_ for _ in ()).throw(
        urllib.error.HTTPError(req.full_url, 404, "no", {}, None))
    out = mod.chart_images(REPOS[0], "x", "1.0.0", "usr", "tok", {}, "helm")
    assert _leaks(out["error"] or ""), out["error"]


def test_the_unmutated_chart_images_error_has_no_userinfo(monkeypatch):
    monkeypatch.setattr(ghcr_pull, "_OPEN", lambda req, timeout=None: (_ for _ in ()).throw(
        urllib.error.HTTPError(req.full_url, 404, "no", {}, None)))
    out = ghcr_pull.chart_images(REPOS[0], "x", "1.0.0", "usr", "tok", {}, "helm")
    assert out["error"] and not _leaks(out["error"])
    assert os.path.basename(ghcr_pull.__file__) == "ghcr_pull.py"
