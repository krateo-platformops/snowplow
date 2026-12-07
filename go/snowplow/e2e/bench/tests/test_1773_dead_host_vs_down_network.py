"""#1773 (the #1772 review's follow-ups).

1. One pinned host unreachable while another answers points at the PIN; every host unreachable points at THIS host.
   The first is not asked again (the evidence already says waiting cannot help), the second is waited out within the
   bound (a transient DNS outage). Distinct messages, distinct exit codes (7 / 6), no new knob.
2. BENCH_TEST_REGISTRY_BOUNDS set: one loud line; and nothing in the kit sets it.
3. (pair_dry_noquota.sh's `tr -d ' '` is stated in its header: tests/test_pair_dry_noquota.py runs it.)

Fakes only: the suite's fake registry; nothing here reaches a network or reads a token file."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import urllib.error

import pytest
import yaml

from bench import ghcr_pull, noanswer
from tests.test_ghcr_pull import (AGW, _flaky, _gai, _installer, _is_chart_manifest_get, _small_bounds)
from tests.test_run606_real_sequence import BENCH_DIR

DEAD = "dead.example"
DEAD_REPO = f"oci://{DEAD}/krateo-agentiko/charts"


def _pin_policies_on_a_dead_host(tmp_path):
    """The usual two-chart installer, with agentgateway-policies pinned to a repo on another host."""
    argv = _installer(tmp_path)
    f = tmp_path / "installer" / "files" / "component-pins.yaml"
    pins = yaml.safe_load(f.read_text())
    for c in pins["components"]:
        if c["name"] == "agentgateway-policies":
            c["repo"] = DEAD_REPO
    f.write_text(yaml.safe_dump(pins))
    return argv


def _is_dead_host_call(req):
    return f"service={DEAD}" in req.full_url or f"/{DEAD}/" in req.full_url


def _policies(pf):
    return next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-policies"))


def test_one_host_unreachable_while_another_answers_points_at_the_pin_and_is_not_asked_again(monkeypatch, tmp_path, capsys):
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, _is_dead_host_call, times=None, exc=_gai())
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_PIN_UNREACHABLE == 7, err[-2000:]
    assert f"refusing: {DEAD} is unreachable while ghcr.io answered" in err
    assert "check the pin (its registry host), not this host and not the token" in err
    assert "check this host's DNS and network" not in err and "does not resolve" not in err
    pol = _policies(pf)
    assert pol["host"] == DEAD and pol["no_answer"]
    assert pol["attempts"] == 1 and seen["n"] == 1, (pol["attempts"], seen)          # not asked again
    assert f"not asked again: {DEAD} is unreachable while ghcr.io answered" in pol["error"]
    assert "bound spent" not in pol["error"]
    ctl = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-controller"))
    assert ctl["error"] is None and ctl["host"] == "ghcr.io"


@pytest.mark.serial  # the wait it makes is on the wall clock
def test_every_host_unreachable_points_at_this_host_and_is_waited_out_within_the_bound(monkeypatch, tmp_path, capsys):
    import time
    _small_bounds(monkeypatch)
    seen = _flaky(monkeypatch, lambda req: True, times=None, exc=_gai())
    t0 = time.monotonic()
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    took = time.monotonic() - t0
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_UNREACHABLE == 6, err[-2000:]
    assert "no host answered (" in err and "check this host's DNS and network, not the token" in err
    assert "check the pin" not in err and "while ghcr.io answered" not in err
    assert all(c["attempts"] >= 2 for c in pf["charts"]), [c["attempts"] for c in pf["charts"]]
    assert seen["n"] >= 4
    assert took <= pf["bound_s"] + 5, (took, pf["bound_s"])


def test_the_two_messages_are_distinct():
    # the symbolic check the two tests above make end to end: different exit codes, different advice
    assert ghcr_pull.EXIT_PIN_UNREACHABLE != ghcr_pull.EXIT_UNREACHABLE


def test_the_mutant_that_never_sees_a_pin_as_dead_asks_it_again(monkeypatch, tmp_path, capsys):
    """Without the host evidence the dead host is asked again within the bound and is reported as this host's network:
    the pin arm above catches exactly that."""
    _small_bounds(monkeypatch)
    monkeypatch.setattr(noanswer.Budget, "pin_dead", lambda self, host: False)
    seen = _flaky(monkeypatch, _is_dead_host_call, times=None, exc=_gai())
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    capsys.readouterr()
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_UNREACHABLE and _policies(pf)["attempts"] >= 2 and seen["n"] >= 2


def test_a_host_that_answered_even_with_a_refusal_is_not_dead(monkeypatch, tmp_path, capsys):
    """A 401 is an answer: the host is up. A chart on it that then gets no answer is asked again, as before."""
    _small_bounds(monkeypatch)
    b = noanswer.Budget(sleep=lambda s: None)
    b.extend(100)
    with pytest.raises(urllib.error.HTTPError):
        noanswer.attempt("x", 1, lambda: (_ for _ in ()).throw(urllib.error.HTTPError("u", 401, "no", {}, None)), b, "a.example")
    with pytest.raises(noanswer.NoAnswer):
        noanswer.attempt("x", 1, lambda: (_ for _ in ()).throw(ghcr_pull._NoAnswer(f"{noanswer.UNREACHABLE}: nope")), b, "b.example")
    assert b.answered() == ["a.example"] and b.dead() == ["b.example"]
    assert b.pin_dead("b.example") and not b.pin_dead("a.example")
    b.note("b.example", "answered")                 # it answered once: flaky, not dead
    assert not b.pin_dead("b.example")


def test_only_unreachable_is_evidence_a_timeout_is_not(tmp_path):
    b = noanswer.Budget(sleep=lambda s: None)
    b.extend(100)
    noanswer.attempt("x", 1, lambda: 1, b, "a.example")
    with pytest.raises(noanswer.NoAnswer):
        noanswer.attempt("x", 1, lambda: (_ for _ in ()).throw(ghcr_pull._NoAnswer("timed out")), b, "b.example")
    assert b.dead() == [] and not b.pin_dead("b.example")       # silent: it could be the host being slow


def test_the_evidence_is_shared_across_the_runs_steps(tmp_path):
    f = str(tmp_path / "bound.json")
    one = noanswer.Budget.shared(f, sleep=lambda s: None)
    one.extend(100)
    one.note("ghcr.io", "answered")
    one.note("quay.io", "unreachable")
    two = noanswer.Budget.shared(f, sleep=lambda s: None)       # the next step's process
    assert two.answered() == ["ghcr.io"] and two.dead() == ["quay.io"] and two.pin_dead("quay.io")
    assert json.loads(open(f).read())["hosts"]["quay.io"] == {"answered": False, "unreachable": True}


def _fake_clock_budget():
    """A Budget whose clock only moves when it sleeps: a retry loop that never ends under a mutant ends the test
    by exhausting the bound, never by spinning on the wall clock."""
    t = [0.0]
    return noanswer.Budget(clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s))


UNREACH = "Error: failed to perform \"Fetch\": Get \"https://quay.io/v2/\": dial tcp: lookup quay.io: no such host"


def _helm_run(calls):
    def run(argv, capture_output, text, timeout):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1, "", UNREACH)
    return run


def test_helm_pull_of_a_dead_host_is_not_asked_again_once_another_host_answered():
    b = _fake_clock_budget()
    b.extend(10_000)
    b.note("ghcr.io", "answered")
    calls: list = []
    with pytest.raises(noanswer.NoAnswer) as e:
        noanswer.helm(["helm", "pull", "oci://quay.io/x/y"], "helm pull of oci://quay.io/x/y", 30, b, _helm_run(calls),
                      host="quay.io")
    assert len(calls) == 1
    assert "quay.io is unreachable while ghcr.io answered" in str(e.value) and "check the pin's host quay.io" in str(e.value)


def test_helm_pull_with_no_host_answering_is_asked_again_within_the_bound():
    b = _fake_clock_budget()
    b.extend(100)
    calls: list = []
    with pytest.raises(noanswer.NoAnswer) as e:
        noanswer.helm(["helm", "pull", "oci://quay.io/x/y"], "helm pull of oci://quay.io/x/y", 30, b, _helm_run(calls),
                      host="quay.io")
    assert len(calls) >= 3 and "check the pin" not in str(e.value)


def test_host_of_reads_oci_https_and_bare_references():
    assert noanswer.host_of("oci://quay.io/jetstack/charts/cert-manager") == "quay.io"
    assert noanswer.host_of("https://charts.example.org/repo") == "charts.example.org"
    assert noanswer.host_of("ghcr.io/a/b:1") == "ghcr.io"


def test_run606_says_the_pin_for_the_preflights_exit_7(tmp_path):
    from tests.test_ghcr_pull import _s_registry
    out = _s_registry(tmp_path, 7, ["refusing: dead.example is unreachable while ghcr.io answered ..."])
    assert "RECORD: registry FAILED: one registry host is unreachable while another answered" in out
    assert "check the pin that names that host, not this host and not the token" in out
    assert "does not resolve" not in out and "check this host's DNS" not in out and out.endswith("rc=1\n")


# ─── the test seam's loud line ───────────────────────────────────────────────

SEAM = "BENCH_TEST_REGISTRY_BOUNDS"
IMPORT = [sys.executable, "-c", "from bench import ghcr_pull"]


def _import_with(value):
    env = {k: v for k, v in os.environ.items() if k != SEAM}
    if value is not None:
        env[SEAM] = value
    return subprocess.run(IMPORT, cwd=BENCH_DIR, env=env, capture_output=True, text=True)


def test_the_bounds_seam_prints_one_loud_line_naming_it_when_set():
    p = _import_with("0.5,0.5,2")
    lines = [ln for ln in p.stderr.splitlines() if SEAM in ln]
    assert len(lines) == 1, p.stderr
    assert lines[0].startswith("[ghcr] WARNING: BENCH_TEST_REGISTRY_BOUNDS is set (0.5,0.5,2)")
    assert "TEST SEAM" in lines[0] and "unset it for a real run" in lines[0]


def test_the_bounds_seam_prints_nothing_when_unset():
    p = _import_with(None)
    assert p.returncode == 0 and SEAM not in p.stderr and p.stderr == "", p.stderr


def test_the_mutant_without_the_loud_line_is_caught(tmp_path):
    src = (BENCH_DIR / "bench" / "ghcr_pull.py").read_text()
    quiet = re.sub(r"    print\(f\"\[ghcr\] WARNING: BENCH_TEST_REGISTRY_BOUNDS.*?file=sys\.stderr\)\n", "    pass\n", src, flags=re.S)
    assert quiet != src
    pkg = tmp_path / "m" / "bench"
    pkg.mkdir(parents=True)
    for f in (BENCH_DIR / "bench").glob("*.py"):
        (pkg / f.name).write_text(quiet if f.name == "ghcr_pull.py" else f.read_text())
    env = {**os.environ, SEAM: "0.5,0.5,2"}
    p = subprocess.run(IMPORT, cwd=tmp_path / "m", env=env, capture_output=True, text=True)
    assert SEAM not in p.stderr                        # the quiet copy says nothing: the test above would fail on it


KITS = os.path.expanduser("~/.local/share/snowplow-bench/kits")


@pytest.mark.skipif(not os.path.isdir(KITS), reason="the operator's kits directory exists on the operator's machine only")
def test_nothing_in_the_operators_kits_sets_the_bounds_seam():
    """Read-only grep of every text file under kits/ (the operator's launch scripts and their MANIFEST): none names it,
    so none can export it into run606.sh's children."""
    p = subprocess.run(["grep", "-rIl", "--", SEAM, KITS], capture_output=True, text=True)
    assert p.returncode == 1 and p.stdout == "", f"grep rc={p.returncode} {p.stderr[:200]}"       # 1 = no match, 2 = error
    files = [f for _, _, fs in os.walk(KITS) for f in fs]
    assert files, "the kits directory holds no file: an empty search proves nothing"


def test_nothing_in_the_repos_bench_sets_the_bounds_seam_except_the_test_files():
    hits = []
    for f in [*BENCH_DIR.glob("*.sh"), *BENCH_DIR.glob("bench/*.py"), *(BENCH_DIR / "k6").glob("*")]:
        if f.is_file() and f.name != "ghcr_pull.py" and SEAM in f.read_text(errors="replace"):
            hits.append(f.name)
    assert hits == []
