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


class FakeClockBudget(noanswer.Budget):
    """A Budget whose clock only moves when it sleeps: a wait costs no wall time, and a retry loop that never ends under
    a broken build ends the test by exhausting the bound, never by spinning on the wall clock."""

    instances: list = []

    def __init__(self, clock=None, sleep=None, path=None):
        t = [0.0]
        super().__init__(clock=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s), path=path)
        self.t = t
        FakeClockBudget.instances.append(self)
        self.probe_result, self.probed = "answered", []
        self.prober = self._probe

    def _probe(self, host):
        self.probed.append(host)
        return self.probe_result


def _fake_clock_budget():
    return FakeClockBudget()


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
    assert ghcr_pull._host(pol) == DEAD and pol["no_answer"]
    assert pol["attempts"] == 2 and seen["n"] == 2, (pol["attempts"], seen)   # asked a second time, never a third
    assert f"not asked again: {DEAD} is unreachable while ghcr.io answered" in pol["error"]
    assert "bound spent" not in pol["error"]
    ctl = next(c for c in pf["charts"] if c["chart"].endswith("/agentgateway-controller"))
    assert ctl["error"] is None and ghcr_pull._host(ctl) == "ghcr.io"


def _probes(seen):
    return [r for r in seen["requests"] if r.full_url.endswith("/v2/")]


def test_a_dead_pin_with_the_network_up_is_condemned_promptly_by_a_probe_with_no_credentials(monkeypatch, tmp_path, capsys):
    """(b) and (c): ghcr.io answered before, the pinned host fails twice, no answer between: one known-up host is asked,
    answers, and the pin is condemned at once, on the fake clock far inside the step's bound, by a request that carries
    no Authorization header (and no body: an unauthenticated GET of the registry API base)."""
    _small_bounds(monkeypatch)
    seen = _network(monkeypatch, lambda req, n: _is_dead_host_call(req))
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_PIN_UNREACHABLE, err[-2000:]
    probes = _probes(seen)
    assert len(probes) == 1, [r.full_url for r in probes]                          # one probe, for the one decision
    assert probes[0].get_method() == "GET" and probes[0].data is None
    assert {k.lower() for k, _ in probes[0].header_items()} <= {"host", "user-agent"}, probes[0].header_items()   # no credentials
    assert FakeClockBudget.instances[0].t[0] < pf["bound_s"] / 4, (FakeClockBudget.instances[0].t[0], pf["bound_s"])


def test_an_outage_that_began_after_the_last_answer_never_condemns_the_pinned_host(monkeypatch, tmp_path, capsys):
    """(a) The #1771 shape: ghcr.io answered, THEN the local network went down (every request fails, the probe too),
    the pinned host fails again and again: nobody answered between, the probe is unreachable, so the network is down:
    not condemned. After the recovery the pinned host answers and the run passes."""
    _small_bounds(monkeypatch)
    start = {"n": None}

    def fails(req, n):
        if start["n"] is None and _is_dead_host_call(req):
            start["n"] = n                                   # the outage begins at the pinned host's first request
        return start["n"] is not None and n - start["n"] < 5
    seen = _network(monkeypatch, fails)
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == 0, err[-2000:]
    assert seen["failed"] == 5 and len(_probes(seen)) >= 1 and _policies(pf)["error"] is None
    assert "check the pin" not in err and _policies(pf)["attempts"] >= 3


def test_an_outage_that_never_ends_is_this_hosts_network_exit_6(monkeypatch, tmp_path, capsys):
    """The same outage with no recovery: every probe fails, the host is never condemned, the bound is waited out on the
    fake clock and the step says no host answered, exit 6."""
    _small_bounds(monkeypatch)
    start = {"n": None}

    def fails(req, n):
        if start["n"] is None and _is_dead_host_call(req):
            start["n"] = n
        return start["n"] is not None
    seen = _network(monkeypatch, fails)
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    assert rc == ghcr_pull.EXIT_UNREACHABLE, err[-2000:]
    assert len(_probes(seen)) == 1 and "check the pin" not in err          # the probe failed: no host is known up any more
    assert "no host answered (" in err or "check this host's DNS and network" in err


def test_probe_url_reads_any_http_status_as_an_answer_and_classifies_the_rest():
    import socket

    def opener(exc):
        def open_(req, timeout=None):
            raise exc
        return open_
    assert noanswer.probe_url("https://h/v2/", 1, opener(urllib.error.HTTPError("u", 401, "Unauthorized", {}, None))) == "answered"
    assert noanswer.probe_url("https://h/v2/", 1, opener(urllib.error.HTTPError("u", 503, "x", {}, None))) == "answered"
    assert noanswer.probe_url("https://h/v2/", 1, opener(urllib.error.URLError(socket.gaierror(socket.EAI_NONAME, "x")))) == "unreachable"
    assert noanswer.probe_url("https://h/v2/", 1, opener(urllib.error.URLError(ConnectionRefusedError(0, "refused")))) == "unreachable"
    assert noanswer.probe_url("https://h/v2/", 1, opener(urllib.error.URLError(TimeoutError("timed out")))) is None
    assert noanswer.probe_url("https://h/v2/", 1, opener(ValueError("bug"))) is None           # no evidence either way


def _network(monkeypatch, fails):
    """ghcr_pull._OPEN, failing (a resolver error) every request for which fails(req, n) holds, n counting the
    requests made so far (1 for the first); the run's Budget on a fake clock."""
    real, seen = ghcr_pull._OPEN, {"n": 0, "failed": 0, "requests": []}
    FakeClockBudget.instances.clear()

    def opener(req, timeout=None):
        seen["n"] += 1
        seen["requests"].append(req)
        if fails(req, seen["n"]):
            seen["failed"] += 1
            raise _gai()()
        return real(req, timeout=timeout)
    monkeypatch.setattr(ghcr_pull, "_OPEN", opener)
    monkeypatch.setattr(ghcr_pull, "Budget", FakeClockBudget)
    return seen


def test_every_host_unreachable_points_at_this_host_and_is_waited_out_within_the_bound(monkeypatch, tmp_path, capsys):
    _small_bounds(monkeypatch)
    seen = _network(monkeypatch, lambda req, n: True)
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_UNREACHABLE == 6, err[-2000:]
    assert "no host answered (" in err and "check this host's DNS and network, not the token" in err
    assert "check the pin" not in err and "answered, so this" not in err
    assert all(c["attempts"] >= 2 for c in pf["charts"]), [c["attempts"] for c in pf["charts"]]
    assert seen["n"] >= 4
    # the wait is the step's bound, on the fake clock: every attempt counted at its whole call bound, never past it
    assert max(c["attempts"] for c in pf["charts"]) <= pf["bound_s"] / ghcr_pull.HTTP_BOUND_S


def test_a_network_down_for_a_moment_then_up_is_not_a_dead_pin(monkeypatch, tmp_path, capsys):
    """(a) The real shape: the first two requests (one per host) fail, the network is back; ghcr.io is asked again first
    and answers, then the other host is asked again and answers too. It must not be condemned for having failed
    before ghcr.io answered."""
    _small_bounds(monkeypatch)
    seen = _network(monkeypatch, lambda req, n: n <= 2)
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == 0, err[-2000:]
    assert seen["failed"] == 2 and _policies(pf)["attempts"] == 2 and _policies(pf)["error"] is None


def test_a_host_asked_again_after_another_answered_and_failing_again_is_a_dead_pin(monkeypatch, tmp_path, capsys):
    """(b) The same blip, but the pinned host is still unreachable when asked again, AFTER ghcr.io answered: now the
    evidence says it is the pin. It was asked a second time (not condemned for the first failure), then not a third."""
    _small_bounds(monkeypatch)
    seen = _network(monkeypatch, lambda req, n: n == 1 or _is_dead_host_call(req))
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == ghcr_pull.EXIT_PIN_UNREACHABLE, err[-2000:]
    assert f"refusing: {DEAD} is unreachable while ghcr.io answered" in err
    assert _policies(pf)["attempts"] == 2, _policies(pf)["attempts"]


def test_a_blip_in_one_step_does_not_condemn_a_host_in_the_next(tmp_path):
    """(c) The evidence outlives the step (the shared file). Step 1: the network blinks (both hosts unreachable), then
    ghcr.io answers. Step 2, a new process, network up: quay.io is not condemned, and its helm pull is made and answers."""
    f = str(tmp_path / "bound.json")
    one = noanswer.Budget.shared(f, sleep=lambda s: None)
    one.extend(100)
    one.note("quay.io", "unreachable")
    one.note("ghcr.io", "unreachable")
    one.note("ghcr.io", "answered")
    two = noanswer.Budget.shared(f, sleep=lambda s: None)
    assert not two.pin_dead("quay.io") and not two.pin_dead("ghcr.io")
    calls: list = []

    def ok(argv, capture_output, text, timeout):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")
    assert noanswer.helm(["helm", "pull", "oci://quay.io/x/y"], "helm pull", 30, two, ok, host="quay.io").returncode == 0
    assert len(calls) == 1 and two.hosts["quay.io"]["answered"] > two.hosts["quay.io"]["unreachable"]


def test_a_host_is_condemned_only_when_asked_again_after_another_answered_and_failing_again():
    b = FakeClockBudget()
    b.extend(100)
    b.note("quay.io", "unreachable")
    assert not b.pin_dead("quay.io")                       # nobody answered
    b.note("ghcr.io", "answered")
    assert not b.pin_dead("quay.io")                       # the answer is AFTER its failure: it may have been one outage
    b.note("quay.io", "unreachable")
    assert b.pin_dead("quay.io") and not b.pin_dead("ghcr.io")
    b.note("quay.io", "answered")                          # it answered after all
    assert not b.pin_dead("quay.io")


def test_one_failure_after_another_host_answered_is_a_hiccup_not_a_condemnation():
    """The run-26 N1B shape: ghcr.io charts answer, then ONE hiccup on quay.io's pull. It is asked again."""
    b = FakeClockBudget()
    b.extend(100)
    b.note("ghcr.io", "answered")
    b.note("quay.io", "unreachable")
    assert not b.pin_dead("quay.io")
    b.note("quay.io", "unreachable")                        # asked again, after ghcr.io answered, and failed again
    assert b.pin_dead("quay.io")


def test_a_hiccup_after_another_host_answered_is_asked_again_and_answers_exit_0(monkeypatch, tmp_path, capsys):
    """The pair at the real call: the pinned host's FIRST request fails (ghcr.io answered before it), the second answers."""
    _small_bounds(monkeypatch)
    dead_calls = {"n": 0}

    def fails(req, n):
        if _is_dead_host_call(req):
            dead_calls["n"] += 1
            return dead_calls["n"] == 1
        return False
    seen = _network(monkeypatch, fails)
    rc = ghcr_pull.main(_pin_policies_on_a_dead_host(tmp_path))
    err = capsys.readouterr().err
    pf = json.loads((tmp_path / "pf.json").read_text())
    assert rc == 0, err[-2000:]
    assert seen["failed"] == 1 and _policies(pf)["attempts"] == 2 and _policies(pf)["error"] is None


def test_an_answer_from_between_the_two_failures_is_not_fresh_a_probe_is_always_asked():
    """quay.io fails, ghcr.io answers, then a local outage begins, quay.io fails again: ghcr.io's answer lies between the
    failures, but it is stale (the outage is after it). The probe, at the time of the second failure, is unreachable:
    the network is down, nothing is condemned."""
    b = FakeClockBudget()
    b.extend(100)
    b.probe_result = "unreachable"
    b.note("quay.io", "unreachable")
    b.note("ghcr.io", "answered")
    b.note("quay.io", "unreachable")
    assert not b.pin_dead("quay.io")
    assert b.probed == ["ghcr.io"]                          # asked, not inferred
    assert b.hosts["ghcr.io"]["up_since"] == 0              # and the unreachable probe took ghcr.io's "up" away


def test_the_same_sequence_with_the_network_up_condemns_through_the_probes_answer():
    b = FakeClockBudget()
    b.extend(100)
    b.note("quay.io", "unreachable")
    b.note("ghcr.io", "answered")
    b.note("quay.io", "unreachable")
    assert b.pin_dead("quay.io") and b.probed == ["ghcr.io"]
    assert b.pin_dead("quay.io") and b.probed == ["ghcr.io"]   # decided once per failure: no second probe


@pytest.mark.parametrize("host", ["user:pw@quay.io", "user@quay.io", "quay.io/x", "[::1]", "quay.io:abc", "", "a b"])
def test_a_host_that_is_not_a_plain_hostname_is_never_noted_or_probed(host):
    b = FakeClockBudget()
    b.extend(100)
    b.note("ghcr.io", "answered")
    b.note(host, "unreachable")
    b.note(host, "unreachable")
    assert b.hosts.keys() == {"ghcr.io"} and not b.pin_dead(host) and b.probed == []
    assert not noanswer.valid_host(host)


def test_host_of_gives_none_for_a_reference_that_could_carry_credentials():
    assert noanswer.host_of("oci://user:pw@quay.io/x/y") is None
    assert noanswer.host_of("https://user@charts.example.org/repo") is None
    assert noanswer.valid_host("quay.io") and noanswer.valid_host("127.0.0.1:5000")


def test_a_pin_with_credentials_in_its_host_is_reported_by_the_normal_pull_path_and_never_probed(monkeypatch, tmp_path, capsys):
    """Where a bad host is reported: ghcr_pull's own resolve error for that chart, as it always was (the reference in the
    `ref: why` line, here a failing exchange), and its record carries no host. Nothing is probed or noted for it."""
    _small_bounds(monkeypatch)
    seen = _network(monkeypatch, lambda req, n: "service=user:pw@" in req.full_url or "user%3Apw%40" in req.full_url)
    argv = _installer(tmp_path)
    f = tmp_path / "installer" / "files" / "component-pins.yaml"
    pins = yaml.safe_load(f.read_text())
    for c in pins["components"]:
        if c["name"] == "agentgateway-policies":
            c["repo"] = "oci://user:pw@dead.example/krateo-agentiko/charts"
    f.write_text(yaml.safe_dump(pins))
    ghcr_pull.main(argv)
    capsys.readouterr()
    pf = json.loads((tmp_path / "pf.json").read_text())
    pol = _policies(pf)
    # #1782: the record's chart reference is rendered WITHOUT its userinfo, so its host is the plain one; it is still never
    # noted or probed (below): the registry classification is the pull path's, as before
    assert ghcr_pull._host(pol) == "dead.example" and "host" not in pol and "pw" not in json.dumps(pf)
    assert not _probes(seen)
    assert all("@" not in h for h in FakeClockBudget.instances[0].hosts)


def test_an_answer_from_before_the_network_went_down_does_not_condemn_a_host():
    """ghcr.io answered an hour ago, then this host's network dropped: ghcr.io is unreachable again, so its old answer
    says nothing of quay.io failing now."""
    b = FakeClockBudget()
    b.extend(100)
    b.note("ghcr.io", "answered")
    b.note("ghcr.io", "unreachable")
    b.note("quay.io", "unreachable")
    b.note("quay.io", "unreachable")                        # asked again, still down: ghcr.io's answer is stale
    assert not b.pin_dead("quay.io")
    b.note("ghcr.io", "answered")                           # the network is back; quay.io is asked again and still fails
    b.note("quay.io", "unreachable")
    assert b.pin_dead("quay.io")


def test_the_evidence_is_shared_across_the_runs_steps_in_order(tmp_path):
    f = str(tmp_path / "bound.json")
    one = noanswer.Budget.shared(f, sleep=lambda s: None)
    one.extend(100)
    one.note("ghcr.io", "answered")
    one.note("quay.io", "unreachable")
    two = noanswer.Budget.shared(f, sleep=lambda s: None)       # the next step's process
    assert not two.pin_dead("quay.io")                         # one failure after an answer: asked again
    two.note("quay.io", "unreachable")
    three = noanswer.Budget.shared(f, sleep=lambda s: None)
    three.prober = lambda host: "answered"                      # the probe: ghcr.io answers now
    assert three.pin_dead("quay.io") and three.answered() == ["ghcr.io"] and three.dead() == ["quay.io"]
    three.note("quay.io", "answered")
    last = noanswer.Budget.shared(f, sleep=lambda s: None).hosts
    assert last["quay.io"]["answered"] == 5 and last["quay.io"]["prev_unreachable"] == 2 and last["quay.io"]["judged"] == 3
    assert last["ghcr.io"]["answered"] == 4                    # the probe's answer, at its own sequence number


def _raising(exc):
    def fn():
        raise exc
    return fn


def test_only_an_http_response_makes_a_host_answered_any_other_exception_propagates_untouched():
    """A parse error, a bug or an interrupt is no evidence about the host; an HTTP error status is a response."""
    b = FakeClockBudget()
    b.extend(100)
    for exc in (ValueError("not json"), KeyError("x"), KeyboardInterrupt(), ghcr_pull._Refused("oversized")):
        with pytest.raises(type(exc)) as e:
            noanswer.attempt("x", 1, _raising(exc), b, "a.example")
        assert e.value is exc
    assert b.hosts == {}
    with pytest.raises(urllib.error.HTTPError):
        noanswer.attempt("x", 1, _raising(urllib.error.HTTPError("u", 401, "no", {}, None)), b, "a.example")
    assert b.answered() == ["a.example"]
    noanswer.attempt("x", 1, lambda: 1, b, "b.example")
    assert b.answered() == ["a.example", "b.example"]


def test_a_timeout_is_no_evidence_either_way():
    b = FakeClockBudget()
    b.extend(100)
    with pytest.raises(noanswer.NoAnswer):
        noanswer.attempt("x", 1, _raising(ghcr_pull._NoAnswer("timed out")), b, "b.example")
    assert b.hosts == {}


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
    assert len(calls) == 2                       # one hiccup is asked again; the second failure, after ghcr.io answered, ends it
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


# ─── what counts as the registry's own HTTP answer in a helm failure ─────────────────────────────────

@pytest.mark.parametrize("stderr,answer", [
    # as helm v3.19.0 (oras-go) prints them, observed against a local HTTP server
    ('Error: failed to perform "FetchReference" on source: GET "http://h/v2/x/y/manifests/1.0.0": response status code 401: Unauthorized', True),
    ('Error: failed to perform "FetchReference" on source: GET "http://h/v2/x/y/manifests/1.0.0": response status code 403: Forbidden', True),
    ('Error: failed to perform "FetchReference" on source: 127.0.0.1:52811/x/y:1.0.0: not found', True),
    ("unexpected status code 403: Forbidden", True),                       # an older oras-go (test_run26_registry_reads_no_answer.py)
    ("failed to authorize: failed to fetch anonymous token: 401 Unauthorized", True),
    # local failures: no registry said anything
    ("Error: open /root/.cache/helm/repository/x: permission denied", False),
    ('Error: exec: "helm": executable file not found in $PATH', False),
    ("Error: mkdir /nonexistent/zz: no such file or directory", False),
    ("Error: Chart.yaml file is missing", False),
])
def test_only_the_registrys_own_status_text_makes_a_failed_helm_pull_an_answer(stderr, answer):
    b = FakeClockBudget()
    b.extend(100)

    def run(argv, capture_output, text, timeout):
        return subprocess.CompletedProcess(argv, 1, "", stderr)
    with pytest.raises(noanswer.Refused):
        noanswer.helm(["helm", "pull", "oci://quay.io/x/y"], "helm pull", 30, b, run, host="quay.io")
    assert b.answered() == (["quay.io"] if answer else [])


WRITER = """
import sys
from bench import noanswer
b = noanswer.Budget.shared(sys.argv[1])
for i in range(int(sys.argv[3])):
    b.note(f"proc{sys.argv[2]}-{i}.example", "answered" if i % 3 else "unreachable")
"""


def test_threads_readers_and_processes_on_one_shared_file_lose_no_note_and_never_race(tmp_path):
    """The run's file is written by the threads of a step (crd_schema pulls charts in parallel, helm() reads the evidence
    while others note) and by its processes. CI's bench job at e1331c5b died with FileNotFoundError on a fixed `.part`
    name two writers shared; a plain read-modify-write loses updates; and a reader that refreshes the state outside the
    lock swaps it out from under a writer in flight. 4 threads x 300 notes of one Budget, 2 threads looping
    answered()/dead()/pin_dead(), and 4 processes x 60 notes, against one file: no exception, no stray temporary file,
    the file holds EVERY note, and every note got its own sequence number."""
    import threading
    f = str(tmp_path / ".registry-read-bound.json")
    main = noanswer.Budget.shared(f, sleep=lambda s: None)
    main.extend(100)
    main.prober = lambda host: "answered"
    T, P = 300, 60
    procs = [subprocess.Popen([sys.executable, "-c", WRITER, f, str(k), str(P)], cwd=BENCH_DIR,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for k in range(4)]
    errors: list = []
    stop = threading.Event()

    def write(k):
        try:
            for i in range(T):
                main.note(f"thread{k}-{i}.example", "answered" if i % 3 else "unreachable")
        except BaseException as e:      # noqa: BLE001
            errors.append(e)

    def read():
        try:
            while not stop.is_set():
                main.answered()
                main.dead()
                main.pin_dead("thread0-0.example")
        except BaseException as e:      # noqa: BLE001
            errors.append(e)
    writers = [threading.Thread(target=write, args=(k,)) for k in range(4)]
    readers = [threading.Thread(target=read) for _ in range(2)]
    for t in writers + readers:
        t.start()
    for t in writers:
        t.join()
    stop.set()
    for t in readers:
        t.join()
    outs = [(p.wait(timeout=300), p.stderr.read()) for p in procs]
    assert errors == [] and [rc for rc, _ in outs] == [0] * 4, (errors, outs)
    d = json.loads(open(f).read())
    want = {f"{kind}{k}-{i}.example" for kind, n in (("thread", T), ("proc", P)) for k in range(4) for i in range(n)}
    assert set(d["hosts"]) == want, len(set(d["hosts"]) ^ want)
    total = 4 * T + 4 * P
    assert d["seq"] == total
    seqs = [v["answered"] or v["unreachable"] for v in d["hosts"].values()]       # each host was noted once
    assert len(set(seqs)) == total, "a sequence number was handed out twice"
    assert sorted(x for x in os.listdir(tmp_path) if x != ".registry-read-bound.json.lock") == [".registry-read-bound.json"]
