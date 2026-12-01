"""#1690: the part of a failed command's stderr the bench shows. Run 34 (2026-12-01, 06:36Z): podman printed a warning and THEN the error;
the bench kept the last 200 characters of the whole text, which began in the middle of the warning's timestamp and showed none of the
error. Today's exact stderr is the fixture."""

from __future__ import annotations

import ast
import glob
import re
from pathlib import Path

import pytest

from bench import candidate, errtail

BENCH = Path(__file__).resolve().parents[1]
TODAY = ('time="2026-12-01T06:36:11Z" level=warning msg="aardvark-dns binary not found, container dns will not be enabled"\n'
         'Error: netavark: nftables error: unable to execute nft: No such file or directory (os error 2)\n')


def test_the_old_tail_hid_the_error_and_the_new_text_shows_it():
    got = errtail.why(TODAY)
    assert "unable to execute nft: No such file or directory" in got and "level=warning" in got and "aardvark-dns" in got


def test_the_last_error_line_is_kept_whole_even_after_a_long_text():
    text = "warning " * 400 + "\nsome noise\nError: first\nmore noise " * 3 + "\nError: the real cause: nft missing\ntrailing line\n"
    got = errtail.why(text)
    assert got.endswith("Error: the real cause: nft missing") and len(got) < 700


def test_without_an_error_line_it_is_head_and_tail_and_short_text_is_whole():
    assert errtail.why("short") == "short"
    long = "a" * 100 + "b" * 2000 + "z" * 100
    got = errtail.why(long)
    assert got.startswith("a" * 100) and got.endswith("z" * 100) and " ... " in got and len(got) < 500
    assert errtail.why(None) == "" and errtail.why("   \n") == ""


def test_the_probe_refusal_carries_the_error_line(monkeypatch):
    import subprocess

    def run(argv, **kw):
        return subprocess.CompletedProcess(argv, 126, stdout="", stderr=TODAY)
    with pytest.raises(candidate.Refused) as e:
        candidate.probe_block(run, "net", "golang:1.25.11-trixie")
    assert "the probe container could not run" in str(e.value) and "unable to execute nft" in str(e.value)


ALLOWED = {("collect_copy.py", "[-5:]"): "a list of the last 5 errors", ("diag606.py", "[-1000:]"): "a list of events",
           ("load606.py", "[-1:]"): "a list", ("slowcall.py", "[-32:]"): "a list of records"}


def bare_tails(sources: dict[str, str]) -> list[str]:
    """Slices `x[-N:]` of a stderr / message / stripped text in bench/*.py (the shape that cut run 34's cause off): refused unless allowed."""
    bad = []
    for name, src in sources.items():
        for n in ast.walk(ast.parse(src)):
            if isinstance(n, ast.Subscript) and isinstance(n.slice, ast.Slice) and isinstance(n.slice.lower, ast.UnaryOp) \
                    and n.slice.upper is None:
                seg = ast.get_source_segment(src, n) or ""
                if re.search(r"stderr|message|strip\(\)", seg) and (name, "[" + seg.rsplit("[", 1)[1]) not in ALLOWED:
                    bad.append(f"{name}:{n.lineno}: {seg[:90]}")
    return bad


def _sources() -> dict[str, str]:
    return {Path(f).name: Path(f).read_text() for f in sorted(glob.glob(str(BENCH / "bench" / "*.py")))}


def test_no_failure_message_in_the_bench_trims_stderr_to_a_bare_tail():
    assert bare_tails(_sources()) == []


def test_mutant_the_old_slice_back_in_candidate_goes_red():
    src = _sources()
    assert "errtail.why(control.stderr)" in src["candidate.py"]
    src["candidate.py"] = src["candidate.py"].replace("errtail.why(control.stderr)", "(control.stderr or '').strip()[-200:]")
    assert any(b.startswith("candidate.py") for b in bare_tails(src))
