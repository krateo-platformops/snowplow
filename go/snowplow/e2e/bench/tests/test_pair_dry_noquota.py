"""bench/pair_dry_noquota.sh (#1771): the pair launcher's dry pass behind a gcloud shim. A dry pass that refuses
before any gcloud call leaves no gcloud-calls file: that is 0 calls, said so, never "No such file or directory"."""

import os
import subprocess
import sys
from pathlib import Path

BENCH = Path(__file__).resolve().parent.parent
SCRIPT = BENCH / "pair_dry_noquota.sh"


def _bench_dir(tmp_path: Path, launcher: str) -> tuple[Path, str]:
    b = tmp_path / "bench"
    b.mkdir()
    (b / "run606_pair.sh").write_text(launcher)
    env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
           "GIT_COMMITTER_EMAIL": "t@t"}
    for argv in (["init", "-q"], ["add", "."], ["commit", "-qm", "x"]):
        subprocess.run(["git", "-C", str(b), *argv], check=True, env=env, capture_output=True)
    sha = subprocess.run(["git", "-C", str(b), "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    return b, sha


def _run(tmp_path, launcher):
    b, sha = _bench_dir(tmp_path, launcher)
    base = tmp_path / "env.in"
    base.write_text("FOO=@SHA8@\n")
    return subprocess.run(["bash", str(SCRIPT), str(base), "europe-west4-a", str(b), sha], capture_output=True,
                          text=True, timeout=60, env={**os.environ, "TMPDIR": str(tmp_path)})


def test_a_dry_pass_that_refuses_before_any_gcloud_call_is_zero_calls_not_an_error(tmp_path):
    p = _run(tmp_path, "#!/bin/sh\necho 'refusing: the registry step failed' >&2\nexit 2\n")
    assert p.returncode == 0
    assert "pair launcher dry pass rc=2" in p.stdout and "refusing: the registry step failed" in p.stdout
    assert ("gcloud calls (all refused by the shim): 0 (none: the dry pass refused before any gcloud call)"
            in p.stdout)
    assert "No such file" not in p.stdout + p.stderr


def test_the_calls_the_shim_recorded_are_counted_and_listed(tmp_path):
    p = _run(tmp_path, "#!/bin/sh\ngcloud compute regions describe europe-west4\nexit 2\n")
    assert "gcloud calls (all refused by the shim): 1" in p.stdout
    assert "gcloud compute regions describe europe-west4" in p.stdout
    assert "No such file" not in p.stdout + p.stderr


def test_the_mutant_without_the_guard_says_no_such_file(tmp_path, monkeypatch):
    """Without the existence guard the script reads the missing file (the old line) and says so."""
    mutant = tmp_path / "mutant.sh"
    mutant.write_text(SCRIPT.read_text().replace('if [ -f "$t/gcloud-calls" ]; then', "if true; then"))
    monkeypatch.setattr(sys.modules[__name__], "SCRIPT", mutant)
    p = _run(tmp_path, "#!/bin/sh\nexit 2\n")
    assert "No such file" in p.stdout + p.stderr
