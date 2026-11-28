"""Run 32's fetch: one scp of a ~1 GB archive failed twice (rc=1 at 310 MB, then a timeout), after run 31's came back
truncated, while the run directory already had a verified durable copy in the bucket.

  - the launcher uploads each evidence directory to the bucket at its final stage (run606_arm.sh durable_evidence),
    verified as a run directory is, so the VM holds nothing unique;
  - `vm606 fetch` takes from the bucket what it holds (verified per file against the durable manifest) and scps only
    the rest;
  - `vm606 fetch-evidence` re-judges a single-arm launch (plan/single.json) from its durable copy through
    bench.reevaluate, as it re-judges a pair.
Against the fake gcloud (tests/fake_vm606.py with tests/fake_gcs.py) whose VM and Cloud Storage are directories."""

from __future__ import annotations

import json
import shutil

import pytest

from bench import durable, evidence, vm606
from tests import fake_vm606
from tests.test_run15_customer_latency import NA, pairbed  # noqa: F401  (fixture singlebed builds on)
from tests.test_run606_single import _launch_id, _single, _verdict, singlebed  # noqa: F401  (fixture)
from tests.test_vm606 import RUN, _run, _state, fake  # noqa: F401  (fixture)
from tests.test_vm606_single import ONE, SINGLE, _vm_after_one_arm

PROJECT = "operations-dev-krateo-io"
BUCKET = durable.bucket_name(PROJECT)
N1 = ONE["RUN_NAME_N1"]
LAUNCH = f"{SINGLE}-20261128T034500Z-4242"


def _objects(fake_dir):
    root = fake_dir.parent / "gcs" / BUCKET
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()) if root.exists() else []


def _put(data, *, runs=(), evidences=()):
    """What the launcher left in the bucket: the named run directories and evidence directories of the VM."""
    for n in runs:
        ok, msg = durable.upload(BUCKET, LAUNCH, str(data / "runs" / "606" / n))
        assert ok, msg
    for n in evidences:
        ok, msg = durable.upload(BUCKET, LAUNCH, str(data / "evidence" / "606" / n), durable.EVIDENCE)
        assert ok, msg


@pytest.fixture(autouse=True)
def _wanted(monkeypatch):
    """The members fetch told the VM to pack (fetch_script's `wanted`)."""
    seen: list[list[str]] = []
    real = vm606.fetch_script

    def spy(run, sha, wanted):
        seen.append(list(wanted))
        return real(run, sha, wanted)
    monkeypatch.setattr(vm606, "fetch_script", spy)
    return seen


def test_an_evidence_directory_goes_up_beside_the_run_directories_verified(fake, tmp_path, monkeypatch):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    ev = data / "evidence" / "606" / N1
    ok, msg = durable.upload(BUCKET, LAUNCH, str(ev), durable.EVIDENCE)
    assert ok and f"gs://{BUCKET}/runs/{LAUNCH}/evidence/{N1}/" in msg, msg
    objs = _objects(fake)
    assert f"runs/{LAUNCH}/evidence/{N1}.durable-manifest.json" in objs and f"runs/{LAUNCH}/evidence/{N1}/MANIFEST.json" in objs
    # the same name as a run directory: the two never meet
    ok, msg = durable.upload(BUCKET, LAUNCH, str(data / "runs" / "606" / N1))
    assert ok and f"runs/{LAUNCH}/{N1}.durable-manifest.json" in _objects(fake)
    ok, msg = durable.download(BUCKET, LAUNCH, N1, str(tmp_path / "dl"), durable.EVIDENCE)
    assert ok and (tmp_path / "dl" / N1 / "MANIFEST.json").read_bytes() == (ev / "MANIFEST.json").read_bytes()


def test_the_launchers_evidence_that_did_not_list_back_is_not_a_copy(fake, tmp_path, monkeypatch):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    monkeypatch.setenv("FAKE_GCS_LIST_DROP", "MANIFEST.json")
    ok, msg = durable.upload(BUCKET, LAUNCH, str(data / "evidence" / "606" / N1), durable.EVIDENCE)
    assert not ok and "MANIFEST.json: not in the bucket" in msg


def test_the_single_launcher_copies_its_evidence_directory_at_its_final_stage(singlebed):  # noqa: F811
    repo, fake, env, tmp = singlebed
    _verdict(fake, "PASS")
    p = _single(repo, env)
    assert p.returncode == 0, p.stderr[-3000:]
    log = (tmp / "single" / "single.log").read_text()
    launch = _launch_id(tmp)
    root = fake / "gcs" / BUCKET / "runs" / launch / "evidence"
    name = f"single-{NA}"
    assert (root / f"{name}.durable-manifest.json").is_file(), log[-3000:]
    assert f"evidence (launch): durable copy verified: gs://{BUCKET}/runs/{launch}/evidence/{name}/" in log
    assert log.index("evidence (launch): durable copy verified") > log.index("evidence final:")
    assert f"evidence (run A): none at" in log      # the stand-in run publishes none: nothing to copy, said
    m = json.loads((root / f"{name}.durable-manifest.json").read_text())
    assert "MANIFEST.json" in m["files"]


def test_evidence_that_did_not_reach_the_bucket_is_exit_5_whatever_the_verdict(singlebed):  # noqa: F811
    """the run directory has no MANIFEST.json, the evidence directories do: a listing short of it fails only the
    evidence copies (mutation: not counting their failure turns this RED)"""
    repo, fake, env, tmp = singlebed
    _verdict(fake, "PASS")
    p = _single(repo, env, FAKE_GCS_LIST_DROP="MANIFEST.json")
    log = (tmp / "single" / "single.log").read_text()
    assert p.returncode == 5 and "EVIDENCE NOT DURABLE (evidence launch)" in log, log[-3000:]
    assert "that evidence directory is only on this machine" in log
    assert "the launch is NOT finished: its evidence is not safe (exit 5)" in log


# ─── fetch ──────────────────────────────────────────────────────────────────────────────────────

def test_fetch_takes_the_run_directory_from_the_bucket_and_scps_only_the_rest(fake, capsys, monkeypatch, _wanted):  # noqa: F811
    """Run 32's shape: the bucket holds the run directory, not the evidence. The VM no longer has the run directory
    (so scp cannot have been its source), and the archive it packs holds the evidence directories only."""
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1])
    want = {p.relative_to(data / "runs" / "606" / N1).as_posix(): p.read_bytes()
            for p in (data / "runs" / "606" / N1).rglob("*") if p.is_file()}
    shutil.rmtree(data / "runs" / "606" / N1)
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    got = {p.relative_to(evidence.run_dir(N1)).as_posix(): p.read_bytes() for p in evidence.run_dir(N1).rglob("*") if p.is_file()}
    assert got == want
    assert f"runs/606/{N1}: durable copy downloaded and verified" in out
    assert f"evidence/606/{N1}: not in the bucket: fetched over scp" in out
    for n in (N1, SINGLE):
        assert f"evidence {n}: verified against its MANIFEST.json (stage final)" in out
    assert sorted(_wanted[-1]) == sorted([f"evidence/606/{N1}", f"runs/606/{SINGLE}", f"evidence/606/{SINGLE}"])
    st = _state()
    assert st["fetched"] is True and st["fetched_from_bucket"] == [f"runs/606/{N1}"]


def test_fetch_with_everything_in_the_bucket_scps_only_the_launchs_own_directory(fake, capsys, monkeypatch, _wanted):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1], evidences=[N1, SINGLE])
    want = (data / "evidence" / "606" / SINGLE / "MANIFEST.json").read_bytes()
    for t in ("runs", "evidence"):
        shutil.rmtree(data / t / "606" / N1)
    shutil.rmtree(data / "evidence" / "606" / SINGLE)
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    assert (evidence.evidence_dir(SINGLE) / "MANIFEST.json").read_bytes() == want
    assert (evidence.run_dir(N1) / "run.log").is_file() and (evidence.evidence_dir(N1) / "MANIFEST.json").is_file()
    assert _wanted[-1] == [f"runs/606/{SINGLE}"]
    assert f"evidence {N1}: verified against its MANIFEST.json (stage final)" in out


def test_a_bucket_copy_that_does_not_verify_refuses_the_fetch_and_never_scps(fake, capsys, monkeypatch, _wanted):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1])
    monkeypatch.setenv("FAKE_GCS_CORRUPT", "run.log")
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 2, err + out
    assert f"runs/606/{N1}: the bucket's copy does not verify" in err and "not fetched over scp" in err
    assert "run.log: sha256" in err
    assert _wanted == []                                              # the VM was never asked to pack anything
    assert not [c for c in fake_vm606.calls(fake) if c["argv"][:2] in (["compute", "scp"], ["compute", "ssh"])
                and "fetch.tar" in " ".join(c["argv"])]
    assert not evidence.run_dir(N1).exists() and _state().get("fetched") is not True


def test_a_bucket_that_cannot_be_read_refuses_the_fetch_and_never_scps(fake, capsys, monkeypatch, _wanted):  # noqa: F811
    _vm_after_one_arm(fake, monkeypatch)
    monkeypatch.setenv("FAKE_GCS_LIST_FAIL", "1")
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 2 and "the evidence bucket could not be read" in err and "nothing is fetched over scp" in err
    assert _wanted == [] and not evidence.run_dir(N1).exists()


def test_a_launch_the_bucket_does_not_hold_is_scpd_whole(fake, capsys, monkeypatch, _wanted):  # noqa: F811
    _vm_after_one_arm(fake, monkeypatch)                              # nothing was ever uploaded
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    assert "no launch of this name there" in out and len(_wanted[-1]) == 4
    assert (evidence.run_dir(N1) / "run.log").is_file()


def test_two_launches_of_one_name_in_the_bucket_are_refused_unless_one_is_named(fake, capsys, monkeypatch):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1])
    ok, msg = durable.upload(BUCKET, f"{SINGLE}-20261129T000000Z-1", str(data / "runs" / "606" / N1))
    assert ok, msg
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 2 and "holds 2 launches" in err and not evidence.run_dir(N1).exists()
    rc, out, err = _run(capsys, "fetch", "--run", RUN, "--launch-id", LAUNCH)
    assert rc == 0, err + out
    assert f"runs/606/{N1}: durable copy downloaded and verified" in out


def test_launch_ids_reads_the_ids_under_a_launch_name_only(fake, monkeypatch):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1])
    assert durable.launch_ids(BUCKET, SINGLE) == [LAUNCH]
    assert durable.launch_ids(BUCKET, SINGLE + "-other") == []


# ─── re-judging a single-arm launch ─────────────────────────────────────────────────────────────

def _single_launch(data, tmp_path):
    plan = tmp_path / "plan"
    plan.mkdir()
    (plan / "single.json").write_text(json.dumps({"kind": "single", "bench_sha": "c" * 40, "started": 1.0, "run": {
        "label": "N1", "run_name": N1, "tag": "t", "digest": "sha256:" + "a" * 64, "out": str(data / "runs" / "606" / N1)}}))
    ok, msg = durable.upload(BUCKET, LAUNCH, str(plan))
    assert ok, msg
    _put(data, runs=[N1])


def test_fetch_evidence_of_a_single_launch_downloads_the_run_and_evaluates_it_with_reevaluate(fake, monkeypatch, tmp_path):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _single_launch(data, tmp_path)
    seen = {}

    def fake_main(argv):
        seen["argv"] = argv
        seen["run_log"] = (tmp_path / "dl" / N1 / "run.log").read_text()
        (tmp_path / "dl" / f"{N1}.reevaluated.json").write_text("{}")
        return 3
    from bench import reevaluate
    monkeypatch.setattr(reevaluate, "main", fake_main)
    lines = []
    assert durable.rejudge(BUCKET, LAUNCH, str(tmp_path / "dl"), say=lines.append) == 3     # reevaluate's own exit
    assert seen["argv"] == [str(tmp_path / "dl" / N1), "--out", str(tmp_path / "dl" / f"{N1}.reevaluated.json")]
    assert seen["run_log"] == f"{N1}: run complete\n"                                      # the download, verified
    assert any("durable copy downloaded and verified" in ln for ln in lines)
    again = []
    assert durable.rejudge(BUCKET, LAUNCH, str(tmp_path / "dl"), say=again.append) == 2     # never over an earlier one
    assert any("already exists" in ln or "already" in ln for ln in again)


def test_the_vm606_command_reaches_the_single_rejudge(fake, monkeypatch, tmp_path, capsys):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _single_launch(data, tmp_path)
    from bench import reevaluate
    monkeypatch.setattr(reevaluate, "main", lambda argv: 4)
    rc, out, err = _run(capsys, "fetch-evidence", "--launch", LAUNCH, "--dest", str(tmp_path / "dl"))
    assert rc == 4, out + err
    assert (tmp_path / "dl" / N1 / "run.log").is_file()


def test_a_single_rejudge_whose_run_has_no_verified_copy_is_invalid_and_evaluates_nothing(fake, monkeypatch, tmp_path):  # noqa: F811
    data = _vm_after_one_arm(fake, monkeypatch)
    _single_launch(data, tmp_path)
    monkeypatch.setenv("FAKE_GCS_CORRUPT", "run.log")
    from bench import reevaluate
    called = []
    monkeypatch.setattr(reevaluate, "main", lambda argv: called.append(argv) or 0)
    lines = []
    assert durable.rejudge(BUCKET, LAUNCH, str(tmp_path / "dl"), say=lines.append) == 3
    assert not called and any("no verified durable copy: INVALID" in ln for ln in lines)


def test_a_single_rejudge_runs_the_real_evaluator_over_the_download(fake, monkeypatch, tmp_path):  # noqa: F811
    """no stand-in for reevaluate: it REFUSES a run directory whose settings its evidence cannot decide, which proves
    the real module was reached with the verified download (exit 2: refused, named)"""
    data = _vm_after_one_arm(fake, monkeypatch)
    _single_launch(data, tmp_path)
    assert durable.rejudge(BUCKET, LAUNCH, str(tmp_path / "dl"), say=lambda _m: None) == 2
    assert not (tmp_path / "dl" / f"{N1}.reevaluated.json").exists()
    assert pytest is not None


# ─── the archive holds only bytes that exist nowhere else ───────────────────────────────────────

@pytest.fixture
def _archive(monkeypatch):
    """The names in the fetch archive as it arrived (vm606.scp's destination), before fetch unpacks and removes it."""
    import os
    import tarfile
    seen: list[tuple[list[str], int]] = []
    real = vm606.scp

    def spy(src, dst, project, zone, **kw):
        r = real(src, dst, project, zone, **kw)
        if dst.endswith("fetch.tar") and r[0] == 0:
            with tarfile.open(dst) as tf:
                seen.append(([m.name for m in tf.getmembers()], os.path.getsize(dst)))
        return r
    monkeypatch.setattr(vm606, "scp", spy)
    return seen


def test_the_archive_excludes_the_launchers_durable_download_run_32s_layout(fake, capsys, monkeypatch, _archive):  # noqa: F811
    """Run 32: the launch directory held `<launch dir>.durable/<run dir>` (454 files, ~1 GB), the launcher's verified
    download of the bucket's copy, and the archive carried it a second time. Any `*.durable` subtree is the bucket's
    content: never packed. The run directory is in the bucket and gone from the VM, as for run 32."""
    data = _vm_after_one_arm(fake, monkeypatch)
    _put(data, runs=[N1])
    shutil.rmtree(data / "runs" / "606" / N1)
    dl = data / "runs" / "606" / SINGLE / f"{SINGLE}.durable" / N1
    dl.mkdir(parents=True)
    (dl / "k6.json.gz").write_bytes(b"x" * 400_000)                   # the run directory again
    (dl / "run.log").write_text("again\n")
    (data / "runs" / "606" / SINGLE / "single.log").write_text("the launcher's own bytes\n")
    rc, out, err = _run(capsys, "fetch", "--run", RUN)
    assert rc == 0, err + out
    names, size = _archive[-1]
    assert not [n for n in names if ".durable" in n], names
    assert any(n.endswith("single.log") for n in names)               # what exists nowhere else is packed
    assert not any(f"runs/606/{N1}" in n for n in names)              # the bucket's run directory is not
    assert size < 100_000, size                                       # an evidence-sized remainder, not the run
    assert (evidence.run_dir(SINGLE) / "single.log").read_text() == "the launcher's own bytes\n"
    assert not list(evidence.run_dir(SINGLE).rglob("*.durable"))
    assert (evidence.run_dir(N1) / "run.log").is_file()               # from the bucket
