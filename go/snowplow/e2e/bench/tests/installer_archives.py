"""The published installer archives the suite renders with the real helm (tests/fixtures/installer_charts),
and which one a run can install.

A run writes krateo-057's features and component values, recorded at ONE installer version
(bench/installer_features.py, bench/installer_component_values.py; #1572), and refuses, before any
values are written or any cluster exists, an installer that cannot express them (check_chart). So the
only archive a test renders with a run's values is RECORDED: the published archive of the version the
record was read on. The older archives (0.3.545, 0.3.616, 0.3.641) stay for what they are about, their
history and their shape, and every one of them is refused by the chart check
(tests/test_installer_features.py holds that). Nothing here rewrites a run's values for an old chart.

When 057's record is re-taken on a new installer, test_the_suite_holds_the_archive_of_the_recorded_installer
fails until the new version's published archive is added here, and the tests that read RECORDED's own
facts (its private-image list, its routes, its page charts) are re-read from it.
"""

from __future__ import annotations

import hashlib
import tarfile
from pathlib import Path

CHARTS = Path(__file__).resolve().parent / "fixtures" / "installer_charts"
#: each archive's own sha256, as `helm pull oci://ghcr.io/krateo-platformops/charts/installer --version V` gave it
SHA256 = {
    "0.3.545": "ff89684302ec33852f390279f2cbd9d069fc65b39ce1ad566b5bf6907653efc1",
    "0.3.616": "614280d447301d7df1a7779e8618eeb079ccb99e7d28ef4bc3e8d466d0c9f285",
    "0.3.641": "d6692a9f3910d29b7b2ea7bf4fafa1d7499bab5686281259ce31fa25ecbc309b",
    # pulled 2026-11-30, the registry's manifest digest sha256:8a79fad1e6b878ee96cb9e845430fe52e5310008235e2a2ff7b44733ee9cfff3
    "0.3.735": "d39a194e05bf6318c3d6c4c76ea599e40edc032ce587fc42558da6c6f2bbf8ab",
    # pulled 2026-12-05, the registry's manifest digest sha256:c0bb0ddc16e04531d65b2dde3c6bd3a4a5f1850c93be8d677c0c53f7900fe4e0
    "0.3.754": "339ef634122a8c446c698bdd76a3bb67c6190fd4b315f166902fcc411dc2ed9f",
}
#: the archive of the installer krateo-057's record was read on: the one a run's values render against
RECORDED = "0.3.754"
#: the archives a run's chart check refuses (they cannot express 057's recorded features)
BEFORE_THE_RECORD = tuple(v for v in SHA256 if v != RECORDED)


def archive(version: str) -> Path:
    src = CHARTS / f"installer-{version}.tgz"
    assert hashlib.sha256(src.read_bytes()).hexdigest() == SHA256[version], src
    return src


def pull(into: Path, version: str) -> Path:
    """The pull directory, as `helm pull --untar -d <dir>` leaves it (<dir>/installer)."""
    into.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive(version)) as tf:
        tf.extractall(into, filter="data")
    return into


def values_schema_file(version: str = RECORDED) -> str:
    """The path of a copy of that installer archive's own installer/values.schema.json (extracted once per process into a temp directory): what a
    harness fake installer takes its ROOT keys from, so a stub schema cannot drift from the real one (#1703: the stub declared only componentValues
    and features, and the Installer CRD's pruning, applied by the render check, dropped internalTls)."""
    import tempfile
    cache = _SCHEMA_FILES
    if version not in cache:
        d = tempfile.mkdtemp(prefix="installer-schema-")
        with tarfile.open(archive(version)) as tf:
            member = tf.extractfile("installer/values.schema.json")
            assert member is not None, f"installer-{version}.tgz has no installer/values.schema.json"
            path = Path(d) / "values.schema.json"
            path.write_bytes(member.read())
        cache[version] = str(path)
    return cache[version]


_SCHEMA_FILES: dict[str, str] = {}
