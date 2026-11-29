"""A stubbed spa.js for the tests that run navigate.js under node (or k6) with the walk replaced.

navigate.js imports a fixed list of names from spa.js. A test's stub defines the ones it replaces (firstLoad,
walkTree, ...); every other name navigate.js imports is the REAL spa.js's (a pure helper such as serveOutcomeOf).
`stubbed_spa` derives that list from navigate.js itself, so a new export of spa.js that navigate.js imports can
never break a stub that was written before it existed: the stub re-exports the real one from `real_name`."""

from __future__ import annotations

import re
from pathlib import Path

from tests.test_run606_real_sequence import BENCH_DIR

_IMPORT = re.compile(r"import\s*\{([^}]*)\}\s*from\s*'\./spa\.js'")


def navigate_imports() -> list[str]:
    m = _IMPORT.search((BENCH_DIR / "k6" / "navigate.js").read_text())
    assert m, "navigate.js no longer imports from './spa.js' the way spa_stub reads it"
    return [n.strip() for n in m.group(1).split(",") if n.strip()]


def stubbed_spa(stub_src: str, real_name: str = "spa_real.mjs") -> str:
    """`stub_src` plus a re-export from `real_name` of every name navigate.js imports that the stub does not define."""
    defined = set(re.findall(r"export\s+(?:async\s+)?(?:function|const|let|class)\s+(\w+)", stub_src))
    for group in re.findall(r"export\s*\{([^}]*)\}", stub_src):
        defined |= {n.strip().split(" as ")[-1] for n in group.split(",") if n.strip()}
    missing = [n for n in navigate_imports() if n not in defined]
    return stub_src + (f"\nexport {{ {', '.join(missing)} }} from './{real_name}'\n" if missing else "")


def write_stubbed_spa(tmp_path: Path, stub_src: str) -> None:
    """spa.mjs (the stub, completed) and spa_real.mjs (the real spa.js) in `tmp_path`."""
    (tmp_path / "spa_real.mjs").write_text((BENCH_DIR / "k6" / "spa.js").read_text())
    (tmp_path / "spa.mjs").write_text(stubbed_spa(stub_src))
