"""THE INSTALLER'S OWN FILES, verbatim, vendored as fixtures: installer tag 0.3.754 (tag object
6066bfbe3868f02542a211bf5cbf15434d342162 -> commit 69312dbd061c2fb79df8723b0083a857e320f522), the version
the bench pins; the sha256 of each is pinned by tests/test_pull_secret_fidelity.py.

  chart/templates/imagepull-secret.yaml : the guard that derives the image-pull Secret (the default name,
      `not bootstrap.coreProvider.enabled`, inst.imagePullOn, a credential) and its one `lookup`.
      Byte-identical to 0.3.735's (diffed 2026-12-06).
  chart/templates/_helpers.tpl : the whole file. inst.imagePullSecretName, inst.imagePullOn and
      inst.imagePullAuths are what the guard evaluates; they include inst.privateImageComponents and
      inst.componentsYaml.

Two ways the suite's fake installers use them:
  - the fidelity tests' chart carries the whole _helpers.tpl: every define the guard reaches is the real one,
    and the fixture supplies only the DATA inst.componentsYaml reads (files/component-pins.min.yaml, ...);
  - the run606 harness's chart (tests/test_run606_real_sequence.py) keeps its OWN inst.privateImageComponents
    and inst.componentsYaml (they are the variants its tests turn: FAKE_PRIVATE_IMAGES, FAKE_INSTALLER_PINS),
    and carries the REAL three defines above, extracted from the vendored file by name (derive_defines),
    with the real imagepull-secret.yaml.
"""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures" / "installer_0_3_754"
DERIVE_FIXTURE = FIXTURES / "imagepull-secret.yaml"
HELPERS_FIXTURE = FIXTURES / "_helpers.tpl"
VENDORED = {DERIVE_FIXTURE: "b23b3c54411428996b4c09affb848f9906d5d4a9b43bff96076e82041ac814b2",
            HELPERS_FIXTURE: "a8439e2bb42c7b2e47f99b1ac44e4e55964e214571c28fe2d9d7ad6ae5e39701"}
#: the defines the guard evaluates (and so the harness's chart takes from the real file)
GUARD_DEFINES = ("inst.imagePullSecretName", "inst.imagePullOn", "inst.imagePullAuths")

# a template comment (skipped whole: it may hold braces), else an action
_TOKEN = re.compile(r"\{\{-?\s*/\*.*?\*/\s*-?\}\}|\{\{-?\s*(define|if|range|with|end)\b[^}]*\}\}", re.S)
_OPENERS = ("define", "if", "range", "with")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def define_block(text: str, name: str) -> str:
    """The text of `{{- define "name" -}} ... {{- end -}}`, verbatim, found by walking the template's
    actions with a depth count (a nested if / range / with ends with its own `end`)."""
    start = re.search(r'\{\{-?\s*define\s+"' + re.escape(name) + r'"[^}]*\}\}', text)
    if not start:
        raise ValueError(f"no define {name!r} in the vendored template")
    depth = 0
    for m in _TOKEN.finditer(text, start.start()):
        word = m.group(1)
        if word is None:
            continue
        depth += 1 if word in _OPENERS else -1
        if depth == 0:
            return text[start.start():m.end()]
    raise ValueError(f"define {name!r} is not closed")


def derive_defines() -> str:
    """The guard's defines, verbatim from the vendored _helpers.tpl, one per paragraph."""
    text = HELPERS_FIXTURE.read_text(encoding="utf-8")
    return "\n\n".join(define_block(text, n) for n in GUARD_DEFINES) + "\n"
