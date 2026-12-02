"""`flect.Pluralize` (github.com/gobuffalo/flect v1.0.3), ported, for the one thing the bench needs it for: the plural a composition CRD carries.

WHY: core-provider has plumbing's crdgen generate the CompositionDefinition's CRD, which names it `strings.ToLower(flect.Pluralize(Kind))`
(plumbing crdgen/transpile.go:1055, `Names.Plural` at :1079; the earlier controller-gen path is the same call, controller-tools pkg/crd/spec.go:66).
The composition-dynamic-controller's discovery returns that plural, and plumbing InjectGlobalValues writes it as `global.compositionResource`. `kind.lower() + "s"` is
wrong for 16 of the 66 kinds of installer 0.3.735 (Agentiko -> agentikoes, KrateoSseProxy -> krateosseproxies, a kind that is already plural
stays), and a list of plurals drifts with the next pin, so the RULE is here and the next pin's kinds follow it.

THE ALGORITHM (flect pluralize.go `Ident.Pluralize`, ident.go `toParts`, plural_rules.go `init`), line for line: the string is split into parts
(a new part at each upper-case letter after a non-upper one, at spaces/`_`/`:`/`-`/`/`, and an acronym ends a part); only the LAST part is
inflected. (1) the whole string in the dictionary's singular->plural map: that plural; the whole string, or the last part lower-cased, is already
a plural of the dictionary: unchanged; the last part lower-cased is a dictionary singular: its plural (capitalised when the part is); (2) the first
of the ordered suffix rules the last part ends with (the dictionary's words, last first, each preceded by a no-op rule on its plural; then the
suffix list, each rule preceded by a no-op rule on its replacement); (3) a part ending in `s` is unchanged; (4) else `s` is appended.
The data (dictionary, suffix list, acronyms) is flect's own, transcribed by tests/fixtures/plurals/gen_flect_data.py into flect_data.py.

PROOF: tests/test_1703_flect_pluralize.py compares this port with the plural flect itself gave (a Go program run over every kind of installer
0.3.735's pins and 400+ more words, golden in tests/fixtures/plurals/flect_v1.0.3_golden.json). NOT CONFIRMED: a flect release other than v1.0.3
(core-provider pins v1.0.3, go.mod:10), a custom inflections.json / acronyms.json loaded by flect from its working directory (flect reads them
at init; core-provider ships none).
"""

from __future__ import annotations

import unicodedata

from bench.flect_data import ACRONYMS, DICTIONARY, SUFFIXES

SPACES = "_ :-/"
_ACRONYMS = frozenset(ACRONYMS)

SINGLE_TO_PLURAL: dict[str, str] = {}
PLURAL_TO_SINGLE: dict[str, str] = {}


def _build() -> list[tuple[str, str | None]]:
    """The maps and the ordered suffix rules, as flect's two init()s build them. A rule is (suffix, replacement); replacement None = no-op."""
    for wd in DICTIONARY:
        plural = wd.get("plural") or (wd["singular"] if wd["uncountable"] else "")
        SINGLE_TO_PLURAL[wd["singular"]] = plural
        if not wd["unidirectional"]:
            PLURAL_TO_SINGLE[plural] = wd["singular"]
            if wd.get("alternative"):
                PLURAL_TO_SINGLE[wd["alternative"]] = wd["singular"]
    rules: list[tuple[str, str | None]] = []
    for sfx, repl in SUFFIXES:                      # InsertPluralRule from the last to the first prepends [noop(repl), rule(sfx)]: first stays first
        rules += [(repl, None), (sfx, repl)]
    for wd in DICTIONARY:                           # then each non-exact word prepends [noop(plural), rule(singular)]: the LAST word ends up first
        if wd["exact"]:
            continue
        plural = wd.get("plural") or (wd["singular"] if wd["uncountable"] else "")
        rules = [(plural, None), (wd["singular"], plural)] + rules
    return rules


_RULES = _build()


def _is_space(c: str) -> bool:
    return c in SPACES or c.isspace()


def _xappend(parts: list[str], s: str) -> None:
    s = s.strip()
    for x in SPACES:
        s = s.strip(x)
    if s.upper() in _ACRONYMS:
        s = s.upper()
    if s != "":
        parts.append(s)


def to_parts(s: str) -> list[str]:
    """flect ident.go toParts."""
    parts: list[str] = []
    s = s.strip()
    if not s:
        return parts
    if s.upper() in _ACRONYMS:
        return [s.upper()]
    prev = ""
    x: list[str] = []
    for c in s:
        if _is_space(c):
            _xappend(parts, "".join(x))
            x = [c]
            prev = c
            continue
        if c.isupper() and not (prev and prev.isupper()):
            _xappend(parts, "".join(x))
            x = [c]
            prev = c
            continue
        if c.isupper() and "".join(x).upper() in _ACRONYMS:
            _xappend(parts, "".join(x))
            x = [c]
            prev = c
            continue
        if c.isalpha() or c.isdigit() or unicodedata.category(c).startswith("P") or c == "`":
            prev = c
            x.append(c)
            continue
        _xappend(parts, "".join(x))
        x = []
        prev = c
    _xappend(parts, "".join(x))
    return parts


def _capitalize(s: str) -> str:
    return "" if not to_parts(s) else s[:1].title() + s[1:]


def pluralize(s: str) -> str:
    """flect.Pluralize(s)."""
    parts = to_parts(s)
    if not parts:
        return ""
    last = parts[-1]
    if s in SINGLE_TO_PLURAL:
        return SINGLE_TO_PLURAL[s]
    if s in PLURAL_TO_SINGLE:
        return s
    ls = last.lower()
    if ls in PLURAL_TO_SINGLE:
        return s
    if ls in SINGLE_TO_PLURAL:
        p = SINGLE_TO_PLURAL[ls]
        if last == _capitalize(last):
            p = _capitalize(p)
        return s.removesuffix(last) + p
    for sfx, repl in _RULES:
        if last.endswith(sfx):
            return s.removesuffix(last) + (last if repl is None else last[:len(last) - len(sfx)] + repl)
    if ls.endswith("s"):
        return s
    return s + "s"


def crd_plural(kind: str) -> str:
    """The `plural` of the CRD generated for a kind: strings.ToLower(flect.Pluralize(kind)) (plumbing crdgen/transpile.go:1055)."""
    return pluralize(kind).lower()
