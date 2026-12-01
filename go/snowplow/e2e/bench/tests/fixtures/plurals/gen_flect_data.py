"""Generate bench/flect_data.py from gobuffalo/flect v1.0.3's own source (the data, not the plurals of any kind)."""
import re
import sys

SRC = "/Users/diegobraga/go/pkg/mod/github.com/gobuffalo/flect@v1.0.3/"
OUT = "/Users/diegobraga/krateo/snowplow-cache/snowplow/.claude/worktrees/gate-118cv2/go/snowplow/e2e/bench/bench/flect_data.py"
pr = open(SRC + "plural_rules.go").read()
dic = pr[pr.index("var dictionary = []word{"):pr.index("// singleToPlural is the highest")]
words = []
for m in re.finditer(r"^\s*\{(singular:.*)\},\s*(//.*)?$", dic, re.M):
    body = m.group(1)
    d = {}
    for k in ("singular", "plural", "alternative"):
        mm = re.search(k + r':\s*"([^"]*)"', body)
        if mm:
            d[k] = mm.group(1)
    for k in ("unidirectional", "uncountable", "exact"):
        d[k] = bool(re.search(k + r":\s*true", body))
    words.append(d)
sfx = pr[pr.index("var singularToPluralSuffixList"):pr.index("func init() {\n\tfor i := len(singularToPluralSuffixList)")]
suffixes = re.findall(r'^\s*\{"([^"]*)",\s*"([^"]*)"\},', sfx, re.M)
ac = open(SRC + "acronyms.go").read()
ac = ac[ac.index("var baseAcronyms"):]
ac = ac[:ac.index("\n}\n")]
acr = re.findall(r'"([^"]+)":\s*true', ac)
assert len(words) == 126 and len(suffixes) == 77 and len(acr) > 100, (len(words), len(suffixes), len(acr))
with open(OUT, "w") as fh:
    fh.write('"""DATA of github.com/gobuffalo/flect v1.0.3, generated from its plural_rules.go (dictionary, singularToPluralSuffixList) and acronyms.go\n'
             '(baseAcronyms) by a transcription script (tests/fixtures/plurals/gen_flect_data.py). It is the library\'s own table, not a per-kind list:\n'
             'bench/flect_pluralize.py runs flect.Pluralize\'s algorithm over it. Do not edit by hand."""\n\n')
    fh.write("DICTIONARY = " + repr(words) + "\n\n")
    fh.write("SUFFIXES = " + repr(suffixes) + "\n\n")
    fh.write("ACRONYMS = " + repr(sorted(set(acr))) + "\n")
print(len(words), len(suffixes), len(set(acr)))
