#!/usr/bin/env bash
# pair_dry_noquota.sh <env base .in> <zone> <bench dir> <sha>: the pair launcher's OWN dry pass (run606_pair.sh,
# BENCH_606_DRY_RUN=1) with ZERO GCP calls: a `gcloud` shim first on PATH records every call and fails. The
# launcher runs each arm's run606.sh dry pass with its own per-arm env (runenv), THEN the one regional quota
# read (bench.gke gke-quotas, a gcloud read): the shim makes that read fail closed, so the launcher refuses
# there (exit 2, "nothing was created") and its statistics dry lines after it do not run. Output: the launcher's
# log, each arm's dry console, and the recorded gcloud calls (who called, in order).
#
# #1771: a dry pass that refuses BEFORE any gcloud call (a registry step that failed first) leaves no gcloud-calls
# file and no arm console: that is 0 calls and says so, never an "No such file or directory" from this script.
# #1773: the `| tr -d ' '` on the gcloud-call count is deliberate (the kit's older copy has no such strip): BSD/macOS
# `wc -l` pads its number with leading spaces, so without it the line reads "...shim):        1" there; GNU wc does not
# pad, so on Linux it changes nothing. The kit copy is replaced from here between runs.
# This copy is the one under test (tests/test_pair_dry_noquota.py); the operator's kit copy is
# kits/pair_dry_noquota.sh (hash-listed in kits/MANIFEST.sha256) and is replaced from here between runs.
set -uo pipefail
BASE="$1"; ZONE="$2"; B="$3"; SHA="$4"; SHA8="${SHA:0:8}"
[ "$(git -C "$B" rev-parse HEAD)" = "$SHA" ] || { echo "refusing: $B is not at $SHA" >&2; exit 2; }
t="$(mktemp -d "${TMPDIR:-/tmp}/pairdry.XXXXXX")"
mkdir "$t/bin"
printf '#!/bin/sh\necho "gcloud $*" >> %s/gcloud-calls\nexit 1\n' "$t" > "$t/bin/gcloud"; chmod +x "$t/bin/gcloud"
sed -e "s/@SHA8@/$SHA8/g" -e "s/@SHA@/$SHA/g" "$BASE" | grep -v '^#' | grep . > "$t/env"
set -a; . "$t/env"; set +a
cd "$B"
rc=0
PATH="$t/bin:$PATH" PAIR_NAME="pairdry-$SHA8" PAIR_OUT="$t/pair" ZONE="$ZONE" BENCH_606_DRY_RUN=1 \
  bash run606_pair.sh > "$t/pair.console" 2>&1 || rc=$?
echo "pair launcher dry pass rc=$rc; files: $t (pair.console, pair/dry-<L>.console, gcloud-calls)"
grep -E "dry pass OK|refusing|quota" "$t/pair.console" | tail -8
if [ -f "$t/gcloud-calls" ]; then
  echo "gcloud calls (all refused by the shim): $(wc -l < "$t/gcloud-calls" | tr -d ' ')"
  cut -c1-160 "$t/gcloud-calls" | sort | uniq -c | head
else
  echo "gcloud calls (all refused by the shim): 0 (none: the dry pass refused before any gcloud call)"
fi
for c in "$t"/pair/dry-*.console; do
  [ -f "$c" ] || continue                     # no arm console: the dry pass refused before any arm ran
  x="$(basename "$c" .console)"
  ls_="$(grep -n "DRY: load start: the drivers applied right after the pod record" "$c" | head -1 | cut -d: -f1)"
  gr="$(grep -n -- "--go-runtime-deadline <Ready + " "$c" | head -1 | cut -d: -f1)"
  ag="$(grep -c -E "snowplow_env agree|env agreement|SNOWPLOW_ENV_DIR|\.gone" "$c")"
  echo "$x: load start line ${ls_:-ABSENT}, Go runtime read (deadline Ready + GO_RUNTIME_S) line ${gr:-ABSENT}, removed-agreement traces $ag" \
       "$([[ -n "$ls_" && -n "$gr" && "$ls_" -lt "$gr" && "$ag" == 0 ]] && echo OK || echo FAIL)"
done
