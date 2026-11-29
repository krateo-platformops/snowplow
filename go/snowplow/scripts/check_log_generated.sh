#!/bin/bash
# check_log_generated.sh — the log's fragment gate (#1652).
#
# docs/log.md is STATIC and holds no entries; each entry is one fragment under
# go/snowplow/docs/log.d/. Two PRs that each add a fragment touch different files,
# so they never conflict. This gate keeps it that way:
#   1. every fragment is well-formed: named <YYYY-MM-DD>-<issue>-<slug>.md and
#      starting with a "## " heading (scripts/gen_log.sh enforces both);
#   2. docs/log.md carries no dated entry heading: an entry added there would put
#      every PR back on the same lines.
#
#   bash scripts/check_log_generated.sh              # the gate
#   bash scripts/check_log_generated.sh --self-test  # its discrimination proof
set -euo pipefail

cd "$(dirname "$0")/.."

# gate STATIC_FILE FRAGMENT_DIR — print every violation; non-zero when any.
gate() {
	local static=$1 dir=$2 fail=0
	if grep -q '^## [0-9]\{4\}-[0-9]\{2\}' "$static"; then
		echo "$static must hold no entries: it is static. Add one fragment instead:" >&2
		echo "  go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md" >&2
		fail=1
	fi
	LOG_D=$dir bash scripts/gen_log.sh >/dev/null || fail=1
	return $fail
}

if [ "${1:-}" = "--self-test" ]; then
	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	mkdir "$tmp/d"
	printf '# Log\n\n## Where the entries are\n' >"$tmp/static"
	printf '## 2026-11-30 — ok (#1)\n\nbody\n' >"$tmp/d/2026-11-30-1-ok.md"
	gate "$tmp/static" "$tmp/d" 2>/dev/null || { echo "self-test FAILED: a valid state was refused" >&2; exit 1; }
	printf '# Log\n\n## 2026-11-30 — x (#2)\n' >"$tmp/static_bad"
	if gate "$tmp/static_bad" "$tmp/d" 2>/dev/null; then echo "self-test FAILED: an entry in the static file was accepted" >&2; exit 1; fi
	printf 'no heading\n' >"$tmp/d/2026-11-30-2-noheading.md"
	if gate "$tmp/static" "$tmp/d" 2>/dev/null; then echo "self-test FAILED: a headingless fragment was accepted" >&2; exit 1; fi
	rm "$tmp/d/2026-11-30-2-noheading.md"
	printf '## 2026-11-30 — x\n' >"$tmp/d/badname.md"
	if gate "$tmp/static" "$tmp/d" 2>/dev/null; then echo "self-test FAILED: a badly named fragment was accepted" >&2; exit 1; fi
	echo "check_log_generated self-test: ok"
	exit 0
fi

gate ../../docs/log.md docs/log.d
echo "docs/log.md is static; $(ls docs/log.d/*.md | wc -l | tr -d ' ') fragments well-formed"
