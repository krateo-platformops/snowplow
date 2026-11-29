#!/bin/bash
# gen_log.sh — print the whole log, in order, from its fragments (#1652).
#
# docs/log.md is STATIC (frontmatter, intro, where entries live) and never changes per
# PR. An entry is ONE FILE, go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md
# starting with its "## <date> — <title>" line, so two PRs never touch the same lines.
# This script assembles the ordered view for readers and releases; nothing commits it.
#
# Order is newest first: filename date, then issue number (numeric), then filename,
# all descending. An entry with no issue number uses 0; a partial date in the
# heading ("2026-06") uses day 01 in the filename only.
#
#   bash scripts/gen_log.sh             # print the log to stdout
#   bash scripts/gen_log.sh OUT.md      # or write it to OUT.md
set -euo pipefail

out=${1:-}
case "$out" in "" | /*) ;; *) out="$PWD/$out" ;; esac
cd "$(dirname "$0")/.."
frag=${LOG_D:-docs/log.d}
re='^([0-9]{4}-[0-9]{2}-[0-9]{2})-([0-9]+)-[a-z0-9][a-z0-9-]*\.md$'

render() {
	local f b keys=""
	printf '# Log\n'
	for f in "$frag"/*.md; do
		[ -e "$f" ] || continue
		b=$(basename "$f")
		if [[ ! $b =~ $re ]]; then
			echo "gen_log.sh: $f: name must be <YYYY-MM-DD>-<issue>-<slug>.md (issue 0 if none)" >&2
			return 1
		fi
		if [ "$(head -c3 "$f")" != "## " ]; then
			echo "gen_log.sh: $f: must start with a '## <date> — <title>' line" >&2
			return 1
		fi
		keys+="${BASH_REMATCH[1]} ${BASH_REMATCH[2]} $b"$'\n'
	done
	# date desc, issue desc (numeric), name desc.
	printf '%s' "$keys" | LC_ALL=C sort -k1,1r -k2,2nr -k3,3r | while read -r _ _ b; do
		printf '\n'
		cat "$frag/$b"
	done
}

if [ -n "$out" ]; then
	render >"$out"
else
	render
fi
