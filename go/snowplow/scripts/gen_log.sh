#!/bin/bash
# gen_log.sh — generate the repo's docs/log.md from its fragments (#1652).
#
# THE DEFECT: every PR put its entry at the top of the one docs/log.md, so any two
# open PRs conflicted on those lines, and each hand merge cost a full CI cycle.
# An entry is now ONE FILE, go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md,
# so two PRs never touch the same lines; the repo-root docs/log.md is the
# generated, checked-in view:
#
#   docs/log.header.md   the frontmatter, title and intro (everything above the entries)
#   docs/log.d/*.md      one entry each, starting with its "## <date> — <title>" line
#
# Order is newest first: filename date, then issue number (numeric), then filename,
# all descending. An entry with no issue number uses 0; a partial date in the
# heading ("2026-06") uses day 01 in the filename only.
#
#   bash scripts/gen_log.sh            # rewrite ../../docs/log.md
#   bash scripts/gen_log.sh --stdout   # print it instead (check_log_generated.sh uses this)
set -euo pipefail

cd "$(dirname "$0")/.."
frag=docs/log.d
out=../../docs/log.md
re='^([0-9]{4}-[0-9]{2}-[0-9]{2})-([0-9]+)-[a-z0-9][a-z0-9-]*\.md$'

render() {
	local f b keys=""
	cat docs/log.header.md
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

if [ "${1:-}" = "--stdout" ]; then
	render
else
	render >"$out.tmp"
	mv "$out.tmp" "$out"
fi
