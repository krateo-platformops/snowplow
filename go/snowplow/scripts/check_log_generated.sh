#!/bin/bash
# check_log_generated.sh — fail if the checked-in docs/log.md is not what
# scripts/gen_log.sh generates from docs/log.d/ and docs/log.header.md (#1652).
#
# docs/log.md is a generated view; a PR adds a fragment under go/snowplow/docs/log.d/
# and regenerates, and never edits the generated file by hand (that put every PR
# back on the same lines). The check is a byte comparison of the two.
#
#   bash scripts/check_log_generated.sh              # the gate
#   bash scripts/check_log_generated.sh --self-test  # its discrimination proof
set -euo pipefail

cd "$(dirname "$0")/.."
log=../../docs/log.md

if [ "${1:-}" = "--self-test" ]; then
	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	bash scripts/gen_log.sh --stdout >"$tmp/gen"
	# the gate's own comparison, applied to a hand edit and to a dropped last line.
	{
		cat "$tmp/gen"
		echo "hand edit"
	} >"$tmp/edited"
	if cmp -s "$tmp/gen" "$tmp/edited"; then
		echo "self-test FAILED: a hand edit was not detected" >&2
		exit 1
	fi
	sed '$d' "$tmp/gen" >"$tmp/dropped"
	if cmp -s "$tmp/gen" "$tmp/dropped"; then
		echo "self-test FAILED: a dropped line was not detected" >&2
		exit 1
	fi
	cmp -s "$tmp/gen" "$tmp/gen"
	echo "check_log_generated self-test: ok"
	exit 0
fi

if ! bash scripts/gen_log.sh --stdout | cmp -s - "$log"; then
	echo "docs/log.md is not what go/snowplow/docs/log.d/ generates." >&2
	echo "docs/log.md is generated: do not edit it by hand. Add or edit a fragment" >&2
	echo "(go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md), then run" >&2
	echo "  bash go/snowplow/scripts/gen_log.sh" >&2
	echo "and commit the result. First differences (generated vs checked in):" >&2
	bash scripts/gen_log.sh --stdout | diff - "$log" | head -n 20 >&2 || true
	exit 1
fi
echo "docs/log.md equals the generated log ($(ls docs/log.d/*.md | wc -l | tr -d ' ') fragments)"
