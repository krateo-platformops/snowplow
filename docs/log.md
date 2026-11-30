---
type: Log
title: snowplow — log
description: Curated chronological history — notable changes, decisions and incidents; release notes stay in GitHub Releases.
resource: oci://ghcr.io/krateo-platformops/charts/snowplow
tags: [history]
timestamp: 2026-08-06T00:00:00Z
---

# Log

Curated history, newest first. Durable decisions live in
[`go/snowplow/docs/adr/`](../go/snowplow/docs/adr/); the append-only engineering
ship-log is [`go/snowplow/docs/notes/`](../go/snowplow/docs/notes/) (point-in-time,
not authoritative).

## Where the entries are

This file is static and holds no entries. Each entry is one file in
[`go/snowplow/docs/log.d/`](../go/snowplow/docs/log.d/), named
`<YYYY-MM-DD>-<issue>-<slug>.md` (issue `0` if none); the newest entry is the one with the
latest date in its filename, then the highest issue number.

To add an entry, add one fragment there that starts with its `## <date> — <title>` line, and
touch nothing else: two PRs then never edit the same lines. Do not add entries to this file;
CI refuses it. To read the whole log in order, run `bash go/snowplow/scripts/gen_log.sh`
(prints it to stdout).
