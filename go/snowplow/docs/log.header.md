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

This file is generated. To add an entry, write one fragment
`go/snowplow/docs/log.d/<YYYY-MM-DD>-<issue>-<slug>.md` (issue `0` if none; it starts with its
`## <date> — <title>` line) and run `bash go/snowplow/scripts/gen_log.sh`; never edit this file by
hand, so two PRs never touch the same lines. CI runs `scripts/check_log_generated.sh`. Order is newest
first: date, then issue number.
