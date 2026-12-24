## 2026-12-24 — an audit record that is lost is said in the log

A full export queue dropped its oldest records, and the last export at the end of the process could fail,
both without a line at any log level. Now each is a WARN line: `otel sdk warning` with the number of
dropped records, and `otel export/sdk error`. Other warnings of the OpenTelemetry SDK are lines of the
first kind too. See "What every record contains" in `docs/architecture/audit-coverage.md`.
