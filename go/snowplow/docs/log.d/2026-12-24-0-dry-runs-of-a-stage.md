## 2026-12-24 — the record of a RESTAction stage says a dry run where the API server took it as one

A stage that deletes with a body is a dry run when that body says so, as the API server decides it, and the
query beside it does not count. When snowplow cannot read those options, the record says that it is not known
(`dry_run` in `krateo.audit.incomplete`). See "Dry runs of a stage" in `docs/architecture/audit-coverage.md`.
