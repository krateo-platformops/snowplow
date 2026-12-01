## 2026-08-06 — adopted the Krateo Documentation Standard (pilot repo)

This bundle: root `docs/` + `examples/` + thin README. The README's eight doc links had
been broken since the monorepo fold (targets moved under `go/snowplow/howto/`); the
install/operating docs still prescribed pre-migration chart and image locations — all
re-grounded in the current release reality. The deep corpus under `go/snowplow/`
(architecture, ADRs, how-tos) deliberately stays code-adjacent; this bundle maps into it.
