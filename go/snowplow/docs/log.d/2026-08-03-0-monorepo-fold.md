## 2026-08-03 — 1.9.0: the monorepo fold

The separate chart repo was collapsed into `helm/` (one version line: image + both
charts ship from one tag) and the app moved into `go/snowplow/`; Go module identity
migrated to `github.com/krateo-platformops/snowplow`; CI moved to the org's shared
reusable workflows (multi-arch image build, Go checks + CRD-drift guard, security).
Lesson paid for en route: the first fold release was tagged `v1.8.0` — the `v` prefix
matches no release workflow trigger, so it shipped nothing; `1.9.0` (plain semver) is
the release that followed. Tag without `v`, always ([release](./release.md)).
