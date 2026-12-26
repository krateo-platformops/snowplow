## 2026-12-24 — an audit record says whether its object's type is cluster-wide

Every audit record with a Kubernetes target has `krateo.audit.object_ref.scope`, `cluster` or
`namespaced`, when the discovery snowplow holds in memory knows the type or the record names a
namespace. Nothing is asked for it.
See `docs/architecture/audit-coverage.md`.
