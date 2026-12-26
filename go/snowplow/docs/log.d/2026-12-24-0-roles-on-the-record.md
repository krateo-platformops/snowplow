## 2026-12-24 — a write to a role says what it allows now and did not before

The audit record of a create, update, patch or delete of a Role or ClusterRole has the permissions that
were added and removed, as single permissions. See "Roles" in `docs/architecture/audit-coverage.md`.
