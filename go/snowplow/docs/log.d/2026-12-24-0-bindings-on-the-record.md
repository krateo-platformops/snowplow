## 2026-12-24 — a write to a role binding says which role and who

The audit record of a create, update, patch or delete of a RoleBinding or ClusterRoleBinding, through
`/call`, `/call/dry-run` or a RESTAction stage, has the role, the recipients, the recipients an
accepted update replaced, and where they were read from. A `/call` write and a RESTAction stage also
say how the caller signed in. Nothing is asked of the API server for it, and the caller's answer is as
before. See "Role bindings" and "How the caller signed in" in `docs/architecture/audit-coverage.md`.
