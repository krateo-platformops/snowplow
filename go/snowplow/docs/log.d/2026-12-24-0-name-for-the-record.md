## 2026-12-24 — the audit record reads only metadata.name from a body

The audit record of a create names the object by its body's `metadata.name`. Only that field is
read now (`metadataName`, `internal/handlers/audit_event.go`).
