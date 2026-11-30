## 2026-11-29 — a CRD update replaces the audit-detail path registry entries (#1632)

The #603 audit-detail path registry kept the entry of a CRD version that a CRD update
dropped or set `served: false`, until the CRD was deleted. A CRD add or update now makes
the CRD's entries exactly the versions the new object serves, published as one atomic
snapshot swap, so a reader sees the old set or the new one, never a mix. Reads stay
lock-free. Not a privacy leak (a stale schema only named schema-declared keys).
