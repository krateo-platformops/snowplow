## 2026-07-22/30 — 1.7.14 → 1.7.20: RBAC-correctness and boot-budget hardening

The #118 arc folded a per-user RBAC sub-generation into the resolved cache key (stale
RBAC reads could no longer serve a pre-rebinding entry), with role-rule coverage and
key-version bumps; the prewarm seed's boot budget was re-traced and raised
(`PHASE1_TIMEOUT_SECONDS=900`) so the cohort seed stops starving on large boots; boot
resume learned to reuse the discovery snapshot; an extensive feature-coverage test
suite (Waves 1+2) landed alongside.
