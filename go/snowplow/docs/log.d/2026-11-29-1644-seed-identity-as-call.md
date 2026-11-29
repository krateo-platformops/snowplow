## 2026-11-29 — the cohort and learned-class seed derive a request's identity as /call does (#1644)

The seed folded and rendered a widget under an identity no browser reads. Its UserInfo carried
`system:authenticated`, a group authn never issues (neither the certificate nor the JWT holds a `system:` group), so a
widget declaring `identityContext: [groups]`, and an inline-GET parent, were keyed and rendered under
`[g, system:authenticated]` while the request folds `[g]`: the seeded cell was never found. Now the seed's UserInfo is
the credential's own username and groups, and one materialiser (`widgets.IdentityExtras`) turns it into the key fold and
the template on both paths. `system:authenticated` is added only where RBAC is evaluated: `rbac.EvaluateRBAC` reads
`rbac.EvaluationGroups`, which gives a seed run as a group representative (no username; marked with
`rbac.WithGroupRepresentative`) the apiserver's implicit group. Verdicts are unchanged on both paths and the request path
is untouched. A group representative has no username, so it cannot produce the cell of a widget whose key folds one
(`identityContext: [username]`, an inline-embedding parent): the seed now skips it, counted as
`snowplow_prewarm_resolve_skipped_total{site="widget_seed",reason="needs_username"}`, instead of storing a cell under a key no
member reads. The #1643 key-parity pins for these shapes flip to equal.
