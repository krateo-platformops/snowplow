## 2026-12-23 — a role's rules and the keys of the people bound to it change in one publish

A stored answer is found by a key that names the person's rights. When a binding changed, the key
moved with the RBAC snapshot itself. When the RULES of a Role or ClusterRole changed, it moved only
after the event handler had recorded whose key has to move, and the rebuild could publish the new
rules before that: for a moment the evaluator followed the new rules while the old answer was still
found. The rebuild now compares the roles it is about to publish with the ones it published last and
puts the new sub-generation of every bound person into the same snapshot
(`internal/cache/rbac_role_rotation.go`): the rules and the key become visible with one atomic store.
A role's event handler no longer records anything about keys. A change of labels or of the order of
the rules still moves nobody (#257), and `snowplow_rbac_subgen_bumps_by_source` counts `role_add`,
`role_update` and `role_delete` as before, now from the comparison.

When several changes to the same person's rights follow each other closely, a short delay can remain
before the key moves; it ends by itself
([#1208](https://github.com/krateo-platformops/snowplow/issues/1208)).

The FORMAT of the cache key is unchanged. Cost: one pointer comparison per role at each rebuild, and
one walk over the last and the new bindings when a role did change, on the rebuild goroutine.
After a relist the rules of every role are compared.
