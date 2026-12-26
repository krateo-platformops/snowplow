## 2026-12-25 — a stage uses an endpoint's answer up to the memory snowplow has

- An answer of a named endpoint that needs more memory than snowplow has to give is not used; its stage fails with `code: 413`. An accepted write says so. Answers of the cluster's own API server have no bound.
- A YAML answer that uses an alias (`&name` with `*name`, also in `<<: *name`) or has a `%TAG` directive is no longer read; its stage fails with `code: 422`. Anchors without an alias, tags, and `&x` or `*x` inside a text are read as before.
