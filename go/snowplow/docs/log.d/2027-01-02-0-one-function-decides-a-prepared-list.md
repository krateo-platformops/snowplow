## 2027-01-02: one function decides a prepared list

When snowplow prepares answers, a LIST comes from the type's informer or from the apiserver. Both now go through one function, so the RBAC rules give the same answer whichever of the two it was: the list, or a 403.

- A LIST of all namespaces needs a right for the whole cluster, as at the apiserver. A RESTAction that should show each person the objects of their own namespaces needs a `userAccessFilter`.
- A stage with a stored `userAccessFilter` gets the whole list for its filter, as before.
- While the RBAC rules aren't loaded, nothing is stored.

No new setting, metric or endpoint.
