## 2027-01-02: how a `userAccessFilter` reads an answer

A stage with a `userAccessFilter` reads the answer of its request by its Kubernetes shape.

- A LIST (an array `items`, no name in the metadata) keeps the entries the user has the right to.
- An object read by name comes whole, or as `{}` without the right to it.
- Any other JSON object counts as one object.

No new setting, metric or endpoint.
