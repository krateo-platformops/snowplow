## 2027-01-02: how a `userAccessFilter` reads an answer

A stage with a `userAccessFilter` reads the answer of its request by its Kubernetes shape.

- A LIST keeps the entries the user has the right to. It has no other fields than `apiVersion`, `kind`, `metadata` and `items`, its `items` is an array or null, and its metadata has no name.
- Any other answer is one value: an object read by name, a Table, an object with further fields, a text, a number, true or false. It comes whole, or as `{}` without the right to it.
- The namespace of a value is what `namespaceFrom` reads from it. A text has no fields, so the default `.metadata.namespace` finds none there and the value comes as `{}`; `try .metadata.namespace catch ""` asks for the right in the whole cluster.

No new setting, metric or endpoint.
