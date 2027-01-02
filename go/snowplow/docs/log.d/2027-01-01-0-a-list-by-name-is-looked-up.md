## 2027-01-01: a list that asks for one name is looked up, not searched for

A list with `fieldSelector=metadata.name=<x>` that snowplow answers from its own copy went through all objects of the kind, or of the namespace, and decoded each of them to compare the name. It now looks the name up: with a namespace in the path it reads that one object by its key, without one it asks an index that every informer has. The answer is the same, byte for byte: the same objects in the same order, the rest of the selector, the person's rights and the recorded dependencies are applied as before. When the copy may be behind, the call goes to the API server as before.

- The index takes memory for every object. An update of an object doesn't touch it.
- An object that cannot be rendered sends a list to the API server. For a list by name, only objects of that name count now.
- `metadata.name` together with `metadata.namespace` on a cluster-wide path still goes to the API server. Put the namespace in the path to have it answered from snowplow's copy.
- If the index cannot be added to an informer, snowplow logs `cache.store.name_index_not_added` (WARN) and reads a name over all namespaces from all objects, without decoding the others.
