## 2026-12-29: A request starts watching a type only if its caller may read it

This applies to every installation, whether the public identity is on or not.

The first read of a Kubernetes type makes snowplow watch it. A caller's request does so only when the caller may get or list something of the type and the API server's discovery lists the type. Otherwise the read is sent to the API server with the caller's credential, and the caller gets its answer. If the API server does answer it, the type is watched from then on: that covers another authorizer than RBAC, a type installed a moment ago and a discovery that failed. After a 404 to a RESTAction's stage the type is watched if discovery lists it. Where snowplow watches the CRDs and the APIServices, "not installed" from them comes before a discovery answer it still holds. A type that is removed while its read is under way isn't watched again because of that read. Snowplow's own work, such as the warm-up and the refresh of stored results, doesn't ask this.

An object of a type whose name snowplow knows is read without asking discovery first, so a caller who may read the object but not discovery is served while the type isn't watched yet. An object read under another spelling of its type's name, such as the singular, is stored and watched under the type's own name.

The counters with a type label, `snowplow_apiserver_fallthrough_cells`, `snowplow_cache_diagnostic_cells` and `snowplow_resolve_collection_lists`, name a type of a caller's request only if snowplow watches it or discovery has named it to snowplow or, for `/list`, to the request. Any other name counts as `__unlisted__`; the totals are unchanged.
