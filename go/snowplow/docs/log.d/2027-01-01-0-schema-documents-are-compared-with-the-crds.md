## 2027-01-01: a page that reads the schemas of a group's types can be stored

`/openapi/v3/apis/<group>/<version>` was sent as the caller and counted as an external answer, so a page that read it was computed at every visit. For a group of CRDs, snowplow now reads it with its own account, for a caller whom RBAC allows the path, and compares it with the CRDs it watches. If it describes them, the page is stored, and refreshed when a CRD of the group changes in what the document shows.

The API server writes this document some time after the CRD changes. A page that got the one from before the change is not stored; the next visit asks again.

Unchanged: a path with a query (`?hash=`), the index `/openapi/v3`, `/openapi/v2`, built-in groups, extension API servers, a version nobody serves, another form than JSON, and a caller without the right. The first such read after a start makes snowplow watch the CRDs and the APIServices, and is not stored either.
