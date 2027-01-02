## 2027-01-02: a page that reads a group's OpenAPI document is stored and refreshed

A RESTAction stage may read `/openapi/v3/apis/<group>/<version>`, for example to show the fields of a custom resource. Snowplow builds the document from the CustomResourceDefinitions it watches, with the API server's own code, and without a request. The page is stored, has its key, and is refreshed when a schema in the document changes, and when a CRD of that version comes or goes. A label, a status, a printer column, or a change of another version of the same group refreshes nothing.

It is built and not fetched because the API server publishes the document some time after it has written the CRD. The document built here has the change as soon as snowplow has it.

- The document goes only to somebody whom RBAC allows the path, as every signed-in person is by default (`system:discovery`). Anybody else's request is sent, and gets the API server's own answer.
- Read from the API server as the caller, at every visit: built-in groups, extension API servers, the index `/openapi/v3`, an address with `?hash=`, and the protobuf form.
- The schemas and the paths are the cluster's. The definitions that every document shares (`io.k8s.*`) and the query parameters of the paths are those of the Kubernetes version snowplow is built with. The selectable fields of a CRD are always named, also where the cluster is too old to have them or has the feature switched off.
- While the watch of CRDs or APIServices is broken, the stored page stays, with its key, and is renewed when the watch is back. If that takes longer, it says that it may be old. The same holds for a page that reads `/apis/<group>`.
- When a CRD stops serving a version, its schema leaves the document at once. The API server keeps it until the CRD is deleted or the API server starts again.
- One copy of each document that a page reads stays in memory, for everybody, until a CRD of it changes.
