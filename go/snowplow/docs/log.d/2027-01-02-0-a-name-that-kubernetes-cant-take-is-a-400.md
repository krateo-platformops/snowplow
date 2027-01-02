## 2027-01-02: a name that Kubernetes can't take is a 400

Kubernetes takes no name and no namespace that is `.` or `..` or has a `/` or a `%` in it. Asked for such an object, `GET /call` for a RESTAction or a widget answered `404` or `500`, depending on the person's rights and on whether the type was in memory. It now answers `400` to everybody, before anything is read. The message names the parameter and the reason, e.g. `invalid "name" query parameter: may not contain '/'`.

- The same holds for `/call/read`, `/export`, `/rbac` (`apiRefName`, `apiRefNamespace`) and `/list` (`ns`, where the answer was an empty list). The writes of `/call` and `/call/dry-run` and the reads without a resolver answered `400` already.
- A stage or an `apiRef` with such a name fails with a `400` too, where it was a `404` or a `500`.
- Every name that Kubernetes takes goes on as before, e.g. `system:node`, or one with dots or upper case letters. The `name` in the query of a create isn't checked: it isn't sent, the object's name is in the body.
- `/refreshes` is unchanged: it doesn't refuse such a part.
- An `apiVersion` or a `resource` that is none was a `400` already. Its value is no longer in snowplow's log.
