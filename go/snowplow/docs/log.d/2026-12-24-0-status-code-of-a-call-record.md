## 2026-12-24 — the record of a call has the status code the API server answered

`http.response.status_code` on the audit record of an accepted `/call` or `/call/dry-run` write is the
code the API server answered: 201 for a create, and for a PUT or a server-side apply that created the
object. A query that counts successes should read `krateo.audit.outcome`, not the code 200. The caller
gets 200.
