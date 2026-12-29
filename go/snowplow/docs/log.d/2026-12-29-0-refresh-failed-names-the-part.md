## 2026-12-29: the log line of a failed background refresh names the stored part

`refresher.refresh_failed` named the stored part only by its `key_hash`. It now also has `gvr`, `namespace` and `name` of the RESTAction or widget. For what a step of a RESTAction read (`apistage`) the namespace and the name are `[redacted]`, because they come from a rendered path that can hold the requester's name; `GET /debug/apistage?key_hash=` has them.
