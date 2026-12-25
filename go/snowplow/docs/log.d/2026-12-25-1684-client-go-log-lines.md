## 2026-12-25: what client-go logs goes through the JSON log, without an API server's text (#1684)

client-go logs through klog, to stderr, past the JSON log and its redaction. Its lines could hold the text of an API server's answer: a failed watch, an ended watch, a `Warning` header.

- New lines `client-go error`, `client-go warning` and `client-go message` replace klog's plain text lines on stderr: the library's constant text, the place in its source, and `err` with status, reason and digest. **A search for klog's old text (`reflector.go`, `Failed to watch`) must read `what` and `source`.** A line the library formatted itself has no `what` to search for, only a digest: find it by its `source`. With JSON logs these lines move from stderr to stdout. What reports a problem is WARN or ERROR and stays visible at `LOG_LEVEL=warn`; an informational line is dropped there.
- `the API server's answer has a warning` (WARN) stands for a `Warning` header, with a digest.
- `prewarm.configvars.watch.error` and `audit.namespaces.watch.error` (ERROR): two informers had no handler of their own.
- `otel export/sdk error` says again how many records the collector rejected: `the collector rejected 3 logs`.
- The two SelfSubjectAccessReviews lines (cache off) carry `name` and `path` again. The name of a person's credential Secret is replaced.
- The three prewarm seed lines name the RESTAction in `apiref`.
- An answer that is not a list is named by its type in the error of a streaming list, not quoted.

The output guard also follows a raw client-go answer, a copied body, a JSON token, a YAML conversion and a printed Status, and counts klog as an output.
