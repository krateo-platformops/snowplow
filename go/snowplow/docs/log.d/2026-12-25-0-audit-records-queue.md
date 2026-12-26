## 2026-12-25 — audit records wait for the collector, and each one that is lost is counted

Snowplow uses the shared audit library v0.34.0 and its queue for audit records. A request the collector did not
take because it was away or busy is sent again until it is taken. Up to 100,000 records or 64 MiB wait. Before,
2,048 waited and a request was given up after 30 seconds. Nobody's request waits for the queue.

A record that cannot be sent is counted by reason (`queue_full`, `refused`, `too_large`, `shutdown`) in the
metric `krateo.audit.queue.not_sent`, in a record of the trail (action `audit.gap`) and in two WARN lines:
`audit records were not sent` and, at the end of the process, `audit queue: records could not be sent before
shutdown`. They replace the line `otel sdk warning` with `"what":"dropped log records"`.

For audit records, `otel export/sdk error` is replaced by three lines. When the collector does not take them:
`OTLP export failed` (`signal`=`audit`), at the first failed try and then at most once an hour while that
failure lasts, and `OTLP export works again`; a collector that answers 503 and 200 in turn gives a pair each
time. When it refuses them: `audit records were not sent`, with the cause. Before, there was a line for each
export that failed. How many records wait is not visible yet. A full queue shows only in the metric until the
collector is back or the process ends. Records that wait when the process crashes or is killed are not counted.

At the end of the process, the requests, the records and the telemetry take at most 55 seconds. The informers
stop after that, without a deadline. The chart has the new value `terminationGracePeriodSeconds: 75` (before:
Kubernetes' 30). With less than 55 the pod can be killed before the records are sent, and those that still wait
are lost and not counted.

Also changed: a record that names an object and its namespace says `krateo.audit.object_ref.scope` =
`namespaced`. The `OTEL_BLRP_*` variables have no effect on audit records. A value that was cut is named in
`krateo.audit.incomplete` (`value_length`, `name_cut`, `roles_cut`, `source_ips_cut`, `value_left_out`,
`user_agent_cut`), no longer in the text of the record. A write to a role, a role binding, a local user or an
invitation is marked too, because the schema asks for facts snowplow does not write yet; so
`krateo.audit.records.incomplete` rises with them.

See "Records that cannot be sent are counted" in `docs/architecture/audit-coverage.md`.
