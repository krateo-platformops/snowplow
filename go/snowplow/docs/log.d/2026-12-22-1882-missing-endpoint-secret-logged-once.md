## 2026-12-22 — a missing `endpointRef` Secret is logged once, not on every visit (#1882)

A RESTAction whose stage names an `endpointRef` Secret that does not exist gives an incomplete answer,
and since #1902 such an answer is never stored. So every visit resolved it again and wrote two lines
above Debug: an Error for the Secret and a Warn for "declining to cache". Repeats drop to Debug only
for stored answers, and these never are.

Now the Error is written once per RESTAction and stage. It is written again after the Secret was read
in between, when the failure is a different one (another status), or when the `endpointRef` in the spec
changes. The "declining to cache" line is a Debug line, for RESTActions and widgets and for every kind
of failed stage: the stage has its own line, and `snowplow_customer_serves_declined_total` counts each
case. Metrics, outcomes, audit records and what is stored do not change; a missing Secret is still
never a definite answer.

The Error line no longer carries the Secret's name and namespace (`ref`), also not inside the text of
a read that got no answer. It names the RESTAction (`restaction_namespace`, `restaction_name`) and the
stage (`name`); the `endpointRef` is in the RESTAction's spec. Two more lines now do the same: the
refusal of a per-user credential (`endpointRef refused: …`) no longer carries the Secret's namespace,
and the Debug line of a templated name whose jq fails (`endpoint_ref.name.jq_error`) no longer carries
the name's template (`ref_name`).
