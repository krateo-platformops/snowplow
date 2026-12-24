## 2026-12-24 — an upstream's body is used whole or not at all (#1965)

A RESTAction stage takes one JSON or YAML value from the answer it gets. A body that is not JSON is read as YAML, and the YAML library takes the first document and says nothing about the rest. So one JSON object per line, or a complete answer with an error text behind it, silently became its first value, and the stage succeeded. Such a body now fails the stage with `code: 422` under its `errorKey`, like every body that cannot be used. Comments, blank lines and an empty document at the end hold no value and change nothing.

**Behaviour change for authors:** a YAML body of several documents (separated by `---`) used to give its first one and is refused now. Ask such an upstream for one array or object (`howto/restactions.md`).

The page budget (10 s from the request's arrival) bounds the reading of a body, too. When it ended there, the answer was a 500, as if the upstream had failed; it is now the same `504 Timeout` as when the budget ends before the status line, for a stage and for a plain `/call`. An upstream that breaks off by itself stays a 500. In `snowplow_page_budget_exchanges_total` such a cut counts as `exhausted_answer`, besides what was counted for the status line.

The price: a YAML body is parsed twice. The conversion took 40 to 57% longer for bodies of 1 to 10 MB (10 MB: 947 ms instead of 612). A JSON body is not affected.
