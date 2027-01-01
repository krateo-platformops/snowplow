## 2027-01-01: a caller that leaves is not a page budget that ran out

When the caller of a `/call` went away while snowplow waited for a service or for the API server, snowplow could report that the page's 10 s budget had run out, and counted it so. What came first now decides. If the caller left first, the send ends with the cancellation, no further attempt is made, and `snowplow_page_budget_exchanges_total` doesn't count it. If the budget ran out first, everything is as before.

- A stage's call to an endpoint and the plain `/call` (a read or a write without a resolver) write one DEBUG line for it, with `reason` `client_canceled`, instead of a line at level error.
- The plain `/call` ends with the status 499 and no body, as `/call` for RESTActions and widgets already does, where it was a 500 or a 504. Nobody receives it, but the status is in the traces and in the metrics of the requests.
- An older response (`stale-if-error`) is not used for a caller that left.
- A write is sent once, as before, and its audit record is unchanged. Of a request that several readers wait for, the one that leaves changes nothing for the others.

Not covered yet: a stage's read of the API server with snowplow's own client, a discovery read, a RESTAction inside a RESTAction, and the `apiRef` of a widget can still write a line at level error when the caller leaves.
