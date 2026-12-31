## 2026-12-31: snowplow's Server spans no longer hold the caller's address

`client.address`, `network.peer.address` and `network.peer.port` are dropped from snowplow's Server spans at export. Where a request writes an audit record, that record holds the addresses as before. Client spans and metrics are unchanged; spans of other components, such as the gateway, are their own.
