## 2026-12-31: traces no longer hold the caller's address

Traces no longer hold the caller's address; audit records do. `client.address`, `network.peer.address` and `network.peer.port` are dropped from Server spans at export. Client spans and metrics are unchanged.
