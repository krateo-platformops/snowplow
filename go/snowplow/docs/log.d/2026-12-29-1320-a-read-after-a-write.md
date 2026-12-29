## 2026-12-29: a read that begins after a write joins no older request (#1320)

Identical reads of a service outside Kubernetes that wait at the same moment share one request. A read that began right after a write through snowplow could join a request that had been sent before the write, and get the state from before it. Now it sends a request of its own, and later readers share that one. Who waited before the write still shares the older one. It counts for the endpoint's Secret, for the same requests that end the kept responses. Other copies of snowplow don't hear of the write.
