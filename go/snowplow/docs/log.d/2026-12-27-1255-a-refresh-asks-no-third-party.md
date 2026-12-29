## 2026-12-27: a background refresh asks no server that a RESTAction names (#1255)

This is about a server that a RESTAction names with `endpointRef` and that is asked with the endpoint's own credential, also when it runs inside the cluster. Snowplow does not store an answer that holds something from there, because nothing tells it when that changes. So its background refresh has nothing to gain from asking.

- A refresh leaves out such a stage. The other stages run.
- A stored answer from before the RESTAction asked such a server goes away at once, whatever the server would say, and the open page is told. The next read asks the server.
- An answer that a widget keeps with `krateo.io/external-cache-ttl-seconds` stays until its time is over (at most 120 s).
- People's reads and the warm-up ask. So does a refresh that reads the Kubernetes API server.
- `snowplow_external_fetch_total` counts no requests of the refresher to such servers. The DEBUG line `stage not sent: a refresh asks no third party` names the stage.
