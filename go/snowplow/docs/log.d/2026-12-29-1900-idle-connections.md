## 2026-12-29: snowplow keeps an unused connection open longer than the gateway does

snowplow closed a connection that had carried no request for 30 s, while the gateway in front keeps its unused connections for 90 s (agentgateway's default). A request sent at the moment of the close was lost, and the person got a `503`. snowplow now waits 120 s, so the gateway closes first. A gateway or proxy set to keep unused connections for 120 s or longer can still meet the old case.
