## 2026-07-02 — 1.5.29: prewarm-gated readiness (zero-gap deploys)

`/readyz` now flips on **prewarm-complete**, not mere informer sync, and the chart
pairs it with `maxUnavailable: 0` / `maxSurge: 1` — on a rolling deploy the old warm
pod serves all traffic until the new pod is warm. Companion: the prewarm seed's
loopback auth (#57) — a projected `audience=authn` ServiceAccount token exchanged at
authn — which is why the chart hard-requires the authn CRD at install time
([usage](./usage.md)).
