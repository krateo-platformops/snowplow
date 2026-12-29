## 2026-12-29: a request doesn't wait for an answer it can't share (#1646)

Requests with the same permissions wait for the one that computes an answer, and then read the stored one. When the first one called a service outside Kubernetes whose answer is never stored, the others waited for as long as that service took, up to the end of their page budget, and then asked it themselves. Now they stop waiting when that call is sent, and requests that come later don't start to wait.

- It holds for a call that carries the token of who asks (`exportJwt`), and for any call to such a service unless the answer is of a widget with `krateo.io/external-cache-ttl-seconds`, which is still computed once and shared.
- An answer without such a call is computed once, as before. Nobody is handed another person's answer, before or now.
