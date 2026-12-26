## 2026-12-25: `GET /list` answers a refused discovery with the apiserver's own code (#1865)

`GET /list` first asks the apiserver which types belong to the category. When the apiserver refused the caller, for example with a 403 for a caller who may not read the list of types, the caller got a 500. It now gets the apiserver's code: 401, 403 or 429. The visitor without a sign-in is the usual case of a 403, because the default roles grant discovery to signed-in people only.

- The body holds the code, its reason and the status text, and nothing the apiserver wrote: no user name.
- A 429 with a `Retry-After` is not answered at once: snowplow waits and repeats the read as long as the wait fits the request's 10 s, as before. The 429 that follows names no wait.
- For a visitor without a sign-in, a 401 is about snowplow's own token, not about the visitor. It is still a 500.
- A 404 is still a 500: it means that the server at that address does not serve `/apis`, not that a type is missing. So are an apiserver 5xx, a failed connection, and a discovery that left no healthy API group.
- **Error rates count 5xx answers: these refusals no longer count as failures of snowplow.** The ERROR line `discovery failed` is unchanged and has the status.
- The spec under `/swagger/` lists 429 for `/list`.
