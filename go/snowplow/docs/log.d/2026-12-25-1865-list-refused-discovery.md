## 2026-12-25: `GET /list` answers a refused discovery with the apiserver's own code (#1865)

`GET /list` first asks the apiserver which types belong to the category. When the apiserver answered that with a 4xx, for example a 403 for a caller who may not read the list of types, the caller got a 500. It now gets the apiserver's code. The visitor without a sign-in is the usual case, because the default roles grant discovery to signed-in people only.

- The body holds the code, its reason and the status text, and nothing the apiserver wrote: no user name, no details. The 500 could repeat a plain-text refusal.
- An apiserver 5xx, a failed connection, and a discovery that left no healthy API group are still a 500.
- **Error rates count 5xx answers: these refusals no longer count as failures of snowplow.** A 401 is among them. For a visitor without a sign-in, a 401 means that the apiserver refused snowplow's own token; watch the ERROR line `discovery failed`, which is unchanged and has the status.
- The spec under `/swagger/` lists 404 and 429 for `/list`.
