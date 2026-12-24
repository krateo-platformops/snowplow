## 2026-12-23 — a page that reads a discovery document is stored and refreshed (part of #1896)

A page may ask which groups, versions and types the cluster has. A page that read `/apis/<group>` was
never stored, so every visit computed it. A page that read `/apis` or `/apis/<group>/<version>` was
stored, and nothing refreshed it when a CRD came or went.

Now snowplow builds these three documents from the CRDs and APIServices it watches, by the API
server's own rule, without a request. The page is stored, and refreshed when the document changes: a
version, a priority, a name, a CRD or an APIService that comes or goes. A change of an APIService's
availability changes no plain document, so it refreshes nothing. A group that does not exist is the
API server's 404, and is stored too.

The API server writes a group's APIService a moment after its CRD. Until then the group doesn't exist
yet, as in the API server's own `/apis`: the page is stored with "no such group", and the APIService's
event refreshes it. So an open tab is told of a group that comes back, and of its next removal.

- **Not covered, and as before:** `/api`, `/api/v1`, and the versions of built-in groups and of
  extension API servers. They are stored, and nothing refreshes them when their types change. That waits for the conditional
  reads of #1825; #1896 stays open for it.
- `/apis/<group>` is answered only to a requester whom RBAC allows that path. Anybody else's request
  is sent, and gets the API server's own answer.
- The types of a version come in the order of their names. The API server lists them in an order that
  changes from one request to the next.
- The aggregated form (`as=APIGroupDiscoveryList` in the Accept header) is never answered from memory.
- The first such read starts the CRD and the APIService informers where they don't run yet, with the
  cost described for #1882. Until both have loaded, reads are asked as before; a page
  stored in that time is refreshed once they have.
