## 2026-12-25 — the name of a created object is read from a YAML body within a bound

- The audit record of a create that the API server didn't carry out names the object the body asks for. That name is now read within a bound: a YAML body that isn't read gives a record with the resource and no name, as a body that can't be read did before. The API server gets every body as it was sent.
- The code of `POST /convert`, which had no route, is removed.
