## 2026-12-29: a browser may send Cache-Control and may read Age

snowplow's CORS settings now allow the request header `Cache-Control` and expose the response header `Age`. Nothing in snowplow reads the one or sends the other on a `/call` yet. They are allowed first, so that a page which uses them later still works with this version.
