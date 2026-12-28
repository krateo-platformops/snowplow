## 2026-12-28: an answer of /call is not kept by the browser

Every answer of `/call`, `/call/read` and `/call/dry-run` now carries `Cache-Control: no-store`, errors included. Before, it carried no such header, so a browser or a proxy decided by itself whether to keep it. What snowplow keeps in its own memory does not change, and neither does the number of requests that a page makes.
