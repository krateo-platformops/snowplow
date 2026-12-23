## 2026-12-22 — a type that is not installed is an answer, and is stored (#1882)

A page may read a type some clusters don't have. The API server's 404 was recorded as a failure, so
the page was never stored: every visit and every prewarm pass computed it and asked again, with an
ERROR line each time.

Now snowplow says from two watched objects, the type's CRD and the APIService of its group and
version, whether the type is installed. If it is not, a stage with `continueOnError` gets the 404
under its `errorKey` without a request, and the answer is stored. It depends on the
type and on what both objects say about it, so an install refreshes it, and so does everything that
is created afterwards. When
snowplow can't be sure (a group of the API server itself, an extension API server, either object
type not watched soundly), it asks as before and stores nothing. The stage's outcome is the new code
`NotInstalled`, in the group that shows no notice.

- Both informers start at the first 404 that nothing explains: a missing type, or a missing object
  of a type whose own informer has not loaded yet. Until both have loaded, such reads are asked and
  not stored, as before. At a start those are reads of the walk; the start then waits for both lists
  before it fills pages, so filling them asks nothing and logs one INFO line per missing type.
- **The main cost, where no page lists the CRDs:** once the CRD informer runs, a CRD that is created
  or changed makes snowplow discover and watch every type of its group. The informer also keeps each
  CRD whole: an estimated 1 GB at 30,000 CRDs, and it now starts by itself.
- A type its CRD serves, or whose APIService exists, is registered without asking the list of
  groups, which can be 30 s old. Otherwise a page refreshed right after an install could be stored
  empty with nothing to refresh it.
- The answer is refreshed when what the CRD or the APIService says changes, not at each of their
  writes. An install writes them five times. Such a page is refreshed twice: when the CRD's names
  are accepted, and when snowplow watches the type. A page that reads or lists the CRDs is refreshed
  at every write, as before.
- Rights are checked first, for whoever's credentials would send the request. A requester who may
  not read the type still gets the 403.

This brings forward the APIService watch decided for #1825.
