## 2026-12-22 — a page cut from a full list always leaves its widget the dependency

A paginated widget can be served a page cut from the RESTAction's full list. When that list had to be
resolved again and was then not stored (most plausibly because its cell was removed meanwhile), the
widget got the page without a dependency on what the list was read from. The widget itself was stored,
so nothing refreshed it when an object of the list changed; since #1724 it has no time limit. The same
page could reach sibling widgets through the resolve memo.

The dependencies are now handed to the widget as soon as the page is cut, before anything decides
whether the list is stored.
