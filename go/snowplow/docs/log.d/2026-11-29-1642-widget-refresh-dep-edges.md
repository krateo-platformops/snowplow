## 2026-11-29 — a widget refresh records the cell's declarative dep edges (#1642)

The refresher re-resolved a widget cell (`resolveWidgetForRefresh`) without recording its
declarative dependency edges (the `status.resourcesRefs` targets and the apiRef
RESTAction), which the cold fill, the boot seed and the content walker all record after
their Put. `status.resourcesRefs` is a function of the data: when a refresh made the
ref set GROW (a new row the user may see, expanded by `resourcesRefsTemplate`), the new
target got no edge, and a later change to it never marked the cell. The cell stayed
current only for the targets present at its cold fill, until it was evicted or expired.
This affected every widget with a growing ref set, not only UAF ones. The refresh now
records those edges from the resolved object, before the write (a write that is then
declined leaves them to `ReleaseUnstored`). A source-level guard
(`widget_dep_recording_sites_guard_test.go`) fails if a function that resolves a widget
neither records them nor is listed with the reason it owns no cell. Found while
verifying that UAF cells are marked by a listed-object change (they are: the RA cell,
the widget cell and a `resourcesRefsTemplate` target), now pinned by tests that drive
the production cold fill and refresh paths.
