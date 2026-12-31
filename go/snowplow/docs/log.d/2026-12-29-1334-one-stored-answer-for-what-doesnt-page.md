## 2026-12-29: A widget that doesn't page has one stored answer

This applies to every installation, whether the public identity is on or not.

`page` and `perPage` of a request are part of a stored answer's key, and of the calculation, only when the result can depend on them. That is decided from the stored object: a template of the widget, of the RESTAction it names or of the RESTAction called reads `.slice`, or takes its input as a whole; the RESTAction has no `spec.filter`; a stage has `resolve: true` or a reference `inline: true`. Everything that can't be told counts as paging, so a widget that pages keeps one answer per page.

A widget or RESTAction that doesn't page is answered for every page as for a request without one. Such a widget's answer no longer repeats the request's numbers in `status.resourcesRefs.slice`, where `continue` was always `false`. The format of the keys is unchanged.
