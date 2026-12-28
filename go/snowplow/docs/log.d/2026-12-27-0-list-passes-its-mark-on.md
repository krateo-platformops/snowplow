## 2026-12-27: a list whose refresh brings no new version tells the widgets that were cut from it

A widget that shows a page of a RESTAction's list is cut from the stored full list. If the list has changed and waits for its refresh at that moment, the widget is stored with the old content, and the list's next version makes snowplow refresh it. A refresh can also end without a new version: it fails, or the list has left the store, before its mark or after it. Now the widgets are refreshed then too, and their own refresh reads the list anew. What was cut from a list that is known to be old is not reused for other widgets.

A list that is refreshed with the same content still causes no further refresh.
