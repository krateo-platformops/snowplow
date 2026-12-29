## 2026-12-27: the warm-up notes the change number before it reads a widget

The warm-up now takes the current change number before it reads a widget, and hands it to the store of the widget's answer, with the widget's own name. A widget that changes between that read and the store gets a new answer. The handlers of a person's request and the warm-up of RESTActions already do it this way.

- It holds for the walk that fills the shared answers at a start and at every renewal: the children of a page, the navigation roots, the later pages of a list and the children that they bring.
- It holds for the warm-up of a widget per person or group, the first sign-in included. There the number was taken only after the waits for complete rights, for another computation of the same answer and for room in memory. Only the widget itself is judged from the new number. What is read when the answer is made, such as a list, counts from there as before, so a list that changes during the wait costs no extra computation.
- The cost is at most one extra computation per stored answer, when the widget changes between that read and the store, or something else that the answer is made from changes while it is made. For a widget that no stored answer is made from yet, any change of its kind counts: one widget of a kind that changes all the time can renew every such answer once more.
- A widget that shows an outside source is still not asked for again while it is the same: a change of another widget of its kind does not end that.
- The cache keys and their format stay as they are.
