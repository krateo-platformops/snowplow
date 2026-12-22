## 2026-12-22 — a stage over many items compiles its filter once (#1915)

A stage with an iterator parsed and compiled its `filter` again for every item. A menu that lists
its pages in 1,000 namespaces compiled the same text 1,000 times. The program is now compiled when
the first item asks for it and used for all items of the stage; it is dropped with the stage.
Answers, error texts and the number of recorded errors are unchanged, also for a filter that does
not compile. A stage without items still compiles nothing.
