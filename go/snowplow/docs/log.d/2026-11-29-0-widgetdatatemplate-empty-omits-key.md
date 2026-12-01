## 2026-11-29 — BEHAVIOUR CHANGE: a widgetDataTemplate expression with no output omits its key

A `widgetDataTemplate` entry whose jq produces no output (`empty`, a `select` that
rejects, `.x // empty`) used to be written as the empty string `""`, because
`jqutil.Eval` returns `""` for zero outputs and the value was then inferred from that
text. It now assigns nothing: the key stays as the static `widgetData` has it, usually
absent. `null` still assigns `null` and an actual `""` result still assigns `""`; a
multi-output expression keeps its previous behaviour. This gives a template a way to omit
an optional widgetData key (the Alert's `rowsFold`, which previously needed two widgets).

Compatibility audit before the change: no expression in the portal chart (main, equal to
release 1.8.237; 810 rendered widgetDataTemplate entries across the 19 charts) and none in
this repo's fixtures can produce no output, so nothing renders differently today. The
rule is documented in `go/snowplow/howto/widgets.md`.
