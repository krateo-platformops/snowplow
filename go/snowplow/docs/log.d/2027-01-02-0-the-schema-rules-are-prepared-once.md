## 2027-01-02: the check of a widget's data prepares its type's rules once

Before snowplow answers a widget, it checks the finished `widgetData` against the schema in the widget's CRD. The schema was kept in memory already, but for each check a validator was built from it again, and then another one for every single value. In a table with many cells that was most of the work of a resolve.

Now the type's rules are prepared once and kept beside the schema. A first pass walks the data with them and only says whether it is certainly valid. In every other case the whole check runs as before.

- The rules are the same, nothing is left out, and it applies to every widget type. A refusal comes from the same check as before, with the same status and text.
- What a schema says beyond types, required and allowed properties, counts and enums of texts (a bound, a pattern, a format, `anyOf` and so on) is still decided by Kubernetes' own validator, for that part of the data.
- The prepared rules go together with the schema when a CRD changes, as the schema did before.
- The first check after such a change builds its own validator, as before. Data that is refused is walked twice, so a refusal costs a little more.

No new setting, endpoint or metric. `k8s.io/kube-openapi` is now a direct dependency, in the version that was used before.
